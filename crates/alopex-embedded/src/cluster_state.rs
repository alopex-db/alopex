use alopex_cluster::{
    CatalogTableRef, CatalogTableSnapshot, ClusterManager, ClusterStatusSnapshot, PlanId,
    QueryRouter, QueryRoutingRequest, QueryTableReference, QueryTableReferenceAccess,
    QueryTableReferenceSource, RoutingDecisionKind, RoutingDiagnostics, StableDiagnosticCode,
    TableRef,
};
use alopex_sql::catalog::{Catalog, TableMetadata};
use alopex_sql::planner::{
    plan_statement_for_routing, routing_input_for_plan, TableReferenceAccess, TableReferenceSource,
};
use alopex_sql::LogicalPlan;
use alopex_sql::Statement;

pub(crate) struct EmbeddedClusterState {
    manager: ClusterManager,
    latest_routing_diagnostics: RoutingDiagnostics,
}

impl Default for EmbeddedClusterState {
    fn default() -> Self {
        let manager = ClusterManager::default();
        let mut latest_routing_diagnostics = RoutingDiagnostics::new(
            RoutingDecisionKind::LocalOnly,
            StableDiagnosticCode::PlanningInputUnavailable,
            "embedded.initial",
            manager.identity().update_epoch,
        );
        latest_routing_diagnostics
            .roles
            .push(manager.identity().role);
        Self {
            manager,
            latest_routing_diagnostics,
        }
    }
}

impl EmbeddedClusterState {
    pub(crate) fn status_snapshot(&self, catalog_epoch: u64) -> ClusterStatusSnapshot {
        let mut snapshot = self.manager.status_snapshot();
        let epoch = snapshot
            .identity
            .update_epoch
            .max(snapshot.membership.update_epoch)
            .max(snapshot.placement.update_epoch)
            .max(catalog_epoch);
        snapshot.identity.update_epoch = epoch;
        snapshot.membership.update_epoch = epoch;
        snapshot.placement.update_epoch = epoch;
        snapshot
    }

    pub(crate) fn routing_diagnostics(&self, catalog_epoch: u64) -> RoutingDiagnostics {
        let mut diagnostics = self.latest_routing_diagnostics.clone();
        diagnostics.update_epoch = diagnostics.update_epoch.max(catalog_epoch);
        diagnostics
    }

    pub(crate) fn record_routing<C: Catalog + ?Sized>(
        &mut self,
        catalog: &C,
        statement: &Statement,
        executed_plan: Option<&LogicalPlan>,
        statement_index: usize,
        catalog_epoch: u64,
    ) {
        let plan_id = format!("embedded.statement.{statement_index}");
        // Reuse the plan the caller built for execution against this same catalog view: planning
        // the statement a second time only for routing cost as much as executing a point query.
        let routing_input = match executed_plan {
            Some(plan) => routing_input_for_plan(statement, plan),
            None => plan_statement_for_routing(catalog, statement).map(|p| p.routing_input),
        };
        let Ok(routing_input) = routing_input else {
            self.latest_routing_diagnostics = self.unavailable_diagnostics(plan_id, catalog_epoch);
            return;
        };

        let catalog_snapshot = referenced_catalog_snapshot(
            catalog,
            catalog_epoch,
            routing_input
                .table_references
                .iter()
                .map(|reference| reference.table_name.as_str()),
        );
        let table_references = routing_input
            .table_references
            .iter()
            .map(|reference| {
                QueryTableReference::new(
                    resolve_table_ref(&reference.table_name, &catalog_snapshot),
                    query_access(reference.access),
                    query_source(reference.source),
                )
            })
            .collect();
        let request = QueryRoutingRequest::new(plan_id, catalog_snapshot, table_references);
        let membership = self.manager.membership_view();
        self.latest_routing_diagnostics =
            QueryRouter::new(self.manager.placement_catalog(), &membership).route(request);
    }

    fn unavailable_diagnostics(&self, plan_id: String, catalog_epoch: u64) -> RoutingDiagnostics {
        let mut diagnostics = RoutingDiagnostics::new(
            RoutingDecisionKind::LocalOnly,
            StableDiagnosticCode::PlanningInputUnavailable,
            PlanId::new(plan_id),
            self.manager.identity().update_epoch.max(catalog_epoch),
        );
        diagnostics.roles.push(self.manager.identity().role);
        diagnostics
    }
}

#[cfg(test)]
fn catalog_snapshot<C: Catalog + ?Sized>(catalog: &C, update_epoch: u64) -> CatalogTableSnapshot {
    CatalogTableSnapshot::from_tables(
        update_epoch,
        catalog
            .list_tables()
            .iter()
            .map(|table| CatalogTableRef::new(table_fqn(table), table.table_id))
            .collect(),
    )
}

/// The catalog snapshot restricted to the tables a statement can resolve to.
///
/// A routing request only looks up the tables its references resolve to. A
/// reference resolves to a table whose full name or last name segment equals
/// it, and falls back to `default.default.<reference>`; every one of those
/// tables shares the reference's last name segment. Keeping only those tables
/// gives the router the same table ids as a full listing, without copying
/// every table's metadata on every statement.
fn referenced_catalog_snapshot<'n, C: Catalog + ?Sized>(
    catalog: &C,
    update_epoch: u64,
    table_names: impl Iterator<Item = &'n str>,
) -> CatalogTableSnapshot {
    let wanted: Vec<&str> = table_names
        .map(|name| name.rsplit('.').next().unwrap_or(name))
        .collect();
    let mut candidates: Vec<String> = Vec::new();
    if !wanted.is_empty() {
        catalog.visit_table_names(&mut |name| {
            let last = name.rsplit('.').next().unwrap_or(name);
            if wanted.contains(&last) && !candidates.iter().any(|seen| seen == name) {
                candidates.push(name.to_owned());
            }
        });
    }
    let tables = candidates
        .iter()
        .filter_map(|name| catalog.get_table(name))
        .map(|table| CatalogTableRef::new(table_fqn(table), table.table_id))
        .collect();
    CatalogTableSnapshot::from_tables(update_epoch, tables)
}

fn resolve_table_ref(table_name: &str, snapshot: &CatalogTableSnapshot) -> TableRef {
    snapshot
        .tables
        .iter()
        .find(|table| {
            table.table_ref.as_str() == table_name
                || table.table_ref.as_str().rsplit('.').next() == Some(table_name)
        })
        .map(|table| table.table_ref.clone())
        .unwrap_or_else(|| TableRef::new(format!("default.default.{table_name}")))
}

fn table_fqn(table: &TableMetadata) -> String {
    format!(
        "{}.{}.{}",
        table.catalog_name, table.namespace_name, table.name
    )
}

fn query_access(access: TableReferenceAccess) -> QueryTableReferenceAccess {
    match access {
        TableReferenceAccess::Read => QueryTableReferenceAccess::Read,
        TableReferenceAccess::Write => QueryTableReferenceAccess::Write,
        TableReferenceAccess::Create => QueryTableReferenceAccess::Create,
        TableReferenceAccess::Drop => QueryTableReferenceAccess::Drop,
        TableReferenceAccess::Metadata => QueryTableReferenceAccess::Metadata,
    }
}

fn query_source(source: TableReferenceSource) -> QueryTableReferenceSource {
    match source {
        TableReferenceSource::TopLevelPlanTableName => {
            QueryTableReferenceSource::TopLevelPlanTableName
        }
        TableReferenceSource::LogicalPlanScan => QueryTableReferenceSource::LogicalPlanScan,
        TableReferenceSource::LogicalPlanMutationTarget => {
            QueryTableReferenceSource::LogicalPlanMutationTarget
        }
        TableReferenceSource::LogicalPlanDdlTarget => {
            QueryTableReferenceSource::LogicalPlanDdlTarget
        }
        TableReferenceSource::LogicalPlanIndexTarget => {
            QueryTableReferenceSource::LogicalPlanIndexTarget
        }
        TableReferenceSource::TypedExprSubquery => QueryTableReferenceSource::TypedExprSubquery,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alopex_sql::catalog::{ColumnMetadata, MemoryCatalog};
    use alopex_sql::planner::types::ResolvedType;

    fn table(catalog: &str, namespace: &str, name: &str, id: u32) -> TableMetadata {
        let mut table = TableMetadata::new(
            name,
            vec![ColumnMetadata::new("id", ResolvedType::Integer).with_primary_key(true)],
        )
        .with_table_id(id);
        table.catalog_name = catalog.into();
        table.namespace_name = namespace.into();
        table
    }

    #[test]
    fn referenced_snapshot_resolves_like_the_full_listing() {
        let mut catalog = MemoryCatalog::new();
        catalog
            .create_table(table("default", "default", "docs", 7))
            .unwrap();
        catalog
            .create_table(table("main", "sales", "orders", 9))
            .unwrap();
        catalog
            .create_table(table("default", "default", "a.b", 11))
            .unwrap();
        catalog
            .create_table(table("default", "default", "unused", 13))
            .unwrap();
        let full = catalog_snapshot(&catalog, 4);
        for name in [
            "docs",
            "default.default.docs",
            "orders",
            "main.sales.orders",
            "other.sales.orders",
            "sales.orders",
            "a.b",
            "b",
            "missing",
            "unused",
        ] {
            let restricted = referenced_catalog_snapshot(&catalog, 4, std::iter::once(name));
            let via_full = resolve_table_ref(name, &full);
            let via_restricted = resolve_table_ref(name, &restricted);
            assert_eq!(via_restricted, via_full, "reference {name}");
            assert_eq!(
                restricted.table_id_for(&via_restricted),
                full.table_id_for(&via_full),
                "reference {name}"
            );
            assert_eq!(restricted.update_epoch, full.update_epoch);
        }
    }
}
