use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};
use std::time::Instant;

use alopex_cluster::{
    ClusterManager, ClusterMode, ClusterStatusSnapshot, MembershipSource, NodeRole, NodeState,
    TableLifecycleEffect,
};
use alopex_core::async_runtime::BoxFuture;
use alopex_core::kv::any::AnyKV;
use alopex_core::kv::async_adapter::{AsyncKVStoreAdapter, AsyncKVTransactionAdapter};
use alopex_core::kv::AsyncKVStore;
use alopex_core::types::TxnMode;
use alopex_sql::catalog::{Catalog, CatalogError, PersistentCatalog};
use alopex_sql::executor::bulk::CopySecurityConfig;
use alopex_sql::storage::async_storage::AsyncTxnBridge;
use alopex_sql::storage::erased::ErasedAsyncSqlTransaction;
use axum::serve::ListenerExt;
use tokio::sync::{broadcast, Semaphore};
use tracing::info;

use crate::audit::AuditLogger;
use crate::auth::AuthMiddleware;
use crate::config::ServerConfig;
use crate::error::{Result, ServerError};
use crate::metrics::Metrics;
use crate::ops::backup::BackupCoordinator;
use crate::ops::distributed_read::{DistributedReadRegistry, RemoteReadWorkerAuthorizer};
use crate::ops::memory::MemoryControlPolicy;
use crate::ops::recovery::{RecoveryCoordinator, RecoveryInfo, UpgradeCoordinator};
use crate::ops::restore::RestoreCoordinator;
use crate::ops::state::{LifecycleStateManager, Mode};
use crate::session::{
    CatalogRollbackEffect, SessionCatalogTxnGuard, SessionConfig, SessionId, SessionManager,
    SessionState, TransactionFactory,
};
use crate::tls;

pub struct Server {
    pub state: Arc<ServerState>,
}

pub struct ServerState {
    pub config: ServerConfig,
    pub cluster_manager: Arc<RwLock<ClusterManager>>,
    pub store: Arc<AnyKV>,
    pub catalog: Arc<RwLock<dyn Catalog + Send + Sync>>,
    pub async_store: Arc<AsyncKVStoreAdapter<AnyKV>>,
    pub session_manager: Arc<SessionManager>,
    pub metrics: Metrics,
    pub audit: AuditLogger,
    pub auth: AuthMiddleware,
    /// Server-injected local authorization recheck for every remote worker.
    pub remote_read_authorizer: RemoteReadWorkerAuthorizer,
    /// Coordinator-owned execution/cleanup registry shared by HTTP cancel,
    /// connection close, timeout, and range-worker cancellation delivery.
    pub distributed_read_registry: DistributedReadRegistry,
    pub start_time: Instant,
    pub lifecycle_state: Arc<LifecycleStateManager>,
    pub recovery_info: RecoveryInfo,
    pub backup_coordinator: BackupCoordinator,
    pub restore_coordinator: RestoreCoordinator,
    pub upgrade_coordinator: UpgradeCoordinator,
    pub admission_permits: Arc<Semaphore>,
    pub admission_waiters: AtomicUsize,
    pub(crate) catalog_ddl_order_gate: Arc<tokio::sync::Mutex<()>>,
    pub(crate) catalog_txn_gate: Arc<tokio::sync::RwLock<()>>,
    pub(crate) memory_policy_override: Arc<RwLock<Option<MemoryControlPolicy>>>,
    /// `ALOPEX_MEMORY_*` read once at startup. A later override still wins.
    env_memory_policy: MemoryControlPolicy,
}

#[derive(Clone, Copy)]
pub(crate) enum SessionFinalizationAction {
    Commit,
    Rollback,
}

pub(crate) enum CatalogTxnOperation {
    Read {
        _guard: tokio::sync::OwnedRwLockReadGuard<()>,
    },
    Write {
        _guard: tokio::sync::OwnedRwLockWriteGuard<()>,
        _ordering: tokio::sync::OwnedMutexGuard<()>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterStartupDiagnostics {
    pub metadata_schema_version: u32,
    pub mode: ClusterMode,
    pub node_id: String,
    pub cluster_id: Option<String>,
    pub advertised_endpoint: Option<String>,
    pub role: NodeRole,
    pub lifecycle_state: NodeState,
    pub membership_source: MembershipSource,
    pub degraded: bool,
    pub http_bind: SocketAddr,
    pub grpc_bind: SocketAddr,
    pub admin_bind: SocketAddr,
}

impl Server {
    pub fn new(config: ServerConfig) -> Result<Self> {
        config.validate()?;
        let cluster_manager = Arc::new(RwLock::new(
            ClusterManager::new(config.cluster_manager_config()?)
                .map_err(|err| ServerError::InvalidConfig(err.to_string()))?,
        ));
        let (store, recovery_info) = RecoveryCoordinator::open_store(&config.data_dir)?;
        let lifecycle_state = Arc::new(LifecycleStateManager::new(Mode::Normal));
        RecoveryCoordinator::apply_initial_mode(&lifecycle_state, &recovery_info);

        let store = Arc::new(store);
        let catalog = load_catalog(store.clone())?;
        let async_store = Arc::new(AsyncKVStoreAdapter::from_arc(
            store.clone(),
            TxnMode::ReadWrite,
        ));
        let metrics = Metrics::new()?;
        let audit = AuditLogger::new(config.audit_log_output.clone())?;
        let auth = AuthMiddleware::new(config.auth_mode.clone());
        let remote_read_authorizer =
            RemoteReadWorkerAuthorizer::new(auth.local_read_authorization_recheck());
        let distributed_read_registry = DistributedReadRegistry::new();

        let memory_policy_override = Arc::new(RwLock::new(None));
        let env_memory_policy = MemoryControlPolicy::from_env();
        let txn_factory = build_txn_factory(
            async_store.clone(),
            catalog.clone(),
            metrics.clone(),
            config.copy_security_config()?,
            memory_policy_override.clone(),
            env_memory_policy.clone(),
        );
        let session_manager = Arc::new(SessionManager::new(
            SessionConfig {
                ttl: config.session_ttl,
            },
            txn_factory,
        ));
        let data_dir = config.data_dir.clone();
        let checkpoint = {
            let store = store.clone();
            Arc::new(move || match store.as_ref() {
                AnyKV::Lsm(kv) => {
                    kv.checkpoint()?;
                    Ok(())
                }
                _ => Err(ServerError::BadRequest(
                    "checkpoint unsupported for current storage engine".to_string(),
                )),
            })
        };
        let backup_coordinator =
            BackupCoordinator::new(data_dir.clone(), lifecycle_state.clone(), checkpoint);
        let restore_coordinator = RestoreCoordinator::new(data_dir, lifecycle_state.clone());
        let upgrade_coordinator = UpgradeCoordinator::new(&config.data_dir);
        let admission_permits = Arc::new(Semaphore::new(config.max_concurrency));

        let state = Arc::new(ServerState {
            config,
            cluster_manager,
            store,
            catalog,
            async_store,
            session_manager,
            metrics,
            audit,
            auth,
            remote_read_authorizer,
            distributed_read_registry,
            start_time: Instant::now(),
            lifecycle_state,
            recovery_info,
            backup_coordinator,
            restore_coordinator,
            upgrade_coordinator,
            admission_permits,
            admission_waiters: AtomicUsize::new(0),
            catalog_ddl_order_gate: Arc::new(tokio::sync::Mutex::new(())),
            catalog_txn_gate: Arc::new(tokio::sync::RwLock::new(())),
            memory_policy_override,
            env_memory_policy,
        });
        let weak_state = Arc::downgrade(&state);
        state
            .session_manager
            .set_expired_handle_finalizer(Arc::new(move |handle| {
                if let Some(state) = weak_state.upgrade() {
                    drop(state.finalize_handle(handle, SessionFinalizationAction::Rollback));
                }
            }));
        Ok(Self { state })
    }

    pub async fn run(self) -> Result<()> {
        if self.state.config.tracing_enabled {
            init_tracing();
        }
        emit_cluster_startup_diagnostics(&self.state)?;
        info!(
            max_concurrency = self.state.config.max_concurrency,
            max_queue_len = self.state.config.max_queue_len,
            query_timeout_ms = self.state.config.query_timeout.as_millis(),
            "Admission control configuration applied"
        );

        let (shutdown_tx, _) = broadcast::channel(2);
        let http_state = self.state.clone();
        let admin_state = self.state.clone();
        let grpc_state = self.state.clone();
        let cleanup_state = self.state.clone();
        let http_shutdown = shutdown_tx.subscribe();
        let admin_shutdown = shutdown_tx.subscribe();
        let grpc_shutdown = shutdown_tx.subscribe();
        let cleanup_shutdown = shutdown_tx.subscribe();

        let tls_config = if let Some(tls) = &self.state.config.tls {
            let config = tls::build_rustls_config(tls)?;
            Some(axum_server::tls_rustls::RustlsConfig::from_config(config))
        } else {
            None
        };

        let http_task = tokio::spawn(run_http(http_state, tls_config.clone(), http_shutdown));
        let admin_task = tokio::spawn(run_admin(admin_state, tls_config, admin_shutdown));
        let grpc_task = tokio::spawn(run_grpc(grpc_state, grpc_shutdown));
        let cleanup_task = tokio::spawn(run_cleanup(cleanup_state, cleanup_shutdown));

        wait_for_shutdown(shutdown_tx.clone()).await;
        let _ = shutdown_tx.send(());

        http_task
            .await
            .map_err(|err| ServerError::Internal(err.to_string()))??;
        admin_task
            .await
            .map_err(|err| ServerError::Internal(err.to_string()))??;
        grpc_task
            .await
            .map_err(|err| ServerError::Internal(err.to_string()))??;
        cleanup_task
            .await
            .map_err(|err| ServerError::Internal(err.to_string()))??;

        self.state.audit.flush()?;
        Ok(())
    }
}

impl ServerState {
    pub(crate) fn finalize_session(
        self: &Arc<Self>,
        session_id: &SessionId,
        action: SessionFinalizationAction,
    ) -> BoxFuture<'static, Result<()>> {
        let session_state = match action {
            SessionFinalizationAction::Commit => SessionState::Committing,
            SessionFinalizationAction::Rollback => SessionState::RollingBack,
        };
        let handle = match self
            .session_manager
            .take_handle_for_finalization(session_id, session_state)
        {
            Ok(handle) => handle,
            Err(err) => return Box::pin(async move { Err(err) }),
        };
        self.finalize_handle(handle, action)
    }

    fn finalize_handle(
        self: &Arc<Self>,
        handle: crate::session::TxnHandle,
        action: SessionFinalizationAction,
    ) -> BoxFuture<'static, Result<()>> {
        let state = Arc::clone(self);
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        let task = async move {
            let operation = handle.lock_operation().await;
            let _catalog_txn_guard = match handle.take_catalog_txn_guard(&operation).await {
                Some(guard) => guard,
                None => SessionCatalogTxnGuard::Read {
                    _guard: Arc::clone(&state.catalog_txn_gate).read_owned().await,
                },
            };
            let result = match action {
                SessionFinalizationAction::Commit => {
                    let finalization = handle.finalize_commit_with_operation(&operation).await;
                    match finalization.transaction {
                        Ok(()) if finalization.lifecycle_effects.is_empty() => Ok(()),
                        Ok(()) => state
                            .apply_table_lifecycle_effects(finalization.lifecycle_effects)
                            .and_then(|()| crate::http::sql::sync_catalog_to_store(&state)),
                        Err(transaction_error) => {
                            let catalog_rollback = state.apply_catalog_rollback_effects(
                                finalization.catalog_rollback_effects,
                            );
                            match catalog_rollback {
                                Ok(()) => Err(ServerError::Sql(transaction_error.into())),
                                Err(catalog_error) => Err(ServerError::Internal(format!(
                                    "session commit failed: {transaction_error}; catalog rollback: {catalog_error}"
                                ))),
                            }
                        }
                    }
                }
                SessionFinalizationAction::Rollback => {
                    let finalization = handle.finalize_rollback_with_operation(&operation).await;
                    let transaction = finalization
                        .transaction
                        .map_err(|err| ServerError::Sql(err.into()));
                    let catalog =
                        state.apply_catalog_rollback_effects(finalization.catalog_rollback_effects);
                    match (transaction, catalog) {
                        (Ok(()), Ok(())) => Ok(()),
                        (transaction, catalog) => Err(ServerError::Internal(format!(
                            "session rollback failed: transaction rollback: {}; catalog rollback: {}",
                            finalization_result(&transaction),
                            finalization_result(&catalog),
                        ))),
                    }
                }
            };
            drop(operation);
            drop(_catalog_txn_guard);
            drop(state);
            if let Err(Err(err)) = response_tx.send(result) {
                tracing::error!(error = %err, "detached session finalization failed");
            }
        };
        // Poll on the caller when it awaits. Drop still starts the remainder,
        // including a future that was never polled.
        Box::pin(InlineOrDetach {
            work: Some(Box::pin(task)),
            response_rx: Some(response_rx),
            handle: tokio::runtime::Handle::current(),
        })
    }

    pub fn cluster_status_snapshot(&self) -> Result<ClusterStatusSnapshot> {
        let snapshot = self
            .cluster_manager
            .read()
            .map_err(|err| ServerError::Internal(format!("cluster manager lock poisoned: {err}")))?
            .status_snapshot();
        Ok(snapshot)
    }

    pub fn cluster_join(&self) -> Result<ClusterStatusSnapshot> {
        self.cluster_membership_transition("join")
    }

    pub fn cluster_leave(&self) -> Result<ClusterStatusSnapshot> {
        self.cluster_membership_transition("leave")
    }

    fn cluster_membership_transition(&self, action: &str) -> Result<ClusterStatusSnapshot> {
        let mut manager = self.cluster_manager.write().map_err(|err| {
            ServerError::Internal(format!("cluster manager lock poisoned: {err}"))
        })?;
        if manager.status_snapshot().mode == ClusterMode::SingleNode {
            return Err(ServerError::BadRequest(format!(
                "cluster {action} requires cluster_aware mode"
            )));
        }
        let snapshot = match action {
            "join" => manager.join(),
            "leave" => manager.leave(),
            _ => unreachable!("cluster membership action is fixed by caller"),
        }
        .map_err(|err| ServerError::BadRequest(err.to_string()))?;
        Ok(snapshot)
    }

    pub fn cluster_startup_diagnostics(&self) -> Result<ClusterStartupDiagnostics> {
        ClusterStartupDiagnostics::from_state(self)
    }

    pub fn apply_table_lifecycle_effects(&self, effects: Vec<TableLifecycleEffect>) -> Result<()> {
        if effects.is_empty() {
            return Ok(());
        }
        let mut manager = self.cluster_manager.write().map_err(|err| {
            ServerError::Internal(format!("cluster manager lock poisoned: {err}"))
        })?;
        for effect in effects {
            manager
                .apply_table_lifecycle_effect(effect)
                .map_err(|err| ServerError::Internal(err.to_string()))?;
        }
        Ok(())
    }

    pub fn apply_catalog_rollback_effects(
        &self,
        effects: Vec<CatalogRollbackEffect>,
    ) -> Result<()> {
        self.rollback_catalog(effects, false)
    }

    pub(crate) fn rollback_catalog(
        &self,
        effects: Vec<CatalogRollbackEffect>,
        bookkeeping_failed: bool,
    ) -> Result<()> {
        if effects.is_empty() && !bookkeeping_failed {
            return Ok(());
        }
        let restoring_bookkeeping_snapshot = effects.iter().any(|effect| {
            matches!(
                effect,
                CatalogRollbackEffect::RestoreTablesAfterBookkeepingFailure { .. }
            )
        });
        let mut catalog = self
            .catalog
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut protected_tables = std::collections::HashSet::new();
        let mut protected_indexes = std::collections::HashSet::new();
        let mut result = Ok(());
        for effect in effects.into_iter().rev() {
            let (mut tables, indexes): (Vec<String>, Vec<String>) = match &effect {
                CatalogRollbackEffect::RestoreTables { before, after } => (
                    before
                        .iter()
                        .chain(after)
                        .map(|state| state.name.clone())
                        .collect(),
                    before
                        .iter()
                        .chain(after)
                        .flat_map(|state| state.indexes.iter().map(|index| index.name.clone()))
                        .collect(),
                ),
                CatalogRollbackEffect::RestoreTablesAfterBookkeepingFailure { before } => (
                    before.iter().map(|state| state.name.clone()).collect(),
                    before
                        .iter()
                        .flat_map(|state| state.indexes.iter().map(|index| index.name.clone()))
                        .collect(),
                ),
                CatalogRollbackEffect::DropTable { table_name, .. } => (
                    vec![table_name.clone()],
                    catalog
                        .get_indexes_for_table(table_name)
                        .into_iter()
                        .map(|index| index.name.clone())
                        .collect(),
                ),
                CatalogRollbackEffect::CreateTable { table, indexes } => (
                    vec![table.name.clone()],
                    indexes.iter().map(|index| index.name.clone()).collect(),
                ),
                CatalogRollbackEffect::DropIndex { index_name, .. } => {
                    (Vec::new(), vec![index_name.clone()])
                }
                CatalogRollbackEffect::CreateIndex { index, .. } => {
                    (vec![index.table.clone()], vec![index.name.clone()])
                }
            };
            tables.extend(
                indexes
                    .iter()
                    .filter_map(|name| catalog.get_index(name).map(|index| index.table.clone())),
            );
            // A failed undo must also protect its dependants from later cascades.
            // Continue only independent undo, preserving the first error.
            if tables.iter().any(|name| protected_tables.contains(name))
                || indexes.iter().any(|name| protected_indexes.contains(name))
            {
                protected_tables.extend(tables);
                protected_indexes.extend(indexes);
                continue;
            }
            let effect_result = (|| {
                match effect {
                    CatalogRollbackEffect::RestoreTables { before, after } => {
                        crate::catalog_rollback::restore(&mut *catalog, &before, &after)?;
                    }
                    CatalogRollbackEffect::RestoreTablesAfterBookkeepingFailure { before } => {
                        crate::catalog_rollback::restore_after_bookkeeping_failure(
                            &mut *catalog,
                            &before,
                        )?;
                    }
                    CatalogRollbackEffect::DropTable {
                        table_name,
                        table_id,
                    } => {
                        if let Some(current) = catalog.get_table(&table_name) {
                            if current.table_id != table_id {
                                return Err(ServerError::Conflict(format!(
                                    "rollback table identity changed: {table_name}"
                                )));
                            }
                            catalog
                                .drop_table(&table_name)
                                .map_err(|err| ServerError::Internal(err.to_string()))?;
                        }
                    }
                    CatalogRollbackEffect::CreateTable { table, indexes } => {
                        if catalog
                            .get_table(&table.name)
                            .is_some_and(|current| current.table_id != table.table_id)
                        {
                            return Err(ServerError::Conflict(format!(
                                "rollback table identity changed: {}",
                                table.name
                            )));
                        }
                        // Check all dependent identities before changing this table.
                        for index in &indexes {
                            if catalog
                                .get_index(&index.name)
                                .is_some_and(|current| current.index_id != index.index_id)
                            {
                                return Err(ServerError::Conflict(format!(
                                    "rollback index identity changed: {}",
                                    index.name
                                )));
                            }
                        }
                        if !catalog.table_exists(&table.name) {
                            catalog
                                .create_table(*table)
                                .map_err(|err| ServerError::Internal(err.to_string()))?;
                        }
                        for index in indexes {
                            if !catalog.index_exists(&index.name) {
                                catalog
                                    .create_index(index)
                                    .map_err(|err| ServerError::Internal(err.to_string()))?;
                            }
                        }
                    }
                    CatalogRollbackEffect::DropIndex {
                        index_name,
                        index_id,
                    } => {
                        if let Some(current) = catalog.get_index(&index_name) {
                            if current.index_id != index_id {
                                return Err(ServerError::Conflict(format!(
                                    "rollback index identity changed: {index_name}"
                                )));
                            }
                            catalog
                                .drop_index(&index_name)
                                .map_err(|err| ServerError::Internal(err.to_string()))?;
                        }
                    }
                    CatalogRollbackEffect::CreateIndex { index, table_id } => {
                        if catalog.get_table(&index.table).map(|table| table.table_id)
                            != Some(table_id)
                        {
                            return Err(ServerError::Conflict(format!(
                                "rollback index table identity changed: {}",
                                index.table
                            )));
                        }
                        if let Some(current) = catalog.get_index(&index.name) {
                            if current.index_id != index.index_id {
                                return Err(ServerError::Conflict(format!(
                                    "rollback index identity changed: {}",
                                    index.name
                                )));
                            }
                        } else {
                            catalog
                                .create_index(*index)
                                .map_err(|err| ServerError::Internal(err.to_string()))?;
                        }
                    }
                }
                Ok(())
            })();
            if effect_result.is_err() {
                protected_tables.extend(tables);
                protected_indexes.extend(indexes);
            }
            result = result.and(effect_result);
        }
        if (bookkeeping_failed || restoring_bookkeeping_snapshot) && result.is_ok() {
            self.catalog.clear_poison();
        }
        result
    }

    pub fn set_memory_policy(&self, policy: Option<MemoryControlPolicy>) {
        if let Ok(mut guard) = self.memory_policy_override.write() {
            *guard = policy;
        }
    }

    pub fn effective_memory_policy(&self) -> MemoryControlPolicy {
        if let Some(policy) = self
            .memory_policy_override
            .read()
            .ok()
            .and_then(|policy| policy.clone())
        {
            return policy.with_metrics(self.metrics.clone());
        }
        self.env_memory_policy
            .clone()
            .with_metrics(self.metrics.clone())
    }

    pub async fn begin_sql_txn(
        &self,
    ) -> Result<AsyncTxnBridge<'static, AsyncKVTransactionAdapter>> {
        self.begin_sql_txn_with_mode(TxnMode::ReadWrite).await
    }

    pub async fn begin_sql_txn_with_mode(
        &self,
        mode: TxnMode,
    ) -> Result<AsyncTxnBridge<'static, AsyncKVTransactionAdapter>> {
        let txn = self.async_store.begin_async_with_mode(mode).await?;
        let mut bridge = AsyncTxnBridge::with_catalog(txn, mode, self.catalog.clone());
        let policy = self.effective_memory_policy().sql_policy();
        bridge.set_memory_policy(policy);
        bridge.set_copy_security(self.config.copy_security_config()?);
        Ok(bridge)
    }
}

struct InlineOrDetach {
    work: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    response_rx: Option<tokio::sync::oneshot::Receiver<Result<()>>>,
    handle: tokio::runtime::Handle,
}

impl Future for InlineOrDetach {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let work_done = match this.work.as_mut() {
            Some(work) => work.as_mut().poll(cx).is_ready(),
            None => false,
        };
        if work_done {
            this.work = None;
        }
        let Some(receiver) = this.response_rx.as_mut() else {
            return Poll::Ready(Err(ServerError::Internal(
                "session finalization coordinator stopped before responding".into(),
            )));
        };
        match Pin::new(receiver).poll(cx) {
            Poll::Ready(Ok(result)) => {
                this.response_rx = None;
                Poll::Ready(result)
            }
            Poll::Ready(Err(_)) => {
                this.response_rx = None;
                Poll::Ready(Err(ServerError::Internal(
                    "session finalization coordinator stopped before responding".into(),
                )))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for InlineOrDetach {
    fn drop(&mut self) {
        if let Some(work) = self.work.take() {
            self.handle.spawn(work);
        }
    }
}

fn finalization_result(result: &Result<()>) -> String {
    match result {
        Ok(()) => "ok".into(),
        Err(err) => err.to_string(),
    }
}

impl ClusterStartupDiagnostics {
    fn from_state(state: &ServerState) -> Result<Self> {
        let snapshot = state.cluster_status_snapshot()?;
        let identity = &snapshot.identity;

        Ok(Self {
            metadata_schema_version: snapshot.schema_version,
            mode: snapshot.mode,
            node_id: identity.node_id.as_str().to_string(),
            cluster_id: identity
                .cluster_id
                .as_ref()
                .map(|cluster_id| cluster_id.as_str().to_string()),
            advertised_endpoint: identity
                .advertised_endpoint
                .as_ref()
                .map(|endpoint| endpoint.as_str().to_string()),
            role: identity.role,
            lifecycle_state: identity.lifecycle_state,
            membership_source: snapshot.membership.source,
            degraded: snapshot.degraded,
            http_bind: state.config.http_bind,
            grpc_bind: state.config.grpc_bind,
            admin_bind: state.config.admin_bind,
        })
    }
}

fn emit_cluster_startup_diagnostics(state: &ServerState) -> Result<()> {
    let diagnostics = state.cluster_startup_diagnostics()?;
    info!(
        metadata_schema_version = diagnostics.metadata_schema_version,
        cluster_mode = ?diagnostics.mode,
        node_id = %diagnostics.node_id,
        cluster_id = ?diagnostics.cluster_id,
        advertised_endpoint = ?diagnostics.advertised_endpoint,
        role = ?diagnostics.role,
        lifecycle_state = ?diagnostics.lifecycle_state,
        membership_source = ?diagnostics.membership_source,
        degraded = diagnostics.degraded,
        http_bind = %diagnostics.http_bind,
        grpc_bind = %diagnostics.grpc_bind,
        admin_bind = %diagnostics.admin_bind,
        "Cluster startup configuration applied"
    );
    Ok(())
}

fn build_txn_factory(
    store: Arc<AsyncKVStoreAdapter<AnyKV>>,
    catalog: Arc<RwLock<dyn Catalog + Send + Sync>>,
    metrics: Metrics,
    copy_security: CopySecurityConfig,
    memory_policy_override: Arc<RwLock<Option<MemoryControlPolicy>>>,
    env_memory_policy: MemoryControlPolicy,
) -> TransactionFactory {
    Arc::new(move || {
        let store = store.clone();
        let catalog = catalog.clone();
        let metrics = metrics.clone();
        let copy_security = copy_security.clone();
        let memory_policy_override = memory_policy_override.clone();
        let env_memory_policy = env_memory_policy.clone();
        Box::pin(async move {
            let txn = store.begin_async().await?;
            let mut bridge: AsyncTxnBridge<'static, AsyncKVTransactionAdapter> =
                AsyncTxnBridge::with_catalog(txn, TxnMode::ReadWrite, catalog);
            let policy = {
                let guard = memory_policy_override.read().ok();
                match guard.and_then(|g| g.clone()) {
                    Some(policy) => policy.with_metrics(metrics).sql_policy(),
                    None => env_memory_policy.with_metrics(metrics).sql_policy(),
                }
            };
            bridge.set_memory_policy(policy);
            bridge.set_copy_security(copy_security);
            Ok(Box::new(bridge) as Box<dyn ErasedAsyncSqlTransaction>)
        })
    })
}

fn load_catalog(store: Arc<AnyKV>) -> Result<Arc<RwLock<dyn Catalog + Send + Sync>>> {
    let catalog = match PersistentCatalog::load(store.clone()) {
        Ok(catalog) => catalog,
        Err(CatalogError::Kv(alopex_core::Error::NotFound)) => PersistentCatalog::new(store),
        Err(err) => return Err(ServerError::Catalog(err)),
    };
    let catalog: Arc<RwLock<dyn Catalog + Send + Sync>> = Arc::new(RwLock::new(catalog));
    Ok(catalog)
}

async fn run_http(
    state: Arc<ServerState>,
    tls_config: Option<axum_server::tls_rustls::RustlsConfig>,
    mut shutdown: broadcast::Receiver<()>,
) -> Result<()> {
    let app = crate::http::router(state.clone());
    let addr = state.config.http_bind;

    if let Some(tls) = tls_config {
        let handle = axum_server::Handle::new();
        let shutdown_handle = handle.clone();
        tokio::spawn(async move {
            let _ = shutdown.recv().await;
            shutdown_handle.graceful_shutdown(Some(std::time::Duration::from_secs(10)));
        });
        axum_server::bind_rustls(addr, tls)
            .handle(handle)
            .serve(app.into_make_service())
            .await
            .map_err(|err| ServerError::Internal(err.to_string()))?;
    } else {
        let unix_shutdown = shutdown.resubscribe();
        let shutdown_signal = async move {
            let _ = shutdown.recv().await;
        };
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(ServerError::Io)?;
        let unix_app = app.clone();
        let unix_path = state.config.http_unix_socket.clone();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let unix_task = tokio::spawn(async move {
            serve_http_unix(unix_path, unix_app, unix_shutdown, ready_tx).await
        });
        match ready_rx.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err),
            Err(err) => return Err(ServerError::Internal(err.to_string())),
        }
        axum::serve(
            listener.tap_io(|stream| {
                let _ = stream.set_nodelay(true);
            }),
            app.into_make_service(),
        )
        .with_graceful_shutdown(shutdown_signal)
        .await
        .map_err(|err| ServerError::Internal(err.to_string()))?;
        match unix_task.await {
            Ok(result) => result?,
            Err(err) => return Err(ServerError::Internal(err.to_string())),
        }
    }
    Ok(())
}

async fn serve_http_unix(
    path: Option<std::path::PathBuf>,
    app: axum::Router,
    mut shutdown: broadcast::Receiver<()>,
    ready: tokio::sync::oneshot::Sender<Result<()>>,
) -> Result<()> {
    let Some(path) = path else {
        let _ = ready.send(Ok(()));
        let _ = shutdown.recv().await;
        return Ok(());
    };
    #[cfg(not(unix))]
    {
        let _ = (path, app);
        return Err(ServerError::InvalidConfig(
            "http_unix_socket is supported only on Unix".into(),
        ));
    }
    #[cfg(unix)]
    {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
        let listener = match tokio::net::UnixListener::bind(&path) {
            Ok(listener) => listener,
            Err(err) => {
                let err = ServerError::Io(err);
                let _ = ready.send(Err(ServerError::Internal(err.to_string())));
                return Err(ServerError::Internal("http_unix_socket bind failed".into()));
            }
        };
        use std::os::unix::fs::PermissionsExt;
        if let Err(err) = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)) {
            let _ = ready.send(Err(err.into()));
            return Err(ServerError::Internal(
                "http_unix_socket permissions failed".into(),
            ));
        }
        let _ = ready.send(Ok(()));
        let shutdown_signal = async move {
            let _ = shutdown.recv().await;
        };
        axum::serve(listener, app.into_make_service())
            .with_graceful_shutdown(shutdown_signal)
            .await
            .map_err(|err| ServerError::Internal(err.to_string()))?;
        Ok(())
    }
}

async fn run_admin(
    state: Arc<ServerState>,
    tls_config: Option<axum_server::tls_rustls::RustlsConfig>,
    mut shutdown: broadcast::Receiver<()>,
) -> Result<()> {
    let app = crate::http::admin_router(state.clone());
    let addr = state.config.admin_bind;

    if let Some(tls) = tls_config {
        let handle = axum_server::Handle::new();
        let shutdown_handle = handle.clone();
        tokio::spawn(async move {
            let _ = shutdown.recv().await;
            shutdown_handle.graceful_shutdown(Some(std::time::Duration::from_secs(10)));
        });
        axum_server::bind_rustls(addr, tls)
            .handle(handle)
            .serve(app.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .map_err(|err| ServerError::Internal(err.to_string()))?;
    } else {
        let shutdown_signal = async move {
            let _ = shutdown.recv().await;
        };
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(ServerError::Io)?;
        axum::serve(
            listener.tap_io(|stream| {
                let _ = stream.set_nodelay(true);
            }),
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown_signal)
        .await
        .map_err(|err| ServerError::Internal(err.to_string()))?;
    }
    Ok(())
}

async fn run_grpc(state: Arc<ServerState>, shutdown: broadcast::Receiver<()>) -> Result<()> {
    let addr = state.config.grpc_bind;
    crate::grpc::serve(state, addr, shutdown).await
}

async fn run_cleanup(state: Arc<ServerState>, mut shutdown: broadcast::Receiver<()>) -> Result<()> {
    let mut interval = tokio::time::interval(state.config.session_ttl);
    loop {
        tokio::select! {
            _ = interval.tick() => {
                state.session_manager.cleanup_expired();
                state
                    .distributed_read_registry
                    .cleanup_after(state.config.session_ttl);
            }
            _ = shutdown.recv() => break,
        }
    }
    Ok(())
}

async fn wait_for_shutdown(signal: broadcast::Sender<()>) {
    #[cfg(unix)]
    let mut term = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(signal) => signal,
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
            let _ = signal.send(());
            return;
        }
    };

    #[cfg(unix)]
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }

    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }

    let _ = signal.send(());
}

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ClusterServerConfig;
    use alopex_cluster::{
        ClusterId, ClusterIdentity, ClusterManagerConfig, Endpoint, MemberIdentity, MemberStatus,
        MembershipView, NodeId, PlacementLifecycleState, PlacementMetadata, RoutingTarget,
        TableRef,
    };
    use alopex_sql::storage::AsyncSqlTransaction;

    #[tokio::test]
    async fn dropped_finalization_response_still_applies_catalog_rollback() {
        use alopex_sql::planner::plan_sql_for_routing;

        let temp = tempfile::tempdir().unwrap();
        let server = Server::new(ServerConfig {
            data_dir: temp.path().to_path_buf(),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..ServerConfig::default()
        })
        .unwrap();
        let state = server.state.clone();
        let session_id = state.session_manager.create_session().await.unwrap();
        let handle = state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .unwrap();
        let table = {
            let catalog = state.catalog.read().unwrap();
            let planned = plan_sql_for_routing(
                &*catalog,
                "CREATE TABLE cancelled_finalization (id INTEGER)",
            )
            .unwrap();
            let alopex_sql::planner::LogicalPlan::CreateTable { table, .. } = &planned[0].plan
            else {
                panic!("expected CREATE TABLE plan");
            };
            table.clone()
        };
        let table_id = table.table_id;
        state.catalog.write().unwrap().create_table(table).unwrap();
        handle
            .buffer_catalog_rollback_effects(vec![CatalogRollbackEffect::DropTable {
                table_name: "cancelled_finalization".into(),
                table_id,
            }])
            .await;

        let response = state.finalize_session(&session_id, SessionFinalizationAction::Rollback);
        drop(response);

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if !state
                    .catalog
                    .read()
                    .unwrap()
                    .table_exists("cancelled_finalization")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached finalization coordinator must apply catalog rollback");
    }

    #[tokio::test]
    async fn dropped_commit_response_still_commits_publishes_and_persists_catalog() {
        use alopex_sql::planner::plan_sql_for_routing;

        let temp = tempfile::tempdir().unwrap();
        let server = Server::new(ServerConfig {
            data_dir: temp.path().to_path_buf(),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..ServerConfig::default()
        })
        .unwrap();
        let state = server.state.clone();
        let session_id = state.session_manager.create_session().await.unwrap();
        let handle = state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .unwrap();
        let table = {
            let catalog = state.catalog.read().unwrap();
            let planned =
                plan_sql_for_routing(&*catalog, "CREATE TABLE cancelled_commit (id INTEGER)")
                    .unwrap();
            let alopex_sql::planner::LogicalPlan::CreateTable { table, .. } = &planned[0].plan
            else {
                panic!("expected CREATE TABLE plan");
            };
            table.clone()
        };
        let table_id = table.table_id;
        let table_ref = TableRef::new(format!(
            "{}.{}.{}",
            table.catalog_name, table.namespace_name, table.name
        ));
        state.catalog.write().unwrap().create_table(table).unwrap();

        let stale_table_id = table_id.wrapping_add(1);
        let mut placement = PlacementMetadata::new(table_ref.clone(), stale_table_id, 7);
        placement.targets.push(RoutingTarget::table(
            "node-a",
            table_ref.clone(),
            stale_table_id,
        ));
        let identity = ClusterIdentity {
            cluster_id: Some(ClusterId::new("cluster-a")),
            advertised_endpoint: Some(Endpoint::new("127.0.0.1:7001")),
            ..ClusterIdentity::new("node-a", NodeRole::Worker, NodeState::Active)
        };
        let mut membership = MembershipView::new(MembershipSource::Persisted, 7);
        membership.members.push(MemberStatus {
            identity: MemberIdentity {
                node_id: NodeId::new("node-a"),
                cluster_id: Some(ClusterId::new("cluster-a")),
                advertised_endpoint: Some(Endpoint::new("127.0.0.1:7001")),
                role: NodeRole::Worker,
            },
            raw_reachability_state: None,
            derived_state: NodeState::Active,
            transition_reason: Some("test".to_string()),
        });
        let mut cluster_config = ClusterManagerConfig::cluster_aware(identity);
        cluster_config.membership_source = MembershipSource::Persisted;
        cluster_config.initial_membership = Some(membership);
        cluster_config.initial_placements = vec![placement];
        *state.cluster_manager.write().unwrap() = ClusterManager::new(cluster_config).unwrap();

        handle
            .execute("INSERT INTO cancelled_commit VALUES (42)")
            .await
            .unwrap();
        handle
            .buffer_table_lifecycle_effects(vec![TableLifecycleEffect::Created {
                table_ref: table_ref.clone(),
                table_id,
            }])
            .await;
        let operation = handle.lock_operation().await;
        let catalog_ordering = Arc::clone(&state.catalog_ddl_order_gate).lock_owned().await;
        let catalog_guard = Arc::clone(&state.catalog_txn_gate).write_owned().await;
        handle
            .store_catalog_write_guard(catalog_guard, catalog_ordering, &operation)
            .await;

        let response = state.finalize_session(&session_id, SessionFinalizationAction::Commit);
        drop(response);
        drop(operation);

        let completed = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            state.catalog_txn_gate.read(),
        )
        .await
        .expect("detached commit must complete catalog finalization");
        drop(completed);

        let persisted = PersistentCatalog::load(state.store.clone()).unwrap();
        assert_eq!(
            persisted.get_table("cancelled_commit").unwrap().table_id,
            table_id
        );
        let placement = state
            .cluster_status_snapshot()
            .unwrap()
            .placement
            .placements
            .into_iter()
            .find(|placement| {
                placement.table_ref == table_ref && placement.table_id == stale_table_id
            })
            .expect("stale placement");
        assert_eq!(placement.lifecycle_state, PlacementLifecycleState::Stale);

        let mut txn = state.begin_sql_txn().await.unwrap();
        let result = txn
            .async_execute("SELECT id FROM cancelled_commit")
            .await
            .unwrap();
        txn.async_rollback().await.unwrap();
        let alopex_sql::executor::ExecutionResult::Query(query) = result else {
            panic!("expected committed row query");
        };
        assert_eq!(
            query.rows,
            vec![vec![alopex_sql::storage::SqlValue::Integer(42)]]
        );
    }

    #[tokio::test]
    async fn expired_session_cleanup_waits_for_in_flight_operation_before_catalog_rollback() {
        use alopex_sql::planner::plan_sql_for_routing;

        let temp = tempfile::tempdir().unwrap();
        let server = Server::new(ServerConfig {
            data_dir: temp.path().to_path_buf(),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..ServerConfig::default()
        })
        .unwrap();
        let state = server.state.clone();
        let session_id = state.session_manager.create_session().await.unwrap();
        let handle = state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .unwrap();
        let table = {
            let catalog = state.catalog.read().unwrap();
            let planned =
                plan_sql_for_routing(&*catalog, "CREATE TABLE expired_in_flight_ddl (id INTEGER)")
                    .unwrap();
            let alopex_sql::planner::LogicalPlan::CreateTable { table, .. } = &planned[0].plan
            else {
                panic!("expected CREATE TABLE plan");
            };
            table.clone()
        };
        let table_id = table.table_id;
        state.catalog.write().unwrap().create_table(table).unwrap();
        handle
            .buffer_catalog_rollback_effects(vec![CatalogRollbackEffect::DropTable {
                table_name: "expired_in_flight_ddl".into(),
                table_id,
            }])
            .await;
        let operation = handle.lock_operation().await;

        state.session_manager.expire_now(&session_id);
        state.session_manager.cleanup_expired();
        assert_eq!(state.session_manager.active_session_count(), 0);
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(state
            .catalog
            .read()
            .unwrap()
            .table_exists("expired_in_flight_ddl"));

        drop(operation);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if !state
                    .catalog
                    .read()
                    .unwrap()
                    .table_exists("expired_in_flight_ddl")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("expiry finalization must resume after the operation releases");
    }

    #[test]
    fn server_state_exposes_default_single_node_cluster_manager() {
        let temp = tempfile::tempdir().unwrap();
        let server = Server::new(ServerConfig {
            data_dir: temp.path().to_path_buf(),
            ..ServerConfig::default()
        })
        .unwrap();

        let snapshot = server.state.cluster_status_snapshot().unwrap();
        assert_eq!(snapshot.mode, ClusterMode::SingleNode);
        assert_eq!(snapshot.identity.node_id.as_str(), "local");
        assert_eq!(snapshot.identity.lifecycle_state, NodeState::Unconfigured);
        assert_eq!(snapshot.membership.source, MembershipSource::LocalDefault);
        assert!(!snapshot.degraded);

        let diagnostics = server.state.cluster_startup_diagnostics().unwrap();
        assert_eq!(diagnostics.mode, ClusterMode::SingleNode);
        assert_eq!(diagnostics.node_id, "local");
        assert_eq!(diagnostics.cluster_id, None);
        assert_eq!(
            diagnostics.membership_source,
            MembershipSource::LocalDefault
        );
        assert_eq!(
            diagnostics.metadata_schema_version,
            alopex_cluster::CLUSTER_METADATA_SCHEMA_VERSION
        );
        assert!(!diagnostics.degraded);
    }

    #[test]
    fn server_state_exposes_cluster_aware_configured_identity() {
        let temp = tempfile::tempdir().unwrap();
        let server = Server::new(ServerConfig {
            data_dir: temp.path().to_path_buf(),
            cluster: ClusterServerConfig {
                mode: ClusterMode::ClusterAware,
                node_id: Some("node-a".to_string()),
                cluster_id: Some("cluster-a".to_string()),
                advertised_endpoint: Some("127.0.0.1:7001".to_string()),
                role: NodeRole::Worker,
                lifecycle_state: NodeState::Active,
                membership_source_available: false,
                ..ClusterServerConfig::default()
            },
            ..ServerConfig::default()
        })
        .unwrap();

        let snapshot = server.state.cluster_status_snapshot().unwrap();
        assert_eq!(snapshot.mode, ClusterMode::ClusterAware);
        assert_eq!(snapshot.identity.node_id.as_str(), "node-a");
        assert_eq!(snapshot.identity.role, NodeRole::Worker);
        assert_eq!(snapshot.identity.lifecycle_state, NodeState::Active);
        assert_eq!(snapshot.membership.source, MembershipSource::Chirps);
        assert_eq!(snapshot.membership.members.len(), 1);
        assert!(snapshot.degraded);

        let diagnostics = server.state.cluster_startup_diagnostics().unwrap();
        assert_eq!(diagnostics.mode, ClusterMode::ClusterAware);
        assert_eq!(diagnostics.node_id, "node-a");
        assert_eq!(diagnostics.cluster_id.as_deref(), Some("cluster-a"));
        assert_eq!(
            diagnostics.advertised_endpoint.as_deref(),
            Some("127.0.0.1:7001")
        );
        assert_eq!(diagnostics.role, NodeRole::Worker);
        assert_eq!(diagnostics.membership_source, MembershipSource::Chirps);
        assert!(diagnostics.degraded);
    }

    #[test]
    fn server_new_rejects_invalid_cluster_identity_before_store_open() {
        let result = Server::new(ServerConfig {
            cluster: ClusterServerConfig {
                mode: ClusterMode::ClusterAware,
                node_id: Some("node-a".to_string()),
                cluster_id: Some("cluster-a".to_string()),
                advertised_endpoint: Some("127.0.0.1:7001".to_string()),
                lifecycle_state: NodeState::Unconfigured,
                ..ClusterServerConfig::default()
            },
            ..ServerConfig::default()
        });

        let err = match result {
            Ok(_) => panic!("invalid cluster identity should fail"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("unconfigured lifecycle state"));
    }
}
