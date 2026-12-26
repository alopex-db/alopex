//! Process-local cache for planned SQL.
//!
//! The key is the statement text, the catalog allocation, the memory policy,
//! and the copy-security configuration. A hit still recomputes a schema
//! fingerprint of the referenced tables and any view the planner inlined, so
//! DDL, index changes, and a dropped or rolled-back view plan again.

use std::collections::VecDeque;
use std::hash::Hasher;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex};

use crate::ast::Statement;
use crate::catalog::{Catalog, TableMetadata};
use crate::executor::ExecutorError;
use crate::executor::bulk::CopySecurityConfig;
use crate::executor::memory::MemoryPolicy;
use crate::planner::{
    PlannedStatement, plan_parsed_statements_for_routing_with_read_options,
    plan_sql_for_routing_with_read_options,
};

const CACHE_CAP: usize = 64;

struct MemoryKey {
    limit: Option<u64>,
    spill_dir: Option<PathBuf>,
}

impl PartialEq for MemoryKey {
    fn eq(&self, other: &Self) -> bool {
        self.limit == other.limit && self.spill_dir == other.spill_dir
    }
}

impl Eq for MemoryKey {}

struct CacheKey {
    catalog: usize,
    sql: String,
    memory: Option<MemoryKey>,
    copy_security: Option<CopySecurityConfig>,
}

impl PartialEq for CacheKey {
    fn eq(&self, other: &Self) -> bool {
        self.catalog == other.catalog
            && self.sql == other.sql
            && self.memory == other.memory
            && self.copy_security == other.copy_security
    }
}

impl Eq for CacheKey {}

struct Entry {
    key: CacheKey,
    fingerprint: u64,
    table_names: Vec<String>,
    plans: Arc<Vec<PlannedStatement>>,
}

struct Cache {
    entries: VecDeque<Entry>,
    #[cfg(test)]
    hits: std::collections::HashMap<usize, u64>,
    #[cfg(test)]
    misses: std::collections::HashMap<usize, u64>,
}

impl Cache {
    fn new() -> Self {
        Self {
            entries: VecDeque::with_capacity(CACHE_CAP),
            #[cfg(test)]
            hits: std::collections::HashMap::new(),
            #[cfg(test)]
            misses: std::collections::HashMap::new(),
        }
    }
}

fn cache() -> &'static Mutex<Cache> {
    static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(|| Mutex::new(Cache::new()));
    &CACHE
}

fn lock_cache() -> std::sync::MutexGuard<'static, Cache> {
    cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(crate) fn plan_with_cache<C: Catalog + ?Sized>(
    catalog_id: usize,
    sql: &str,
    copy_security: Option<&CopySecurityConfig>,
    memory: Option<&MemoryPolicy>,
    catalog: &C,
) -> Result<Vec<PlannedStatement>, ExecutorError> {
    plan_with_cache_parsed(catalog_id, sql, None, copy_security, memory, catalog)
}

/// Plan `sql`, reusing `parsed` (the caller's parse of exactly that text) on a cache miss.
///
/// A hit never parses. A miss with `parsed` skips the parser; without it the SQL is parsed here.
pub(crate) fn plan_with_cache_parsed<C: Catalog + ?Sized>(
    catalog_id: usize,
    sql: &str,
    parsed: Option<&[Statement]>,
    copy_security: Option<&CopySecurityConfig>,
    memory: Option<&MemoryPolicy>,
    catalog: &C,
) -> Result<Vec<PlannedStatement>, ExecutorError> {
    if let Some(plans) = lookup(catalog_id, sql, memory, copy_security, catalog) {
        #[cfg(test)]
        {
            lock_cache()
                .hits
                .entry(catalog_id)
                .and_modify(|hits| *hits += 1)
                .or_insert(1);
        }
        return Ok(plans);
    }
    let (plans, view_names) = match parsed {
        Some(statements) => plan_parsed_statements_for_routing_with_read_options(
            catalog,
            statements,
            copy_security,
            memory,
        )?,
        None => plan_sql_for_routing_with_read_options(catalog, sql, copy_security, memory)?,
    };
    let table_names = invalidation_tables(&plans, &view_names);
    let fingerprint = schema_fingerprint(catalog, &table_names);
    let shared = Arc::new(plans);
    let key = CacheKey {
        catalog: catalog_id,
        sql: sql.to_string(),
        memory: memory.map(memory_key),
        copy_security: copy_security.cloned(),
    };
    remember(key, fingerprint, table_names, Arc::clone(&shared));
    #[cfg(test)]
    {
        lock_cache()
            .misses
            .entry(catalog_id)
            .and_modify(|misses| *misses += 1)
            .or_insert(1);
    }
    Ok((*shared).clone())
}

fn memory_key(policy: &MemoryPolicy) -> MemoryKey {
    MemoryKey {
        limit: policy.limit_bytes(),
        spill_dir: policy.spill_directory().map(PathBuf::from),
    }
}

fn lookup<C: Catalog + ?Sized>(
    catalog_id: usize,
    sql: &str,
    memory: Option<&MemoryPolicy>,
    copy_security: Option<&CopySecurityConfig>,
    catalog: &C,
) -> Option<Vec<PlannedStatement>> {
    let mut cache = lock_cache();
    let index = cache.entries.iter().rposition(|entry| {
        let key = &entry.key;
        key.catalog == catalog_id
            && key.sql == sql
            && key.copy_security.as_ref() == copy_security
            && match (&key.memory, memory) {
                (None, None) => true,
                (Some(saved), Some(current)) => {
                    saved.limit == current.limit_bytes()
                        && saved.spill_dir.as_deref() == current.spill_directory()
                }
                _ => false,
            }
    })?;
    let fingerprint = schema_fingerprint(catalog, &cache.entries[index].table_names);
    if fingerprint != cache.entries[index].fingerprint {
        cache.entries.remove(index);
        return None;
    }
    let plans = Arc::clone(&cache.entries[index].plans);
    if index + 1 < cache.entries.len() {
        let entry = cache.entries.remove(index).expect("index was present");
        cache.entries.push_back(entry);
    }
    drop(cache);
    Some((*plans).clone())
}

fn remember(
    key: CacheKey,
    fingerprint: u64,
    table_names: Vec<String>,
    plans: Arc<Vec<PlannedStatement>>,
) {
    let mut cache = lock_cache();
    if let Some(index) = cache.entries.iter().position(|entry| entry.key == key) {
        cache.entries.remove(index);
    }
    if cache.entries.len() == CACHE_CAP {
        cache.entries.pop_front();
    }
    cache.entries.push_back(Entry {
        key,
        fingerprint,
        table_names,
        plans,
    });
}

fn invalidation_tables(plans: &[PlannedStatement], views: &[String]) -> Vec<String> {
    let mut names = referenced_tables(plans);
    for name in views {
        if !names.iter().any(|existing| existing == name) {
            names.push(name.clone());
        }
    }
    names.sort();
    names
}

fn referenced_tables(plans: &[PlannedStatement]) -> Vec<String> {
    let mut names = Vec::new();
    for plan in plans {
        for reference in plan.table_references() {
            if !names.iter().any(|name| name == &reference.table_name) {
                names.push(reference.table_name.clone());
            }
        }
    }
    names.sort();
    names
}

fn schema_fingerprint<C: Catalog + ?Sized>(catalog: &C, tables: &[String]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    hasher.write_usize(tables.len());
    for name in tables {
        write_bytes(&mut hasher, name.as_bytes());
        let table_hash = catalog.get_table(name).map(hash_table);
        match table_hash {
            None => hasher.write_u8(0),
            Some(hash) => {
                hasher.write_u8(1);
                hasher.write_u64(hash);
            }
        }
        let mut indexes = catalog.get_indexes_for_table(name);
        indexes.sort_by(|left, right| {
            left.name
                .cmp(&right.name)
                .then(left.index_id.cmp(&right.index_id))
        });
        hasher.write_usize(indexes.len());
        for index in indexes {
            write_bytes(&mut hasher, index.name.as_bytes());
            hasher.write_u32(index.index_id);
            hasher.write_u8(u8::from(index.unique));
            hasher.write_usize(index.columns.len());
            for column in &index.columns {
                write_bytes(&mut hasher, column.as_bytes());
            }
            hasher.write_usize(index.column_indices.len());
            for position in &index.column_indices {
                hasher.write_usize(*position);
            }
            write_bytes(&mut hasher, format!("{:?}", index.method).as_bytes());
            hasher.write_usize(index.options.len());
            for (option_key, option_value) in &index.options {
                write_bytes(&mut hasher, option_key.as_bytes());
                write_bytes(&mut hasher, option_value.as_bytes());
            }
        }
    }
    hasher.finish()
}

fn hash_table(table: &TableMetadata) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    hasher.write_u32(table.table_id);
    write_bytes(&mut hasher, table.name.as_bytes());
    write_bytes(&mut hasher, format!("{:?}", table.table_type).as_bytes());
    write_bytes(
        &mut hasher,
        format!("{:?}", table.data_source_format).as_bytes(),
    );
    hasher.write_usize(table.columns.len());
    for column in &table.columns {
        write_bytes(&mut hasher, column.name.as_bytes());
        write_bytes(&mut hasher, format!("{}", column.data_type).as_bytes());
        hasher.write_u8(u8::from(column.not_null));
        hasher.write_u8(u8::from(column.primary_key));
        hasher.write_u8(u8::from(column.unique));
        write_bytes(
            &mut hasher,
            column
                .default
                .as_ref()
                .map(|expr| format!("{expr:?}"))
                .unwrap_or_default()
                .as_bytes(),
        );
        write_bytes(
            &mut hasher,
            column
                .generated_sequence
                .as_deref()
                .unwrap_or_default()
                .as_bytes(),
        );
        write_bytes(
            &mut hasher,
            column
                .generated_sequence_options
                .as_ref()
                .map(|options| format!("{options:?}"))
                .unwrap_or_default()
                .as_bytes(),
        );
    }
    match &table.primary_key {
        None => hasher.write_u8(0),
        Some(columns) => {
            hasher.write_u8(1);
            hasher.write_usize(columns.len());
            for column in columns {
                write_bytes(&mut hasher, column.as_bytes());
            }
        }
    }
    hasher.write_u8(match table.storage_options.storage_type {
        crate::catalog::StorageType::Row => 1,
        crate::catalog::StorageType::Columnar => 2,
    });
    hasher.write_u8(match table.storage_options.compression {
        crate::catalog::Compression::None => 1,
        crate::catalog::Compression::Lz4 => 2,
        crate::catalog::Compression::Zstd => 3,
    });
    hasher.write_u32(table.storage_options.row_group_size);
    hasher.write_u8(match table.storage_options.row_id_mode {
        crate::catalog::RowIdMode::None => 1,
        crate::catalog::RowIdMode::Direct => 2,
    });
    write_bytes(
        &mut hasher,
        table
            .storage_location
            .as_deref()
            .unwrap_or_default()
            .as_bytes(),
    );
    write_bytes(
        &mut hasher,
        table.comment.as_deref().unwrap_or_default().as_bytes(),
    );
    hasher.write_usize(table.constraints.len());
    for constraint in &table.constraints {
        write_bytes(&mut hasher, format!("{constraint:?}").as_bytes());
    }
    let mut properties: Vec<_> = table.properties.iter().collect();
    properties.sort_by(|left, right| left.0.cmp(right.0));
    hasher.write_usize(properties.len());
    for (key, value) in properties {
        write_bytes(&mut hasher, key.as_bytes());
        write_bytes(&mut hasher, value.as_bytes());
    }
    hasher.finish()
}

fn write_bytes(hasher: &mut impl Hasher, bytes: &[u8]) {
    hasher.write_usize(bytes.len());
    hasher.write(bytes);
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, RwLock};

    use super::{cache, plan_with_cache, plan_with_cache_parsed};
    use crate::catalog::{Catalog, ColumnMetadata, IndexMetadata, MemoryCatalog, TableMetadata};
    use crate::executor::memory::{MemoryPolicy, SpillPolicy};
    use crate::planner::types::ResolvedType;

    fn sample_catalog() -> MemoryCatalog {
        let mut catalog = MemoryCatalog::new();
        let table_id = catalog.next_table_id();
        catalog
            .create_table(
                TableMetadata::new(
                    "cache_users",
                    vec![
                        ColumnMetadata::new("id", ResolvedType::Integer).with_primary_key(true),
                        ColumnMetadata::new("v", ResolvedType::Double),
                    ],
                )
                .with_table_id(table_id)
                .with_primary_key(vec!["id".to_string()]),
            )
            .expect("table");
        catalog
    }

    /// Share a catalog whose address stays reserved for the whole test process.
    ///
    /// The cache and its hit/miss counters are keyed by the catalog's address. A catalog freed by
    /// one test could otherwise be reallocated at the same address by a test running in parallel,
    /// which would inherit the earlier test's counts and cached plans.
    fn pinned(catalog: MemoryCatalog) -> Arc<RwLock<MemoryCatalog>> {
        static KEPT: std::sync::Mutex<Vec<Arc<RwLock<MemoryCatalog>>>> =
            std::sync::Mutex::new(Vec::new());
        let shared = Arc::new(RwLock::new(catalog));
        KEPT.lock()
            .expect("kept catalogs")
            .push(Arc::clone(&shared));
        shared
    }

    fn counts(catalog_id: usize) -> (u64, u64) {
        let cache = cache().lock().expect("cache lock");
        (
            cache.hits.get(&catalog_id).copied().unwrap_or(0),
            cache.misses.get(&catalog_id).copied().unwrap_or(0),
        )
    }

    #[test]
    fn a_parse_supplied_by_the_caller_replaces_the_cache_miss_parse() {
        let sql = "SELECT id, v FROM cache_users WHERE id >= 0 ORDER BY id LIMIT 16";
        let statements =
            crate::Parser::parse_sql(&crate::AlopexDialect, sql).expect("parse the real text");

        let parsed_catalog = pinned(sample_catalog());
        let parsed_id = Arc::as_ptr(&parsed_catalog) as usize;
        let guard = parsed_catalog.read().expect("catalog");
        // The text is not SQL. A miss that parsed it would fail, so success proves the
        // supplied statements were planned and the parser was not invoked.
        let supplied = plan_with_cache_parsed(
            parsed_id,
            "not sql at all ;;;",
            Some(&statements),
            None,
            None,
            &*guard,
        )
        .expect("plan from supplied statements");
        drop(guard);

        let parsing_catalog = pinned(sample_catalog());
        let parsing_id = Arc::as_ptr(&parsing_catalog) as usize;
        let guard = parsing_catalog.read().expect("catalog");
        let reference =
            plan_with_cache(parsing_id, sql, None, None, &*guard).expect("plan from text");
        drop(guard);

        assert_eq!(format!("{supplied:?}"), format!("{reference:?}"));
        assert_eq!(counts(parsed_id), (0, 1), "one miss, no hit");
    }

    #[test]
    fn a_cache_hit_ignores_the_supplied_parse_and_never_parses() {
        let catalog = pinned(sample_catalog());
        let catalog_id = Arc::as_ptr(&catalog) as usize;
        let sql = "SELECT id, v FROM cache_users WHERE id >= 1 ORDER BY id LIMIT 8";
        let statements = crate::Parser::parse_sql(&crate::AlopexDialect, sql).expect("parse");
        let guard = catalog.read().expect("catalog");
        let first = plan_with_cache_parsed(catalog_id, sql, Some(&statements), None, None, &*guard)
            .expect("miss");
        // Supply no statements and an empty slice: a hit must not touch either.
        let second =
            plan_with_cache_parsed(catalog_id, sql, Some(&[]), None, None, &*guard).expect("hit");
        assert_eq!(format!("{first:?}"), format!("{second:?}"));
        assert_eq!(counts(catalog_id), (1, 1));
    }

    #[test]
    fn a_parse_error_in_text_is_still_reported_when_no_parse_is_supplied() {
        let catalog = pinned(sample_catalog());
        let catalog_id = Arc::as_ptr(&catalog) as usize;
        let guard = catalog.read().expect("catalog");
        let error = plan_with_cache_parsed(catalog_id, "SELEC nope", None, None, None, &*guard)
            .expect_err("invalid SQL is rejected");
        assert!(
            error.to_string().contains("async_plan_for_routing"),
            "{error}"
        );
    }

    #[test]
    fn repeated_sql_reuses_one_plan_until_the_schema_changes() {
        let catalog = pinned(sample_catalog());
        let catalog_id = Arc::as_ptr(&catalog) as usize;
        let sql = "SELECT id, v FROM cache_users WHERE id >= 0 ORDER BY id LIMIT 16";
        let before = counts(catalog_id);
        let guard = catalog.read().expect("catalog");
        let first = plan_with_cache(catalog_id, sql, None, None, &*guard).expect("first plan");
        let second = plan_with_cache(catalog_id, sql, None, None, &*guard).expect("second plan");
        assert_eq!(first.len(), 1);
        assert_eq!(second.len(), 1);
        assert_eq!(
            second[0].table_references().len(),
            first[0].table_references().len()
        );
        let (hits, misses) = counts(catalog_id);
        assert_eq!(misses, before.1 + 1);
        assert_eq!(hits, before.0 + 1);
        drop(guard);

        let index_id = catalog.write().expect("catalog").next_index_id();
        catalog
            .write()
            .expect("catalog")
            .create_index(IndexMetadata::new(
                index_id,
                "cache_users_v",
                "cache_users",
                vec!["v".to_string()],
            ))
            .expect("index");
        let guard = catalog.read().expect("catalog");
        plan_with_cache(catalog_id, sql, None, None, &*guard).expect("plan after index");
        let (hits, misses) = counts(catalog_id);
        assert_eq!(misses, before.1 + 2);
        assert_eq!(hits, before.0 + 1);

        let other_limit = MemoryPolicy::new(Some(64), SpillPolicy::FailFast);
        plan_with_cache(catalog_id, sql, None, Some(&other_limit), &*guard)
            .expect("plan with another memory limit");
        let (hits, misses) = counts(catalog_id);
        assert_eq!(misses, before.1 + 3);
        assert_eq!(hits, before.0 + 1);
        drop(guard);

        let empty = pinned(MemoryCatalog::new());
        let empty_id = Arc::as_ptr(&empty) as usize;
        let empty_guard = empty.read().expect("empty catalog");
        let error = plan_with_cache(empty_id, sql, None, None, &*empty_guard)
            .expect_err("a different catalog must not reuse the plan");
        assert!(error.to_string().contains("cache_users"), "{error}");
    }

    #[test]
    fn dropped_view_is_not_served_from_the_cache() {
        let catalog = pinned(sample_catalog());
        let catalog_id = Arc::as_ptr(&catalog) as usize;
        let statement = crate::Parser::parse_sql(
            &crate::AlopexDialect,
            "CREATE VIEW cache_names AS SELECT id, v FROM cache_users",
        )
        .expect("parse")
        .pop()
        .expect("statement");
        let table = {
            let guard = catalog.read().expect("catalog");
            let plan = crate::Planner::new(&*guard)
                .plan(&statement)
                .expect("plan view");
            let crate::LogicalPlan::CreateView { table, .. } = plan else {
                panic!("CREATE VIEW did not produce a view plan");
            };
            table
        };
        catalog
            .write()
            .expect("catalog")
            .create_table(table)
            .expect("insert view");

        let sql = "SELECT id, v FROM cache_names";
        let before = counts(catalog_id);
        let guard = catalog.read().expect("catalog");
        let first = plan_with_cache(catalog_id, sql, None, None, &*guard).expect("first plan");
        let second = plan_with_cache(catalog_id, sql, None, None, &*guard).expect("cached plan");
        assert_eq!(first.len(), 1);
        assert_eq!(second.len(), 1);
        let names: Vec<_> = first[0]
            .table_references()
            .iter()
            .map(|reference| reference.table_name.as_str())
            .collect();
        assert!(names.contains(&"cache_users"), "{names:?}");
        assert!(!names.contains(&"cache_names"), "{names:?}");
        let (hits, misses) = counts(catalog_id);
        assert_eq!(misses, before.1 + 1);
        assert_eq!(hits, before.0 + 1);
        drop(guard);

        catalog
            .write()
            .expect("catalog")
            .drop_table("cache_names")
            .expect("drop view");
        let guard = catalog.read().expect("catalog");
        let error = plan_with_cache(catalog_id, sql, None, None, &*guard)
            .expect_err("dropped view must not be served from the cache");
        assert!(error.to_string().contains("cache_names"), "{error}");
    }
}
