//! Table and column metadata definitions for the Alopex SQL catalog.
//!
//! This module defines [`TableMetadata`] and [`ColumnMetadata`] which store
//! schema information for tables and their columns.

use crate::ast::ddl::SequenceOptions;
use crate::ast::ddl::TableConstraint;
use crate::ast::expr::Expr;
use crate::catalog::persistent::{DataSourceFormat, TableType};
use crate::planner::types::ResolvedType;

pub const VIEW_DEFINITION_PROPERTY: &str = "alopex.view.definition";
pub const VIEW_DEPENDENCIES_PROPERTY: &str = "alopex.view.dependencies";
pub const RELATIONAL_CONSTRAINTS_PROPERTY: &str = "alopex.relational.constraints";
use std::collections::HashMap;

/// Storage layout for a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageType {
    /// Row-oriented storage (existing engine).
    Row,
    /// Columnar storage (v0.1.3+).
    Columnar,
}

/// RowID materialization mode for columnar tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowIdMode {
    /// RowID is not materialized or tracked.
    None,
    /// RowID is stored directly as a column.
    Direct,
}

/// Compression codec used for stored data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    None,
    Lz4,
    Zstd,
}

/// Configurable storage options for a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageOptions {
    pub storage_type: StorageType,
    pub compression: Compression,
    pub row_group_size: u32,
    pub row_id_mode: RowIdMode,
}

impl Default for StorageOptions {
    fn default() -> Self {
        Self {
            storage_type: StorageType::Row,
            compression: Compression::Lz4,
            row_group_size: 100_000,
            row_id_mode: RowIdMode::Direct,
        }
    }
}

/// Metadata for a table in the catalog.
///
/// Contains the table ID, name, column definitions, and optional primary key constraint.
///
/// # Examples
///
/// ```
/// use alopex_sql::catalog::{TableMetadata, ColumnMetadata};
/// use alopex_sql::planner::types::ResolvedType;
///
/// let columns = vec![
///     ColumnMetadata::new("id", ResolvedType::Integer)
///         .with_primary_key(true)
///         .with_not_null(true),
///     ColumnMetadata::new("name", ResolvedType::Text)
///         .with_not_null(true),
/// ];
///
/// let table = TableMetadata::new("users", columns)
///     .with_primary_key(vec!["id".to_string()]);
///
/// assert_eq!(table.name, "users");
/// assert!(table.get_column("id").is_some());
/// assert_eq!(table.column_names(), vec!["id", "name"]);
/// ```
#[derive(Debug, Clone)]
pub struct TableMetadata {
    /// Unique table ID assigned by the catalog.
    pub table_id: u32,
    /// Table name.
    pub name: String,
    /// Catalog name.
    pub catalog_name: String,
    /// Namespace name.
    pub namespace_name: String,
    /// Table type.
    pub table_type: TableType,
    /// Data source format.
    pub data_source_format: DataSourceFormat,
    /// Column definitions (order is preserved).
    pub columns: Vec<ColumnMetadata>,
    /// Primary key columns (supports composite keys).
    pub primary_key: Option<Vec<String>>,
    /// CHECK, UNIQUE, and FOREIGN KEY definitions in declaration order.
    pub constraints: Vec<TableConstraint>,
    /// Storage configuration (row/columnar, compression, row group sizing).
    pub storage_options: StorageOptions,
    /// Storage location path.
    pub storage_location: Option<String>,
    /// Comment.
    pub comment: Option<String>,
    /// Custom properties.
    pub properties: HashMap<String, String>,
}

impl TableMetadata {
    /// Create a new table metadata with the given name and columns.
    ///
    /// The table_id defaults to 0; use `with_table_id()` to set it,
    /// or it will be assigned by the Catalog when the table is created.
    pub fn new(name: impl Into<String>, columns: Vec<ColumnMetadata>) -> Self {
        Self {
            table_id: 0,
            name: name.into(),
            catalog_name: "default".to_string(),
            namespace_name: "default".to_string(),
            table_type: TableType::Managed,
            data_source_format: DataSourceFormat::default(),
            columns,
            primary_key: None,
            constraints: Vec::new(),
            storage_options: StorageOptions::default(),
            storage_location: None,
            comment: None,
            properties: HashMap::new(),
        }
    }

    /// Set the table ID.
    pub fn with_table_id(mut self, table_id: u32) -> Self {
        self.table_id = table_id;
        self
    }

    /// Set the primary key columns.
    pub fn with_primary_key(mut self, columns: Vec<String>) -> Self {
        self.primary_key = Some(columns);
        self
    }

    /// Get a column by name.
    ///
    /// Returns `None` if the column doesn't exist.
    ///
    /// # Examples
    ///
    /// ```
    /// use alopex_sql::catalog::{TableMetadata, ColumnMetadata};
    /// use alopex_sql::planner::types::ResolvedType;
    ///
    /// let table = TableMetadata::new("users", vec![
    ///     ColumnMetadata::new("id", ResolvedType::Integer),
    ///     ColumnMetadata::new("name", ResolvedType::Text),
    /// ]);
    ///
    /// assert!(table.get_column("id").is_some());
    /// assert!(table.get_column("unknown").is_none());
    /// ```
    pub fn get_column(&self, name: &str) -> Option<&ColumnMetadata> {
        self.columns.iter().find(|c| c.name == name)
    }

    /// Get the index of a column by name.
    ///
    /// Returns `None` if the column doesn't exist.
    pub fn get_column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// Get a list of all column names in definition order.
    ///
    /// # Examples
    ///
    /// ```
    /// use alopex_sql::catalog::{TableMetadata, ColumnMetadata};
    /// use alopex_sql::planner::types::ResolvedType;
    ///
    /// let table = TableMetadata::new("users", vec![
    ///     ColumnMetadata::new("id", ResolvedType::Integer),
    ///     ColumnMetadata::new("name", ResolvedType::Text),
    ///     ColumnMetadata::new("age", ResolvedType::Integer),
    /// ]);
    ///
    /// assert_eq!(table.column_names(), vec!["id", "name", "age"]);
    /// ```
    pub fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(|c| c.name.as_str()).collect()
    }

    /// Get the number of columns in the table.
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }
}

/// Metadata for a column in a table.
///
/// Contains the column name, data type, and constraint information.
///
/// # Examples
///
/// ```
/// use alopex_sql::catalog::ColumnMetadata;
/// use alopex_sql::planner::types::ResolvedType;
///
/// let column = ColumnMetadata::new("id", ResolvedType::Integer)
///     .with_not_null(true)
///     .with_primary_key(true);
///
/// assert_eq!(column.name, "id");
/// assert_eq!(column.data_type, ResolvedType::Integer);
/// assert!(column.not_null);
/// assert!(column.primary_key);
/// ```
#[derive(Debug, Clone)]
pub struct ColumnMetadata {
    /// Column name.
    pub name: String,
    /// Column data type (normalized).
    pub data_type: ResolvedType,
    /// NOT NULL constraint.
    pub not_null: bool,
    /// PRIMARY KEY constraint.
    pub primary_key: bool,
    /// UNIQUE constraint.
    pub unique: bool,
    /// DEFAULT value expression.
    pub default: Option<Expr>,
    /// Internal sequence used by SERIAL/IDENTITY columns.
    pub generated_sequence: Option<String>,
    /// Sequence options declared by an IDENTITY column.
    pub generated_sequence_options: Option<SequenceOptions>,
}

impl ColumnMetadata {
    /// Create a new column metadata with the given name and data type.
    ///
    /// All constraints default to `false`, and `default` is `None`.
    pub fn new(name: impl Into<String>, data_type: ResolvedType) -> Self {
        Self {
            name: name.into(),
            data_type,
            not_null: false,
            primary_key: false,
            unique: false,
            default: None,
            generated_sequence: None,
            generated_sequence_options: None,
        }
    }

    /// Set the NOT NULL constraint.
    pub fn with_not_null(mut self, not_null: bool) -> Self {
        self.not_null = not_null;
        self
    }

    /// Set the PRIMARY KEY constraint.
    pub fn with_primary_key(mut self, primary_key: bool) -> Self {
        self.primary_key = primary_key;
        self
    }

    /// Set the UNIQUE constraint.
    pub fn with_unique(mut self, unique: bool) -> Self {
        self.unique = unique;
        self
    }

    /// Set the DEFAULT value.
    pub fn with_default(mut self, default: Expr) -> Self {
        self.default = Some(default);
        self
    }

    /// Set the internal sequence used for automatic integer generation.
    pub fn with_generated_sequence(mut self, sequence: impl Into<String>) -> Self {
        self.generated_sequence = Some(sequence.into());
        self
    }

    /// Set sequence options for an automatically generated column.
    pub fn with_generated_sequence_options(mut self, options: SequenceOptions) -> Self {
        self.generated_sequence_options = Some(options);
        self
    }
}

/// Table property naming how row keys are derived.
///
/// Absent means the legacy layout: a per-table sequence allocates each
/// RowID and the primary key lives only in its implicit unique index.
pub const ROW_KEY_LAYOUT_PROPERTY: &str = "alopex.row_key_layout";

/// Row keys are the single INTEGER/BIGINT primary key, order-preserving
/// (TiDB `PKIsHandle`, SQLite `INTEGER PRIMARY KEY`).
pub const ROW_KEY_LAYOUT_INT_PK: &str = "int_pk";

/// An existing table being moved, a batch at a time, from sequence RowIDs to
/// primary-key row keys. New and changed rows already go to their primary-key
/// key; reads keep using the primary-key index until every row has moved.
pub const ROW_KEY_LAYOUT_INT_PK_MIGRATING: &str = "int_pk_migrating";

/// Highest sequence RowID handed out before the migration started. Only rows
/// at or below it can still sit under a legacy key.
pub const ROW_KEY_LEGACY_MAX_PROPERTY: &str = "alopex.row_key_legacy_max";

/// Next legacy RowID the migration examines.
pub const ROW_KEY_MIGRATION_CURSOR_PROPERTY: &str = "alopex.row_key_migration_cursor";

const HANDLE_SIGN_BIT: u64 = 1 << 63;

impl TableMetadata {
    /// Column index of the primary key used as the row handle, when every
    /// row of the table is stored under its primary key.
    pub fn int_pk_handle_column(&self) -> Option<usize> {
        if self.row_key_layout() != Some(ROW_KEY_LAYOUT_INT_PK) {
            return None;
        }
        self.single_int_pk_column()
    }

    /// Column index of the primary key that places new and changed rows:
    /// the handle column on primary-keyed tables and on tables still moving
    /// their older rows there.
    pub fn int_pk_placement_column(&self) -> Option<usize> {
        match self.row_key_layout() {
            Some(ROW_KEY_LAYOUT_INT_PK | ROW_KEY_LAYOUT_INT_PK_MIGRATING) => {
                self.single_int_pk_column()
            }
            _ => None,
        }
    }

    /// Whether older rows of this table are still being moved to their
    /// primary-key row keys.
    pub fn row_key_migration_pending(&self) -> bool {
        self.row_key_layout() == Some(ROW_KEY_LAYOUT_INT_PK_MIGRATING)
            && self.single_int_pk_column().is_some()
    }

    /// Highest RowID that may still hold a row under its legacy key.
    pub fn row_key_legacy_max(&self) -> u64 {
        self.u64_property(ROW_KEY_LEGACY_MAX_PROPERTY)
    }

    /// Next legacy RowID the migration examines.
    pub fn row_key_migration_cursor(&self) -> u64 {
        self.u64_property(ROW_KEY_MIGRATION_CURSOR_PROPERTY)
    }

    /// Whether this legacy table can move its rows to primary-key row keys.
    pub fn needs_row_key_migration(&self) -> bool {
        self.row_key_layout().is_none()
            && self.table_type == TableType::Managed
            && self.supports_int_pk_handle()
    }

    /// Row handle where `row` belongs on tables that place rows by primary
    /// key (including tables still migrating).
    pub fn row_placement_handle(&self, row: &[crate::storage::SqlValue]) -> Option<u64> {
        self.int_pk_placement_column()
            .and_then(|index| row.get(index))
            .and_then(int_pk_handle)
    }

    fn row_key_layout(&self) -> Option<&str> {
        self.properties
            .get(ROW_KEY_LAYOUT_PROPERTY)
            .map(String::as_str)
    }

    fn u64_property(&self, name: &str) -> u64 {
        self.properties
            .get(name)
            .and_then(|value| value.parse().ok())
            .unwrap_or(0)
    }

    fn single_int_pk_column(&self) -> Option<usize> {
        let [name] = self.primary_key.as_deref()? else {
            return None;
        };
        let index = self.get_column_index(name)?;
        matches!(
            self.columns[index].data_type,
            ResolvedType::Integer | ResolvedType::BigInt
        )
        .then_some(index)
    }

    /// Whether a new table with this definition can key rows by its primary key.
    pub fn supports_int_pk_handle(&self) -> bool {
        if self.storage_options.storage_type != super::StorageType::Row {
            return false;
        }
        let Some([name]) = self.primary_key.as_deref() else {
            return false;
        };
        self.get_column(name).is_some_and(|column| {
            matches!(
                column.data_type,
                ResolvedType::Integer | ResolvedType::BigInt
            )
        })
    }
}

/// Order-preserving u64 handle for an integer key (sign bit flipped, as
/// TiDB's `EncodeIntToCmpUint`).
pub fn int_pk_handle(value: &crate::storage::SqlValue) -> Option<u64> {
    let value = match value {
        crate::storage::SqlValue::Integer(value) => i64::from(*value),
        crate::storage::SqlValue::BigInt(value) => *value,
        _ => return None,
    };
    Some((value as u64) ^ HANDLE_SIGN_BIT)
}

/// Converts between the 8-byte big-endian row id that the direct HNSW API
/// and `FTS_SEARCH` show for a row of a primary-keyed table (the key's value)
/// and the row's storage key (its handle). The two differ only in the sign
/// bit, so the same function goes both ways. Other lengths are not row ids.
pub fn flip_row_key_sign(key: &[u8]) -> Option<Vec<u8>> {
    let bytes = <[u8; 8]>::try_from(key).ok()?;
    Some(
        (u64::from_be_bytes(bytes) ^ HANDLE_SIGN_BIT)
            .to_be_bytes()
            .to_vec(),
    )
}

/// Whether the SQL HNSW index `index_name` refers to rows stored under their
/// integer primary key, so that its keys pass through [`flip_row_key_sign`]
/// at the direct HNSW API. Indexes not created by SQL are never flipped.
pub fn hnsw_index_rows_keyed_by_pk<C: super::Catalog + ?Sized>(
    catalog: &C,
    index_name: &str,
) -> bool {
    catalog
        .get_index(index_name)
        .and_then(|index| catalog.get_table(&index.table))
        .is_some_and(|table| table.int_pk_placement_column().is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_table_metadata_new() {
        let table = TableMetadata::new("users", vec![]);
        assert_eq!(table.table_id, 0);
        assert_eq!(table.name, "users");
        assert!(table.columns.is_empty());
        assert!(table.primary_key.is_none());
    }

    #[test]
    fn test_table_metadata_with_table_id() {
        let table = TableMetadata::new("users", vec![]).with_table_id(42);
        assert_eq!(table.table_id, 42);
        assert_eq!(table.name, "users");
    }

    #[test]
    fn test_table_metadata_with_columns() {
        let columns = vec![
            ColumnMetadata::new("id", ResolvedType::Integer),
            ColumnMetadata::new("name", ResolvedType::Text),
        ];
        let table = TableMetadata::new("users", columns);

        assert_eq!(table.columns.len(), 2);
        assert_eq!(table.columns[0].name, "id");
        assert_eq!(table.columns[1].name, "name");
    }

    #[test]
    fn test_table_metadata_with_primary_key() {
        let table = TableMetadata::new("users", vec![])
            .with_primary_key(vec!["id".to_string(), "tenant_id".to_string()]);

        assert_eq!(
            table.primary_key,
            Some(vec!["id".to_string(), "tenant_id".to_string()])
        );
    }

    #[test]
    fn test_get_column() {
        let columns = vec![
            ColumnMetadata::new("id", ResolvedType::Integer),
            ColumnMetadata::new("name", ResolvedType::Text),
        ];
        let table = TableMetadata::new("users", columns);

        let id_col = table.get_column("id");
        assert!(id_col.is_some());
        assert_eq!(id_col.unwrap().name, "id");
        assert_eq!(id_col.unwrap().data_type, ResolvedType::Integer);

        let name_col = table.get_column("name");
        assert!(name_col.is_some());
        assert_eq!(name_col.unwrap().data_type, ResolvedType::Text);

        assert!(table.get_column("unknown").is_none());
    }

    #[test]
    fn test_get_column_index() {
        let columns = vec![
            ColumnMetadata::new("id", ResolvedType::Integer),
            ColumnMetadata::new("name", ResolvedType::Text),
            ColumnMetadata::new("age", ResolvedType::Integer),
        ];
        let table = TableMetadata::new("users", columns);

        assert_eq!(table.get_column_index("id"), Some(0));
        assert_eq!(table.get_column_index("name"), Some(1));
        assert_eq!(table.get_column_index("age"), Some(2));
        assert_eq!(table.get_column_index("unknown"), None);
    }

    #[test]
    fn test_column_names() {
        let columns = vec![
            ColumnMetadata::new("id", ResolvedType::Integer),
            ColumnMetadata::new("name", ResolvedType::Text),
            ColumnMetadata::new("age", ResolvedType::Integer),
        ];
        let table = TableMetadata::new("users", columns);

        assert_eq!(table.column_names(), vec!["id", "name", "age"]);
    }

    #[test]
    fn test_column_count() {
        let table = TableMetadata::new(
            "users",
            vec![
                ColumnMetadata::new("id", ResolvedType::Integer),
                ColumnMetadata::new("name", ResolvedType::Text),
            ],
        );
        assert_eq!(table.column_count(), 2);
    }

    #[test]
    fn test_column_metadata_new() {
        let column = ColumnMetadata::new("id", ResolvedType::Integer);

        assert_eq!(column.name, "id");
        assert_eq!(column.data_type, ResolvedType::Integer);
        assert!(!column.not_null);
        assert!(!column.primary_key);
        assert!(!column.unique);
        assert!(column.default.is_none());
    }

    #[test]
    fn test_column_metadata_constraints() {
        let column = ColumnMetadata::new("id", ResolvedType::Integer)
            .with_not_null(true)
            .with_primary_key(true)
            .with_unique(true);

        assert!(column.not_null);
        assert!(column.primary_key);
        assert!(column.unique);
    }

    #[test]
    fn test_storage_options_default() {
        let options = StorageOptions::default();
        assert_eq!(options.storage_type, StorageType::Row);
        assert_eq!(options.compression, Compression::Lz4);
        assert_eq!(options.row_group_size, 100_000);
        assert_eq!(options.row_id_mode, RowIdMode::Direct);
    }

    #[test]
    fn test_table_metadata_sets_default_storage_options() {
        let table = TableMetadata::new("users", vec![]);
        assert_eq!(table.storage_options, StorageOptions::default());
    }
}
