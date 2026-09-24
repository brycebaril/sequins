use anyhow::{Context, Result};
use futures::StreamExt;
use seql_ast::schema::{ColumnDef, ResponseShape};
use sequins_client::RemoteClient;
use sequins_datafusion_backend::DataFusionBackend;
use sequins_flight::{decode_metadata, ipc_to_batch, QueryStats, SeqlMetadata};
use sequins_storage::config::ColdTierConfig;
use sequins_storage::{Storage, StorageConfig};
use sequins_traits::QueryApi;
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

const PRIMARY_TABLE_KEY: &str = "__primary__";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryTarget {
    Remote { endpoint: String },
    Local { uri: String, display: String },
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct SnapshotQueryResult {
    pub primary: SnapshotTable,
    pub tables: BTreeMap<String, SnapshotTable>,
    pub warnings: Vec<String>,
    pub stats: Option<QueryStats>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct SnapshotTable {
    pub shape: Option<ResponseShape>,
    pub columns: Vec<ColumnDef>,
    pub watermark_ns: Option<u64>,
    pub rows: Vec<Map<String, Value>>,
}

#[derive(Default)]
struct TableAccumulator {
    shape: Option<ResponseShape>,
    columns: Vec<ColumnDef>,
    watermark_ns: Option<u64>,
    rows: Vec<Map<String, Value>>,
}

impl TableAccumulator {
    fn apply_schema(&mut self, shape: ResponseShape, columns: Vec<ColumnDef>, watermark_ns: u64) {
        self.shape = Some(shape);
        self.columns = columns;
        self.watermark_ns = Some(watermark_ns);
    }

    fn append_batch(&mut self, batch: &arrow::record_batch::RecordBatch) {
        let column_names = if self.columns.is_empty() {
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>()
        } else {
            self.columns.iter().map(|col| col.name.clone()).collect()
        };

        for row in seql_substrait::reducer::batch_to_rows(batch) {
            let mut object = Map::with_capacity(column_names.len());
            for (index, name) in column_names.iter().enumerate() {
                object.insert(name.clone(), row.get(index).cloned().unwrap_or(Value::Null));
            }
            self.rows.push(object);
        }
    }

    fn finish(self) -> SnapshotTable {
        SnapshotTable {
            shape: self.shape,
            columns: self.columns,
            watermark_ns: self.watermark_ns,
            rows: self.rows,
        }
    }
}

pub fn resolve_query_target(target: &str) -> Result<QueryTarget> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        anyhow::bail!("Target must not be empty");
    }

    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        return Ok(QueryTarget::Remote {
            endpoint: trimmed.trim_end_matches('/').to_string(),
        });
    }

    Ok(QueryTarget::Local {
        uri: normalize_local_uri(trimmed)?,
        display: trimmed.to_string(),
    })
}

#[derive(Clone, Copy)]
enum QueryText<'a> {
    Seql(&'a str),
    /// Read-only SQL, for DataFusion tables SeQL does not address.
    Sql(&'a str),
}

impl QueryText<'_> {
    async fn run(
        self,
        api: &dyn QueryApi,
    ) -> std::result::Result<sequins_traits::SeqlStream, sequins_traits::QueryError> {
        match self {
            QueryText::Seql(query) => api.query(query).await,
            QueryText::Sql(sql) => api.sql(sql).await,
        }
    }
}

pub async fn execute_snapshot_query(query_str: &str, target: &str) -> Result<SnapshotQueryResult> {
    execute_snapshot(QueryText::Seql(query_str), target).await
}

/// Like [`execute_snapshot_query`], but for a read-only SQL statement.
pub async fn execute_snapshot_sql(sql: &str, target: &str) -> Result<SnapshotQueryResult> {
    execute_snapshot(QueryText::Sql(sql), target).await
}

async fn execute_snapshot(query: QueryText<'_>, target: &str) -> Result<SnapshotQueryResult> {
    match resolve_query_target(target)? {
        QueryTarget::Remote { endpoint } => {
            let client = RemoteClient::new(&endpoint)
                .map_err(|e| anyhow::anyhow!("Failed to connect to {}: {}", endpoint, e))?;
            let mut stream = query
                .run(&client)
                .await
                .with_context(|| format!("Failed to execute remote query against {}", endpoint))?;
            collect_snapshot_result(&mut stream).await
        }
        QueryTarget::Local { uri, display } => {
            let config = StorageConfig {
                cold_tier: ColdTierConfig {
                    uri,
                    ..Default::default()
                },
                ..Default::default()
            };
            let storage = Arc::new(
                Storage::new(config)
                    .await
                    .with_context(|| format!("Failed to open local store at {}", display))?,
            );
            let backend = DataFusionBackend::new(storage);
            let mut stream = query
                .run(&backend)
                .await
                .with_context(|| format!("Failed to execute local query against {}", display))?;
            collect_snapshot_result(&mut stream).await
        }
    }
}

async fn collect_snapshot_result(
    stream: &mut sequins_traits::SeqlStream,
) -> Result<SnapshotQueryResult> {
    let mut tables: BTreeMap<String, TableAccumulator> = BTreeMap::new();
    let mut warnings = Vec::new();
    let mut stats = None;

    while let Some(result) = stream.next().await {
        let fd = result.context("Query stream error")?;
        let Some(metadata) = decode_metadata(&fd.app_metadata) else {
            continue;
        };

        match metadata {
            SeqlMetadata::Schema {
                table,
                shape,
                columns,
                watermark_ns,
            } => {
                let key = table_key(table.as_deref());
                tables
                    .entry(key)
                    .or_default()
                    .apply_schema(shape, columns, watermark_ns);
            }
            SeqlMetadata::Data { table }
            | SeqlMetadata::Append { table, .. }
            | SeqlMetadata::Update { table, .. }
            | SeqlMetadata::Replace { table, .. } => {
                let key = table_key(table.as_deref());
                let batch =
                    ipc_to_batch(&fd.data_body).context("Failed to decode Arrow IPC batch")?;
                tables.entry(key).or_default().append_batch(&batch);
            }
            SeqlMetadata::Warning { message, .. } => warnings.push(message),
            SeqlMetadata::Complete { stats: complete } => stats = Some(complete),
            SeqlMetadata::Expire { .. } | SeqlMetadata::Heartbeat { .. } => {}
        }
    }

    let primary = tables
        .remove(PRIMARY_TABLE_KEY)
        .unwrap_or_default()
        .finish();
    let tables = tables
        .into_iter()
        .map(|(name, table)| (name, table.finish()))
        .collect();

    Ok(SnapshotQueryResult {
        primary,
        tables,
        warnings,
        stats,
    })
}

fn table_key(table: Option<&str>) -> String {
    table.unwrap_or(PRIMARY_TABLE_KEY).to_string()
}

/// Normalize a local target (bare path, Windows path, or `file://` URI) into a
/// `file://` URI the storage stack accepts on every platform.
pub(crate) fn normalize_local_uri(target: &str) -> Result<String> {
    if target.starts_with("file://") {
        return Ok(target.to_string());
    }
    if target.starts_with('/') || looks_like_windows_absolute_path(target) {
        return path_to_file_uri(Path::new(target));
    }

    let absolute = std::env::current_dir()
        .context("Failed to determine current working directory")?
        .join(target);
    path_to_file_uri(&absolute)
}

fn looks_like_windows_absolute_path(path: &str) -> bool {
    let bytes = path.as_bytes();
    bytes.len() >= 3
        && bytes[1] == b':'
        && (bytes[2] == b'\\' || bytes[2] == b'/')
        && bytes[0].is_ascii_alphabetic()
}

fn path_to_file_uri(path: &Path) -> Result<String> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .context("Failed to determine current working directory")?
            .join(path)
    };

    // Backslashes are normalized to forward slashes and the Windows drive
    // letter stays directly after the scheme (file://C:/x) — the form the
    // storage stack can round-trip (store_base_path must yield a valid C:/x).
    let normalized = absolute.to_string_lossy().replace('\\', "/");

    Ok(format!("file://{normalized}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    #[test]
    fn resolves_remote_target() {
        let target = resolve_query_target("http://localhost:4319").unwrap();
        assert_eq!(
            target,
            QueryTarget::Remote {
                endpoint: "http://localhost:4319".to_string()
            }
        );
    }

    #[test]
    fn normalizes_windows_path_to_file_uri() {
        let uri = normalize_local_uri(r"C:\temp\sequins").unwrap();
        assert_eq!(uri, "file://C:/temp/sequins");
    }

    #[test]
    fn normalizes_unix_path_to_file_uri() {
        let uri = normalize_local_uri("/tmp/sequins").unwrap();
        if cfg!(windows) {
            // On Windows, a leading-slash path is drive-relative, so it resolves
            // against the current drive.
            let expected = format!("file://{}/tmp/sequins", current_drive());
            assert_eq!(uri, expected);
        } else {
            assert_eq!(uri, "file:///tmp/sequins");
        }
    }

    fn current_drive() -> String {
        std::env::current_dir()
            .unwrap()
            .to_string_lossy()
            .chars()
            .take(2)
            .collect()
    }

    #[test]
    fn appends_named_rows_using_schema_columns() {
        let mut table = TableAccumulator::default();
        table.apply_schema(
            ResponseShape::Table,
            vec![
                ColumnDef {
                    name: "service_name".to_string(),
                    data_type: seql_ast::schema::DataType::String,
                    role: seql_ast::schema::ColumnRole::Field,
                },
                ColumnDef {
                    name: "count".to_string(),
                    data_type: seql_ast::schema::DataType::Int64,
                    role: seql_ast::schema::ColumnRole::Aggregation,
                },
            ],
            123,
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("service_name", DataType::Utf8, true),
            Field::new("count", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("api")])),
                Arc::new(Int64Array::from(vec![Some(42)])),
            ],
        )
        .unwrap();

        table.append_batch(&batch);
        let finished = table.finish();
        assert_eq!(finished.rows.len(), 1);
        assert_eq!(
            finished.rows[0]["service_name"],
            Value::String("api".to_string())
        );
        assert_eq!(finished.rows[0]["count"], Value::Number(42.into()));
        assert_eq!(finished.watermark_ns, Some(123));
    }
}
