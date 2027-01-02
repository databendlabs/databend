// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::borrow::Cow;
use std::intrinsics::unlikely;
use std::sync::Arc;

use bytes::Bytes;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::FullParquetMeta;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableField;
use databend_common_storage::parquet::decode_metadata_from_bytes;
use databend_storages_common_cache::CacheFill;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::CacheManager;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::Reader;
use databend_storages_common_cache::SMALL_OBJECT_INLINE_BYTES;
use databend_storages_common_cache::StorageChunkCache;
use databend_storages_common_cache::kinds;
use opendal::Operator;
use parquet::basic::LogicalType;
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::SchemaDescPtr;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type as ParquetType;
use parquet::schema::types::TypePtr;

use crate::statistics::collect_row_group_stats;

pub async fn read_metadata_async_cached(
    path: &str,
    operator: &Operator,
    file_size: Option<u64>,
    dedup_key: &str,
) -> Result<Arc<ParquetMetaData>> {
    let (meta, _) =
        read_metadata_and_inline_bytes_cached(path, operator, file_size, dedup_key, false).await?;
    Ok(meta)
}

/// Loads [`ParquetMetaData`] and, when `inline_small_file` is enabled and `file_size` fits within
/// [`SMALL_OBJECT_INLINE_BYTES`], fetches the whole small file in a single read so column chunks
/// do not issue a second serial storage round-trip.
pub async fn read_metadata_and_inline_bytes_cached(
    path: &str,
    operator: &Operator,
    file_size: Option<u64>,
    dedup_key: &str,
    inline_small_file: bool,
) -> Result<(Arc<ParquetMetaData>, Option<Bytes>)> {
    let info = operator.info();
    // Memory storage supplies no ETag, MD5, or mtime for `dedup_key`, and its bytes are already
    // in memory, so skip footer caching to avoid stale metadata after equal-sized overwrites.
    if info.scheme() == opendal::Scheme::Memory.into_static() {
        return Ok((
            Arc::new(read_parquet_footer_uncached(operator, path, file_size).await?),
            None,
        ));
    }

    let location = format!("{dedup_key}:{}/{}/{}", info.name(), info.root(), path);
    let cache = CacheManager::instance().cache::<kinds::parquet::Meta>();

    if inline_small_file
        && let Some(size) = file_size
        && size > 0
        && size <= SMALL_OBJECT_INLINE_BYTES
    {
        let disk = DiskCachedStorage::new(operator.clone());
        let bytes = if StorageChunkCache::is_cacheable_operator(operator)
            && disk.uses_disk(CacheKind::of::<kinds::column::Data>(), CacheFill::ReadWrite)
        {
            disk.read_versioned(
                CacheKind::of::<kinds::column::Data>(),
                path,
                dedup_key,
                Some(0..size),
                CacheFill::ReadWrite,
            )
            .await?
        } else {
            StorageChunkCache::global()
                .read_small_file(operator, path, size, CacheFill::ReadWrite)
                .await?
        };
        if let Some(hit) = cache.lookup(&location) {
            return Ok((Arc::clone(&hit), Some(bytes)));
        }
        let owned_path = path.to_owned();
        let bytes_for_decode = bytes.clone();
        let parsed = GlobalQueryRuntime::run("decode_small_parquet_footer", async move {
            GlobalIORuntime::debug_assert_not_on_io_runtime("decode_small_parquet_footer");
            Ok(Arc::new(decode_metadata_from_bytes(
                &owned_path,
                &bytes_for_decode,
            )?))
        })
        .await?;
        let filled = cache.fill(&location, parsed);
        return Ok((Arc::clone(&filled), Some(bytes)));
    }

    let reader = ParquetMetaReader {
        operator: operator.clone(),
        prefix_len: location.len() - path.len(),
        dedup_key_len: dedup_key.len(),
    };
    let meta = cache.get(&reader, (location, file_size)).await?;
    Ok((Arc::clone(&meta), None))
}

#[async_backtrace::framed]
pub async fn read_metas_in_parallel(
    op: &Operator,
    file_infos: &[(String, u64, String)],
    expected: (SchemaDescPtr, String, bool),
    leaf_fields: Arc<Vec<TableField>>,
    num_threads: usize,
    max_memory_usage: u64,
    enable_cache: bool,
) -> Result<Vec<Arc<FullParquetMeta>>> {
    if file_infos.is_empty() {
        return Ok(vec![]);
    }
    let num_files = file_infos.len();

    let mut tasks = Vec::with_capacity(num_threads);
    // Equally distribute the tasks
    for i in 0..num_threads {
        let begin = num_files * i / num_threads;
        let end = num_files * (i + 1) / num_threads;
        if begin == end {
            continue;
        }

        let file_infos = file_infos[begin..end].to_vec();
        let op = op.clone();
        let (expected_schema, schema_from, schema_from_arrow_fallback) = expected.clone();
        let leaf_fields = leaf_fields.clone();

        tasks.push(read_parquet_metas_batch(
            file_infos,
            op,
            expected_schema,
            leaf_fields,
            schema_from,
            schema_from_arrow_fallback,
            max_memory_usage,
            enable_cache,
        ));
    }

    let metas = execute_futures_in_parallel(
        tasks,
        num_threads,
        num_threads * 2,
        "read-parquet-metas-worker".to_owned(),
    )
    .await?
    .into_iter()
    .collect::<Result<Vec<_>>>()?
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();

    Ok(metas)
}

pub(crate) fn check_parquet_schema(
    expect: &SchemaDescriptor,
    actual: &SchemaDescriptor,
    path: &str,
    schema_from: &str,
    schema_from_arrow_fallback: bool,
) -> Result<()> {
    if let Some(difference) =
        first_schema_difference(expect.root_schema(), actual.root_schema(), "")
    {
        let mut message = match difference.kind {
            SchemaDifferenceKind::Property {
                property,
                expected,
                actual,
            } => format!(
                "Parquet schema mismatch in file '{}'. Schema inferred from '{}'. First difference at '{}': {} differs (inferred: {}, file: {})",
                path, schema_from, difference.path, property, expected, actual,
            ),
            SchemaDifferenceKind::FieldCount {
                expected,
                actual,
                expected_only,
                actual_only,
            } => {
                format!(
                    "Parquet schema mismatch at '{}': file '{}' has {} {}, while schema inferred from '{}' has {} {}. File-only fields: {}; inferred-only fields: {}",
                    difference.path,
                    path,
                    actual,
                    field_or_fields(actual),
                    schema_from,
                    expected,
                    field_or_fields(expected),
                    format_field_names(&actual_only),
                    format_field_names(&expected_only),
                )
            }
        };
        if schema_from_arrow_fallback {
            message.push_str(
                ". The serialized Parquet schema in the distributed query plan could not be decoded and was rebuilt from the Arrow schema. This can happen when query nodes run different versions; the reported difference may have been introduced by that fallback rather than by the Parquet files",
            );
        }
        return Err(ErrorCode::TableSchemaMismatch(message));
    }
    Ok(())
}

struct SchemaDifference {
    path: String,
    kind: SchemaDifferenceKind,
}

enum SchemaDifferenceKind {
    Property {
        property: &'static str,
        expected: String,
        actual: String,
    },
    FieldCount {
        expected: usize,
        actual: usize,
        expected_only: Vec<String>,
        actual_only: Vec<String>,
    },
}

fn first_schema_difference(
    expected: &ParquetType,
    actual: &ParquetType,
    path: &str,
) -> Option<SchemaDifference> {
    let expected_info = expected.get_basic_info();
    let actual_info = actual.get_basic_info();
    let current_path = if path.is_empty() { "<root>" } else { path };

    macro_rules! difference {
        ($property:expr, $expected:expr, $actual:expr) => {
            return Some(SchemaDifference {
                path: current_path.to_string(),
                kind: SchemaDifferenceKind::Property {
                    property: $property,
                    expected: $expected,
                    actual: $actual,
                },
            })
        };
    }

    // The root message name is producer-specific metadata (for example,
    // "schema" in Arrow and "spark_schema" in Spark), not a column name.
    if !path.is_empty() && expected_info.name() != actual_info.name() {
        difference!(
            "field name",
            expected_info.name().to_string(),
            actual_info.name().to_string()
        );
    }

    let expected_repetition = expected_info
        .has_repetition()
        .then(|| expected_info.repetition());
    let actual_repetition = actual_info
        .has_repetition()
        .then(|| actual_info.repetition());
    if expected_repetition != actual_repetition {
        difference!(
            "repetition",
            format_optional_debug(expected_repetition.as_ref()),
            format_optional_debug(actual_repetition.as_ref())
        );
    }

    match (expected, actual) {
        (
            ParquetType::PrimitiveType {
                physical_type: expected_physical,
                type_length: expected_length,
                scale: expected_scale,
                precision: expected_precision,
                ..
            },
            ParquetType::PrimitiveType {
                physical_type: actual_physical,
                type_length: actual_length,
                scale: actual_scale,
                precision: actual_precision,
                ..
            },
        ) => {
            if expected_physical != actual_physical {
                difference!(
                    "physical type",
                    format!("{expected_physical:?}"),
                    format!("{actual_physical:?}")
                );
            }
            if expected_length != actual_length {
                difference!(
                    "type length",
                    expected_length.to_string(),
                    actual_length.to_string()
                );
            }
            if expected_precision != actual_precision {
                difference!(
                    "precision",
                    expected_precision.to_string(),
                    actual_precision.to_string()
                );
            }
            if expected_scale != actual_scale {
                difference!(
                    "scale",
                    expected_scale.to_string(),
                    actual_scale.to_string()
                );
            }
        }
        (ParquetType::GroupType { .. }, ParquetType::GroupType { .. }) => {}
        _ => difference!(
            "node type",
            node_kind(expected).to_string(),
            node_kind(actual).to_string()
        ),
    }

    if expected_info.converted_type() != actual_info.converted_type() {
        difference!(
            "converted type",
            format!("{:?}", expected_info.converted_type()),
            format!("{:?}", actual_info.converted_type())
        );
    }
    if expected_info.logical_type_ref() != actual_info.logical_type_ref() {
        difference!(
            "logical type",
            format_logical_type(expected_info.logical_type_ref()),
            format_logical_type(actual_info.logical_type_ref())
        );
    }

    // Field IDs are metadata and are not used to map columns in stage Parquet reads.

    if let (
        ParquetType::GroupType {
            fields: expected_fields,
            ..
        },
        ParquetType::GroupType {
            fields: actual_fields,
            ..
        },
    ) = (expected, actual)
    {
        if expected_fields.len() != actual_fields.len() {
            return Some(SchemaDifference {
                path: current_path.to_string(),
                kind: SchemaDifferenceKind::FieldCount {
                    expected: expected_fields.len(),
                    actual: actual_fields.len(),
                    expected_only: exclusive_field_names(expected_fields, actual_fields),
                    actual_only: exclusive_field_names(actual_fields, expected_fields),
                },
            });
        }
        for (expected_field, actual_field) in expected_fields.iter().zip(actual_fields) {
            let field_path = if path.is_empty() {
                expected_field.name().to_string()
            } else {
                format!("{path}.{}", expected_field.name())
            };
            if let Some(difference) =
                first_schema_difference(expected_field, actual_field, &field_path)
            {
                return Some(difference);
            }
        }
    }

    None
}

fn format_optional_debug<T: std::fmt::Debug>(value: Option<&T>) -> String {
    value.map_or_else(|| "None".to_string(), |value| format!("{value:?}"))
}

fn format_logical_type(value: Option<&LogicalType>) -> String {
    match value {
        None => "None".to_string(),
        Some(LogicalType::Decimal { precision, scale }) => {
            format!("Decimal({precision}, {scale})")
        }
        Some(value) => format!("{value:?}"),
    }
}

fn node_kind(schema: &ParquetType) -> &'static str {
    match schema {
        ParquetType::PrimitiveType { .. } => "primitive",
        ParquetType::GroupType { .. } => "group",
    }
}

fn field_or_fields(count: usize) -> &'static str {
    if count == 1 { "field" } else { "fields" }
}

fn exclusive_field_names(fields: &[TypePtr], other: &[TypePtr]) -> Vec<String> {
    fields
        .iter()
        .filter(|field| {
            !other
                .iter()
                .any(|other_field| other_field.name() == field.name())
        })
        .map(|field| field.name().to_string())
        .collect()
}

fn format_field_names(fields: &[String]) -> String {
    const MAX_FIELDS: usize = 5;

    if fields.is_empty() {
        return "[]".to_string();
    }

    let mut result = format!("[{}", fields[..fields.len().min(MAX_FIELDS)].join(", "));
    if fields.len() > MAX_FIELDS {
        result.push_str(&format!(", ... ({} more)", fields.len() - MAX_FIELDS));
    }
    result.push(']');
    result
}

#[async_backtrace::framed]
pub async fn read_metas_in_parallel_for_copy(
    op: &Operator,
    file_infos: &[(String, u64)],
    num_threads: usize,
    max_memory_usage: u64,
) -> Result<Vec<Arc<FullParquetMeta>>> {
    if file_infos.is_empty() {
        return Ok(vec![]);
    }
    let num_files = file_infos.len();

    let mut tasks = Vec::with_capacity(num_threads);
    // Equally distribute the tasks
    for i in 0..num_threads {
        let begin = num_files * i / num_threads;
        let end = num_files * (i + 1) / num_threads;
        if begin == end {
            continue;
        }

        let file_infos = file_infos[begin..end].to_vec();
        let op = op.clone();

        tasks.push(read_parquet_metas_batch_for_copy(
            file_infos,
            op,
            max_memory_usage,
        ));
    }

    let metas = execute_futures_in_parallel(
        tasks,
        num_threads,
        num_threads * 2,
        "read-parquet-metas-worker".to_owned(),
    )
    .await?
    .into_iter()
    .collect::<Result<Vec<_>>>()?
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();

    Ok(metas)
}

/// Load parquet meta and check if the schema is matched.
#[async_backtrace::framed]
async fn load_and_check_parquet_meta(
    file: &str,
    size: u64,
    op: Operator,
    expect: &SchemaDescriptor,
    schema_from: &str,
    schema_from_arrow_fallback: bool,
    enable_cache: bool,
    dedup_key: &str,
) -> Result<Arc<ParquetMetaData>> {
    let metadata = if enable_cache {
        read_metadata_async_cached(file, &op, Some(size), dedup_key).await?
    } else {
        Arc::new(read_parquet_footer_uncached(&op, file, Some(size)).await?)
    };
    check_parquet_schema(
        expect,
        metadata.file_metadata().schema_descr(),
        file,
        schema_from,
        schema_from_arrow_fallback,
    )?;
    Ok(metadata)
}

pub async fn read_parquet_metas_batch(
    file_infos: Vec<(String, u64, String)>,
    op: Operator,
    expect: SchemaDescPtr,
    leaf_fields: Arc<Vec<TableField>>,
    schema_from: String,
    schema_from_arrow_fallback: bool,
    max_memory_usage: u64,
    enable_cache: bool,
) -> Result<Vec<Arc<FullParquetMeta>>> {
    let mut metas = Vec::with_capacity(file_infos.len());
    for (location, size, dedup_key) in file_infos {
        let meta = load_and_check_parquet_meta(
            &location,
            size,
            op.clone(),
            &expect,
            &schema_from,
            schema_from_arrow_fallback,
            enable_cache,
            &dedup_key,
        )
        .await?;
        if unlikely(meta.file_metadata().num_rows() == 0) {
            // Don't collect empty files
            continue;
        }
        let stats = collect_row_group_stats(meta.row_groups(), &leaf_fields, None);
        metas.push(Arc::new(FullParquetMeta {
            location,
            size,
            meta,
            row_group_level_stats: stats,
        }));
    }

    check_memory_usage(max_memory_usage)?;
    Ok(metas)
}

pub async fn read_parquet_metas_batch_for_copy(
    file_infos: Vec<(String, u64)>,
    op: Operator,
    max_memory_usage: u64,
) -> Result<Vec<Arc<FullParquetMeta>>> {
    let mut metas = Vec::with_capacity(file_infos.len());
    for (location, size) in file_infos {
        let meta = Arc::new(read_parquet_footer_uncached(&op, &location, Some(size)).await?);
        if unlikely(meta.file_metadata().num_rows() == 0) {
            // Don't collect empty files
            continue;
        }
        metas.push(Arc::new(FullParquetMeta {
            location,
            size,
            meta,
            row_group_level_stats: None,
        }));
    }
    check_memory_usage(max_memory_usage)?;
    Ok(metas)
}

// TODO(parquet): how to limit the memory when running this method is to be determined.
fn check_memory_usage(max_memory_usage: u64) -> Result<()> {
    let used = GLOBAL_MEM_STAT.get_memory_usage();
    if (max_memory_usage - used as u64) < 100 * 1024 * 1024 {
        return Err(ErrorCode::Internal(format!(
            "not enough memory to load parquet file metas, max_memory_usage = {}, used = {}.",
            max_memory_usage, used
        )));
    }
    Ok(())
}

/// Reads the footer of an external parquet file. The key is the cache location (the file path
/// behind a `prefix_len`-byte prefix that names `dedup_key` and storage) and, when known, size.
struct ParquetMetaReader {
    operator: Operator,
    prefix_len: usize,
    dedup_key_len: usize,
}

async fn read_parquet_footer_with_range_reader<F, Fut>(
    path: &str,
    file_size: u64,
    mut read_range: F,
) -> Result<ParquetMetaData>
where
    F: FnMut(std::ops::Range<u64>) -> Fut,
    Fut: std::future::Future<Output = Result<Bytes>>,
{
    const FOOTER_TAIL_LEN: u64 = 8;
    const DEFAULT_FOOTER_READ_SIZE: u64 = 64 * 1024;

    if file_size < FOOTER_TAIL_LEN {
        return Err(ErrorCode::BadBytes(format!(
            "Not a parquet file ({path}): only {file_size} bytes."
        )));
    }

    let tail_len = DEFAULT_FOOTER_READ_SIZE.min(file_size);
    let tail_start = file_size - tail_len;
    let tail_bytes = read_range(tail_start..file_size).await?;
    if tail_bytes.len() < FOOTER_TAIL_LEN as usize {
        return Err(ErrorCode::BadBytes(format!(
            "Truncated parquet footer tail for '{path}': got {} bytes, expected {tail_len}",
            tail_bytes.len()
        )));
    }

    let map_err = |e: parquet::errors::ParquetError| {
        ErrorCode::BadBytes(format!("Invalid Parquet file '{path}': {e}"))
    };
    let footer_tail = parquet::file::metadata::FooterTail::try_from(
        &tail_bytes[(tail_bytes.len() - FOOTER_TAIL_LEN as usize)..],
    )
    .map_err(map_err)?;
    let metadata_len = footer_tail.metadata_length() as u64;
    let footer_len = FOOTER_TAIL_LEN.saturating_add(metadata_len);
    if footer_len > file_size {
        return Err(ErrorCode::BadBytes(format!(
            "Invalid Parquet file '{path}': Reported metadata length of {metadata_len} + {FOOTER_TAIL_LEN} byte footer, but file is only {file_size} bytes"
        )));
    }

    let full_footer: Bytes = if (footer_len as usize) <= tail_bytes.len() {
        let offset = tail_bytes.len() - (footer_len as usize);
        tail_bytes.slice(offset..)
    } else {
        let prefix_start = file_size - footer_len;
        let prefix_end = file_size - (tail_bytes.len() as u64);
        let prefix_bytes = read_range(prefix_start..prefix_end).await?;
        let mut combined = Vec::with_capacity(prefix_bytes.len() + tail_bytes.len());
        combined.extend_from_slice(&prefix_bytes);
        combined.extend_from_slice(&tail_bytes);
        Bytes::from(combined)
    };

    let owned_path = path.to_owned();
    GlobalQueryRuntime::run("decode_parquet_footer", async move {
        GlobalIORuntime::debug_assert_not_on_io_runtime("decode_parquet_footer");
        parquet::file::metadata::ParquetMetaDataReader::decode_metadata(&full_footer)
            .map_err(|e| ErrorCode::BadBytes(format!("Invalid Parquet file '{owned_path}': {e}")))
    })
    .await
}

async fn read_parquet_footer_via_disk_cache(
    disk: &DiskCachedStorage,
    path: &str,
    version: &str,
    file_size: u64,
) -> Result<ParquetMetaData> {
    let kind = CacheKind::of::<kinds::parquet::Meta>();
    read_parquet_footer_with_range_reader(path, file_size, |range| async move {
        disk.read_versioned(kind, path, version, Some(range), CacheFill::ReadWrite)
            .await
    })
    .await
}

/// Reads a Parquet file's footer bytes from `operator` and decodes [`ParquetMetaData`] on
/// [`GlobalQueryRuntime`] (never synchronously on `GlobalIORuntime`).
pub(crate) async fn read_parquet_footer_uncached(
    operator: &Operator,
    path: &str,
    file_size: Option<u64>,
) -> Result<ParquetMetaData> {
    let size = match file_size {
        Some(n) => n,
        None => operator.stat(path).await?.content_length(),
    };
    read_parquet_footer_with_range_reader(path, size, |range| async move {
        Ok(operator.read_with(path).range(range).await?.to_bytes())
    })
    .await
}

impl Reader for ParquetMetaReader {
    type Key = (String, Option<u64>);
    type Item = Arc<ParquetMetaData>;

    fn cache_key<'a>(&self, key: &'a Self::Key) -> Cow<'a, str> {
        Cow::Borrowed(&key.0)
    }

    #[async_backtrace::framed]
    async fn read(
        &self,
        (location, size): &Self::Key,
        _ctx: &CachePolicy,
    ) -> Result<Arc<ParquetMetaData>> {
        let path = &location[self.prefix_len..];
        let dedup_key = &location[..self.dedup_key_len];
        let (size, version): (u64, Cow<'_, str>) = match size {
            Some(v) => (*v, Cow::Borrowed(dedup_key)),
            None => {
                let meta = self.operator.stat(path).await?;
                let len = meta.content_length();
                let ver = if let Some(etag) = meta.etag() {
                    Cow::Owned(format!("{dedup_key}:{etag}:{len}"))
                } else if let Some(lm) = meta.last_modified() {
                    Cow::Owned(format!("{dedup_key}:{lm:?}:{len}"))
                } else {
                    Cow::Owned(format!("{dedup_key}:{len}"))
                };
                (len, ver)
            }
        };
        let disk = DiskCachedStorage::new(self.operator.clone());
        if StorageChunkCache::is_cacheable_operator(&self.operator)
            && disk.uses_disk(
                CacheKind::of::<kinds::parquet::Meta>(),
                CacheFill::ReadWrite,
            )
        {
            return Ok(Arc::new(
                read_parquet_footer_via_disk_cache(&disk, path, &version, size).await?,
            ));
        }
        Ok(Arc::new(
            read_parquet_footer_uncached(&self.operator, path, Some(size)).await?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parquet::basic::ConvertedType;
    use parquet::basic::LogicalType;
    use parquet::basic::Repetition;
    use parquet::basic::Type as PhysicalType;
    use parquet::schema::types::SchemaDescriptor;
    use parquet::schema::types::Type;

    use super::check_parquet_schema;
    use super::format_field_names;

    fn decimal_schema(logical_type: Option<LogicalType>) -> SchemaDescriptor {
        let deal = Type::primitive_type_builder("deal", PhysicalType::FIXED_LEN_BYTE_ARRAY)
            .with_repetition(Repetition::OPTIONAL)
            .with_converted_type(ConvertedType::DECIMAL)
            .with_logical_type(logical_type)
            .with_length(9)
            .with_precision(20)
            .with_scale(0)
            .build()
            .unwrap();
        let root = Type::group_type_builder("spark_schema")
            .with_fields(vec![Arc::new(deal)])
            .build()
            .unwrap();
        SchemaDescriptor::new(Arc::new(root))
    }

    fn primitive_schema(
        root_name: &str,
        field_name: &str,
        physical_type: PhysicalType,
        field_id: Option<i32>,
    ) -> SchemaDescriptor {
        let field = Type::primitive_type_builder(field_name, physical_type)
            .with_repetition(Repetition::REQUIRED)
            .with_id(field_id)
            .build()
            .unwrap();
        let root = Type::group_type_builder(root_name)
            .with_fields(vec![Arc::new(field)])
            .build()
            .unwrap();
        SchemaDescriptor::new(Arc::new(root))
    }

    #[test]
    fn test_check_parquet_schema_reports_first_difference() {
        let inferred = decimal_schema(Some(LogicalType::Decimal {
            scale: 0,
            precision: 20,
        }));
        let file = decimal_schema(None);

        let error = check_parquet_schema(
            &inferred,
            &file,
            "actual.parquet",
            "inferred.parquet",
            false,
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("Parquet schema mismatch in file 'actual.parquet'"));
        assert!(error.contains("Schema inferred from 'inferred.parquet'"));
        assert!(error.contains(
            "First difference at 'deal': logical type differs (inferred: Decimal(20, 0), file: None)"
        ));
    }

    #[test]
    fn test_check_parquet_schema_ignores_root_name_in_diagnostics() {
        let inferred = primitive_schema("schema", "id", PhysicalType::INT32, None);
        let file = primitive_schema(
            "spark_schema",
            "resourceType",
            PhysicalType::BYTE_ARRAY,
            None,
        );

        let error = check_parquet_schema(
            &inferred,
            &file,
            "actual.parquet",
            "inferred.parquet",
            false,
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains(
            "First difference at 'id': field name differs (inferred: id, file: resourceType)"
        ));
    }

    #[test]
    fn test_check_parquet_schema_accepts_different_root_names() {
        let inferred = primitive_schema("schema", "id", PhysicalType::INT32, None);
        let file = primitive_schema("spark_schema", "id", PhysicalType::INT32, None);

        check_parquet_schema(
            &inferred,
            &file,
            "actual.parquet",
            "inferred.parquet",
            false,
        )
        .unwrap();
    }

    #[test]
    fn test_check_parquet_schema_accepts_different_field_ids() {
        let inferred = primitive_schema("schema", "id", PhysicalType::INT32, Some(1));
        let file = primitive_schema("schema", "id", PhysicalType::INT32, Some(2));

        check_parquet_schema(
            &inferred,
            &file,
            "actual.parquet",
            "inferred.parquet",
            false,
        )
        .unwrap();
    }

    #[test]
    fn test_check_parquet_schema_reports_node_kind() {
        let nested = Type::group_type_builder("value")
            .with_repetition(Repetition::REQUIRED)
            .with_fields(vec![Arc::new(
                Type::primitive_type_builder("id", PhysicalType::INT32)
                    .with_repetition(Repetition::REQUIRED)
                    .build()
                    .unwrap(),
            )])
            .build()
            .unwrap();
        let inferred = SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(nested)])
                .build()
                .unwrap(),
        ));
        let file = primitive_schema("schema", "value", PhysicalType::INT32, None);

        let error = check_parquet_schema(
            &inferred,
            &file,
            "actual.parquet",
            "inferred.parquet",
            false,
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains(
            "First difference at 'value': node type differs (inferred: group, file: primitive)"
        ));
    }

    #[test]
    fn test_check_parquet_schema_reports_field_count_before_field_name() {
        let inferred = SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![
                    Arc::new(
                        Type::primitive_type_builder("a", PhysicalType::INT32)
                            .with_repetition(Repetition::REQUIRED)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("b", PhysicalType::INT32)
                            .with_repetition(Repetition::REQUIRED)
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        ));
        let file = primitive_schema("schema", "b", PhysicalType::INT32, None);

        let error = check_parquet_schema(
            &inferred,
            &file,
            "actual.parquet",
            "inferred.parquet",
            false,
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains(
            "Parquet schema mismatch at '<root>': file 'actual.parquet' has 1 field, while schema inferred from 'inferred.parquet' has 2 fields. File-only fields: []; inferred-only fields: [a]"
        ));
    }

    #[test]
    fn test_format_field_names_truncates_long_lists() {
        let fields = (1..=7)
            .map(|index| format!("field_{index}"))
            .collect::<Vec<_>>();

        assert_eq!(
            format_field_names(&fields),
            "[field_1, field_2, field_3, field_4, field_5, ... (2 more)]"
        );
    }

    #[test]
    fn test_check_parquet_schema_explains_arrow_fallback() {
        let inferred = decimal_schema(Some(LogicalType::Decimal {
            scale: 0,
            precision: 20,
        }));
        let file = decimal_schema(None);

        let error =
            check_parquet_schema(&inferred, &file, "actual.parquet", "inferred.parquet", true)
                .unwrap_err()
                .to_string();

        assert!(error.contains("could not be decoded and was rebuilt from the Arrow schema"));
        assert!(error.contains("when query nodes run different versions"));
        assert!(error.contains("rather than by the Parquet files"));
    }

    #[test]
    fn test_uncached_parquet_footer_decode_offloads_off_io_runtime() {
        use arrow_array::Int64Array;
        use arrow_array::RecordBatch;
        use arrow_schema::DataType as ArrowDataType;
        use arrow_schema::Field as ArrowField;
        use arrow_schema::Schema as ArrowSchema;
        use databend_common_base::base::GlobalInstance;
        use databend_common_base::runtime::GlobalIORuntime;
        use databend_common_base::runtime::GlobalQueryRuntime;
        use opendal::services::Memory;
        use parquet::arrow::ArrowWriter;
        use parquet::file::metadata::KeyValue;
        use parquet::file::properties::WriterProperties;

        static INIT: std::sync::Once = std::sync::Once::new();
        INIT.call_once(|| {
            GlobalInstance::init_production();
            GlobalIORuntime::init(2).unwrap();
            GlobalQueryRuntime::init(2).unwrap();
        });

        // Pad custom key-value metadata past 64 KiB so the 2-step prefix + tail uncached read
        // path is exercised as well as `debug_assert_not_on_io_runtime` when called FROM IO-worker!
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "k",
            ArrowDataType::Int64,
            false,
        )]));
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue::new(
                "large_kv".to_string(),
                Some("x".repeat(80 * 1024)),
            )]))
            .build();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema.clone(), Some(props)).unwrap();
            let batch =
                RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![10, 20, 30]))])
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let file_size = buf.len() as u64;

        let op = opendal::Operator::new(Memory::default()).unwrap().finish();
        let io_rt = GlobalIORuntime::instance();
        let num_rows = io_rt
            .block_on(async {
                op.write("big_footer.parquet", buf).await.unwrap();
                let rows = io_rt
                    .spawn(async move {
                        let meta = super::read_parquet_footer_uncached(
                            &op,
                            "big_footer.parquet",
                            Some(file_size),
                        )
                        .await
                        .unwrap();
                        meta.file_metadata().num_rows()
                    })
                    .await
                    .unwrap();
                Ok::<_, databend_common_exception::ErrorCode>(rows)
            })
            .unwrap();
        assert_eq!(num_rows, 3);
    }
}
