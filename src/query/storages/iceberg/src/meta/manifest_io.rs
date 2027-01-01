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

//! Disk-cached Iceberg Avro `ManifestList` and `Manifest` loader.
//!
//! Iceberg manifest-list (`snap-*.avro`) and manifest (`*-m*.avro`) files are immutable once
//! written. Routing their byte reads through [`IcebergFileIO`] + [`DiskCachedStorage`] under
//! `kinds::parquet::Meta` (`__disk_pool:meta`) persists raw Avro bytes on local NVMe disk across
//! cold-RAM warehouse restarts while running Avro decompression and parsing on
//! [`GlobalQueryRuntime`] instead of `GlobalIORuntime`.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_storage::OperatorRegistry;
use databend_storages_common_cache::CacheFill;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::kinds;
use iceberg::io::FileIO;
use iceberg::io::FileIOBuilder;
use iceberg::spec::DataFile;
use iceberg::spec::FormatVersion;
use iceberg::spec::Manifest;
use iceberg::spec::ManifestContentType;
use iceberg::spec::ManifestEntry;
use iceberg::spec::ManifestFile;
use iceberg::spec::ManifestList;
use iceberg::spec::ManifestMetadata;
use iceberg::spec::ManifestStatus;
use iceberg::spec::ManifestWriter;
use iceberg::spec::ManifestWriterBuilder;
use iceberg::spec::NestedField;
use iceberg::spec::PartitionField;
use iceberg::spec::PartitionSpec;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Schema;
use iceberg::spec::SchemaRef;
use iceberg::spec::Snapshot;
use iceberg::spec::StructType;
use iceberg::spec::Type;

use crate::io::IcebergFileIO;

const AVRO_OBJ_MAGIC: &[u8; 4] = b"Obj\x01";
const AVRO_SYNC_MARKER_LEN: usize = 16;
const INITIAL_SEQUENCE_NUMBER: i64 = 0;
const MEM_COMPAT_MANIFEST_PATH: &str = "memory:///compat_manifest.avro";

/// Normalizes Iceberg v3 `TimestampNs` / `TimestamptzNs` fields inside a partition `StructType`
/// to `Timestamp` / `Timestamptz` so `iceberg-rust`'s `RawLiteralEnum::Long(i64)` deserializer
/// produces the exact 64-bit `Literal::Primitive(PrimitiveLiteral::Long(nanos))` partition values.
pub(crate) fn normalize_nanos_partition_struct_type(
    partition_type: &StructType,
) -> (StructType, bool) {
    let mut changed = false;
    let fields = partition_type
        .fields()
        .iter()
        .map(|f| {
            let replacement = match f.field_type.as_ref() {
                Type::Primitive(PrimitiveType::TimestampNs) => Some(PrimitiveType::Timestamp),
                Type::Primitive(PrimitiveType::TimestamptzNs) => Some(PrimitiveType::Timestamptz),
                _ => None,
            };
            match replacement {
                Some(prim) => {
                    changed = true;
                    let mut nf =
                        NestedField::new(f.id, f.name.clone(), Type::Primitive(prim), f.required);
                    nf.doc.clone_from(&f.doc);
                    Arc::new(nf)
                }
                None => f.clone(),
            }
        })
        .collect();
    (StructType::new(fields), changed)
}

/// Normalizes both `TimestampNs` / `TimestamptzNs` and `Uuid` (`Fixed(16)`) inside a partition
/// `StructType` for Avro manifest serialization/deserialization (`apache-avro` maps `Schema::Uuid`
/// to length-prefixed bytes instead of Iceberg's 16-byte `fixed` wire format).
pub(crate) fn normalize_avro_compat_partition_struct_type(
    partition_type: &StructType,
) -> (StructType, bool, bool) {
    let mut has_nanos = false;
    let mut has_uuid = false;
    let fields = partition_type
        .fields()
        .iter()
        .map(|f| {
            let replacement = match f.field_type.as_ref() {
                Type::Primitive(PrimitiveType::TimestampNs) => {
                    has_nanos = true;
                    Some(PrimitiveType::Timestamp)
                }
                Type::Primitive(PrimitiveType::TimestamptzNs) => {
                    has_nanos = true;
                    Some(PrimitiveType::Timestamptz)
                }
                Type::Primitive(PrimitiveType::Uuid) => {
                    has_uuid = true;
                    Some(PrimitiveType::Fixed(16))
                }
                _ => None,
            };
            match replacement {
                Some(prim) => {
                    let mut nf =
                        NestedField::new(f.id, f.name.clone(), Type::Primitive(prim), f.required);
                    nf.doc.clone_from(&f.doc);
                    Arc::new(nf)
                }
                None => f.clone(),
            }
        })
        .collect();
    (StructType::new(fields), has_nanos, has_uuid)
}

struct UuidManifestWriteCompat {
    mem_io: FileIO,
    real_file_io: FileIO,
    real_path: String,
    format_version: FormatVersion,
    spec_id: i32,
    original_schema: SchemaRef,
    writer_schema: SchemaRef,
    json_partition_type: StructType,
    avro_partition_type: StructType,
    uuid_part_field_ids: HashSet<i32>,
}

/// Wrapper around [`ManifestWriter`] that transparently encodes `identity(uuid)` partition tuples
/// as Iceberg-compliant 16-byte `fixed` (`logicalType: "uuid"`) Avro fields while operating with
/// zero overhead on all other partition specs.
pub(crate) struct CompatManifestWriter {
    inner: ManifestWriter,
    uuid_compat: Option<Box<UuidManifestWriteCompat>>,
}

impl CompatManifestWriter {
    pub fn try_new(
        real_file_io: &FileIO,
        real_path: String,
        snapshot_id: i64,
        format_version: FormatVersion,
        schema: SchemaRef,
        spec: PartitionSpec,
        content: ManifestContentType,
    ) -> Result<Self> {
        let orig_pt = spec
            .partition_type(&schema)
            .map_err(|e| ErrorCode::Internal(format!("Invalid partition spec type: {e:?}")))?;
        let (avro_pt, _, has_uuid) = normalize_avro_compat_partition_struct_type(&orig_pt);
        if !has_uuid {
            let output = real_file_io.new_output(real_path).map_err(|e| {
                ErrorCode::Internal(format!("Failed to open manifest output: {e:?}"))
            })?;
            let inner = build_raw_manifest_writer(
                output,
                snapshot_id,
                format_version,
                schema,
                spec,
                content,
            )?;
            return Ok(Self {
                inner,
                uuid_compat: None,
            });
        }

        let (json_pt, _) = normalize_nanos_partition_struct_type(&orig_pt);
        let uuid_part_field_ids: HashSet<i32> = orig_pt
            .fields()
            .iter()
            .filter(|f| matches!(f.field_type.as_ref(), Type::Primitive(PrimitiveType::Uuid)))
            .map(|f| f.id)
            .collect();
        let uuid_source_ids: HashSet<i32> = spec
            .fields()
            .iter()
            .filter(|pf| uuid_part_field_ids.contains(&pf.field_id))
            .map(|pf| pf.source_id)
            .collect();

        let replaced_fields: Vec<_> = schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| {
                if uuid_source_ids.contains(&f.id)
                    && matches!(f.field_type.as_ref(), Type::Primitive(PrimitiveType::Uuid))
                {
                    let mut nf = NestedField::new(
                        f.id,
                        f.name.clone(),
                        Type::Primitive(PrimitiveType::Fixed(16)),
                        f.required,
                    );
                    nf.doc.clone_from(&f.doc);
                    Arc::new(nf)
                } else {
                    f.clone()
                }
            })
            .collect();
        let writer_schema = Arc::new(
            Schema::builder()
                .with_schema_id(schema.schema_id())
                .with_identifier_field_ids(schema.identifier_field_ids().collect::<Vec<_>>())
                .with_fields(replaced_fields)
                .build()
                .map_err(|e| ErrorCode::Internal(format!("Build compat writer schema: {e:?}")))?,
        );
        let writer_spec = PartitionSpec::builder(writer_schema.clone())
            .with_spec_id(spec.spec_id())
            .add_unbound_fields(
                spec.fields()
                    .iter()
                    .cloned()
                    .map(PartitionField::into_unbound),
            )
            .map_err(|e| ErrorCode::Internal(format!("Bind compat writer spec: {e:?}")))?
            .build()
            .map_err(|e| ErrorCode::Internal(format!("Build compat writer spec: {e:?}")))?;

        let mem_io = FileIOBuilder::new("memory")
            .build()
            .map_err(|e| ErrorCode::Internal(format!("Build memory FileIO: {e:?}")))?;
        let mem_out = mem_io
            .new_output(MEM_COMPAT_MANIFEST_PATH)
            .map_err(|e| ErrorCode::Internal(format!("Open memory manifest output: {e:?}")))?;
        let inner = build_raw_manifest_writer(
            mem_out,
            snapshot_id,
            format_version,
            writer_schema.clone(),
            writer_spec,
            content,
        )?;
        Ok(Self {
            inner,
            uuid_compat: Some(Box::new(UuidManifestWriteCompat {
                mem_io,
                real_file_io: real_file_io.clone(),
                real_path,
                format_version,
                spec_id: spec.spec_id(),
                original_schema: schema,
                writer_schema,
                json_partition_type: json_pt,
                avro_partition_type: avro_pt,
                uuid_part_field_ids,
            })),
        })
    }

    fn convert_datafile_for_writer(&self, df: DataFile) -> Result<DataFile> {
        let Some(ctx) = &self.uuid_compat else {
            return Ok(df);
        };
        let json = iceberg::spec::serialize_data_file_to_json(
            df,
            &ctx.json_partition_type,
            ctx.format_version,
        )
        .map_err(|e| ErrorCode::Internal(format!("Serialize uuid partition datafile: {e:?}")))?;
        iceberg::spec::deserialize_data_file_from_json(
            &json,
            ctx.spec_id,
            &ctx.avro_partition_type,
            &ctx.writer_schema,
        )
        .map_err(|e| ErrorCode::Internal(format!("Convert uuid partition datafile: {e:?}")))
    }

    pub fn add_file(&mut self, df: DataFile, sequence_number: i64) -> Result<()> {
        let df = self.convert_datafile_for_writer(df)?;
        self.inner
            .add_file(df, sequence_number)
            .map_err(|e| ErrorCode::Internal(format!("Failed to add manifest entry: {e:?}")))
    }

    pub fn add_delete_file(
        &mut self,
        df: DataFile,
        sequence_number: i64,
        file_sequence_number: Option<i64>,
    ) -> Result<()> {
        let df = self.convert_datafile_for_writer(df)?;
        self.inner
            .add_delete_file(df, sequence_number, file_sequence_number)
            .map_err(|e| {
                ErrorCode::Internal(format!("Failed to mark manifest entry deleted: {e:?}"))
            })
    }

    pub fn add_existing_file(
        &mut self,
        df: DataFile,
        snapshot_id: i64,
        sequence_number: i64,
        file_sequence_number: Option<i64>,
    ) -> Result<()> {
        let df = self.convert_datafile_for_writer(df)?;
        self.inner
            .add_existing_file(df, snapshot_id, sequence_number, file_sequence_number)
            .map_err(|e| {
                ErrorCode::Internal(format!(
                    "Failed to preserve live sibling entry in rewritten manifest: {e:?}"
                ))
            })
    }

    pub async fn write_manifest_file(self) -> Result<ManifestFile> {
        let mut mf = self
            .inner
            .write_manifest_file()
            .await
            .map_err(|e| ErrorCode::Internal(format!("Failed to write manifest: {e:?}")))?;
        let Some(ctx) = self.uuid_compat else {
            return Ok(mf);
        };
        let raw_bytes = ctx
            .mem_io
            .new_input(MEM_COMPAT_MANIFEST_PATH)
            .map_err(|e| ErrorCode::Internal(format!("Open memory manifest input: {e:?}")))?
            .read()
            .await
            .map_err(|e| ErrorCode::Internal(format!("Read memory manifest bytes: {e:?}")))?;
        let (mut header_entries, sync, data_blocks) = parse_avro_container_header(&raw_bytes)
            .ok_or_else(|| ErrorCode::Internal("Invalid Avro header from ManifestWriter"))?;
        let orig_schema_bytes = serde_json::to_vec(ctx.original_schema.as_ref())
            .map_err(|e| ErrorCode::Internal(format!("Serialize original schema: {e:?}")))?;
        for (key, val) in &mut header_entries {
            if key == "schema" {
                *val = orig_schema_bytes.clone();
            } else if key == "avro.schema" {
                let mut avro_json: serde_json::Value = serde_json::from_slice(val)
                    .map_err(|e| ErrorCode::Internal(format!("Parse avro.schema: {e:?}")))?;
                tag_avro_schema_uuid_partition_fields(&mut avro_json, &ctx.uuid_part_field_ids);
                *val = serde_json::to_vec(&avro_json)
                    .map_err(|e| ErrorCode::Internal(format!("Encode avro.schema: {e:?}")))?;
            }
        }
        let fixed_bytes = encode_avro_container(&header_entries, &sync, data_blocks);
        let fixed_len = i64::try_from(fixed_bytes.len())
            .map_err(|_| ErrorCode::Internal("Manifest exceeds i64 byte length"))?;
        ctx.real_file_io
            .new_output(&ctx.real_path)
            .map_err(|e| ErrorCode::Internal(format!("Failed to open manifest output: {e:?}")))?
            .write(Bytes::from(fixed_bytes))
            .await
            .map_err(|e| ErrorCode::Internal(format!("Failed to write manifest bytes: {e:?}")))?;
        mf.manifest_path = ctx.real_path;
        mf.manifest_length = fixed_len;
        Ok(mf)
    }
}

fn build_raw_manifest_writer(
    output: iceberg::io::OutputFile,
    snapshot_id: i64,
    format_version: FormatVersion,
    schema: SchemaRef,
    spec: PartitionSpec,
    content: ManifestContentType,
) -> Result<ManifestWriter> {
    let builder = ManifestWriterBuilder::new(output, Some(snapshot_id), None, schema, spec);
    match (format_version, content) {
        (FormatVersion::V1, ManifestContentType::Data) => Ok(builder.build_v1()),
        (FormatVersion::V1, ManifestContentType::Deletes) => Err(ErrorCode::Internal(
            "Iceberg format v1 does not support delete manifests".to_string(),
        )),
        (FormatVersion::V2, ManifestContentType::Data) => Ok(builder.build_v2_data()),
        (FormatVersion::V2, ManifestContentType::Deletes) => Ok(builder.build_v2_deletes()),
        (FormatVersion::V3, ManifestContentType::Data) => Ok(builder.build_v3_data()),
        (FormatVersion::V3, ManifestContentType::Deletes) => Ok(builder.build_v3_deletes()),
    }
}

fn tag_avro_schema_uuid_partition_fields(
    val: &mut serde_json::Value,
    uuid_part_field_ids: &HashSet<i32>,
) {
    match val {
        serde_json::Value::Object(map) => {
            let is_uuid_part_field = map
                .get("field-id")
                .and_then(serde_json::Value::as_i64)
                .and_then(|id| i32::try_from(id).ok())
                .is_some_and(|id| uuid_part_field_ids.contains(&id));
            if is_uuid_part_field && let Some(ty_val) = map.get_mut("type") {
                add_uuid_logical_type_to_fixed16(ty_val);
            }
            for child in map.values_mut() {
                tag_avro_schema_uuid_partition_fields(child, uuid_part_field_ids);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                tag_avro_schema_uuid_partition_fields(item, uuid_part_field_ids);
            }
        }
        _ => {}
    }
}

fn add_uuid_logical_type_to_fixed16(val: &mut serde_json::Value) {
    match val {
        serde_json::Value::Object(map) => {
            let is_fixed16 = map.get("type").and_then(serde_json::Value::as_str) == Some("fixed")
                && map.get("size").and_then(serde_json::Value::as_u64) == Some(16);
            if is_fixed16 {
                map.insert(
                    "logicalType".to_string(),
                    serde_json::Value::String("uuid".to_string()),
                );
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                add_uuid_logical_type_to_fixed16(item);
            }
        }
        _ => {}
    }
}

fn zag_i64(cursor: &mut &[u8]) -> Option<i64> {
    let mut u: u64 = 0;
    let mut shift = 0u32;
    loop {
        let (&b, rest) = cursor.split_first()?;
        *cursor = rest;
        u |= u64::from(b & 0x7f) << shift;
        if (b & 0x80) == 0 {
            break;
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
    Some(((u >> 1) as i64) ^ (-((u & 1) as i64)))
}

fn zig_i64(v: i64, out: &mut Vec<u8>) {
    let mut u = ((v << 1) ^ (v >> 63)) as u64;
    while u >= 0x80 {
        out.push(((u as u8) & 0x7f) | 0x80);
        u >>= 7;
    }
    out.push(u as u8);
}

type AvroHeaderParts<'a> = (Vec<(String, Vec<u8>)>, [u8; AVRO_SYNC_MARKER_LEN], &'a [u8]);

fn parse_avro_container_header(bytes: &[u8]) -> Option<AvroHeaderParts<'_>> {
    let mut cursor = bytes.strip_prefix(AVRO_OBJ_MAGIC)?;
    let mut entries = Vec::new();
    loop {
        let block_count = zag_i64(&mut cursor)?;
        if block_count == 0 {
            break;
        }
        let count = if block_count < 0 {
            let neg = block_count.checked_neg()?;
            let _block_byte_size = zag_i64(&mut cursor)?;
            usize::try_from(neg).ok()?
        } else {
            usize::try_from(block_count).ok()?
        };
        for _ in 0..count {
            let key_len = usize::try_from(zag_i64(&mut cursor)?).ok()?;
            if cursor.len() < key_len {
                return None;
            }
            let (key_bytes, rest) = cursor.split_at(key_len);
            let key = std::str::from_utf8(key_bytes).ok()?.to_string();
            cursor = rest;

            let val_len = usize::try_from(zag_i64(&mut cursor)?).ok()?;
            if cursor.len() < val_len {
                return None;
            }
            let (val_bytes, rest) = cursor.split_at(val_len);
            entries.push((key, val_bytes.to_vec()));
            cursor = rest;
        }
    }
    if cursor.len() < AVRO_SYNC_MARKER_LEN {
        return None;
    }
    let (sync_slice, data_blocks) = cursor.split_at(AVRO_SYNC_MARKER_LEN);
    let sync: [u8; AVRO_SYNC_MARKER_LEN] = sync_slice.try_into().ok()?;
    Some((entries, sync, data_blocks))
}

fn encode_avro_container(
    entries: &[(String, Vec<u8>)],
    sync: &[u8; AVRO_SYNC_MARKER_LEN],
    data_blocks: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes_hint(entries, data_blocks.len()));
    out.extend_from_slice(AVRO_OBJ_MAGIC);
    if !entries.is_empty() {
        zig_i64(entries.len() as i64, &mut out);
        for (k, v) in entries {
            zig_i64(k.len() as i64, &mut out);
            out.extend_from_slice(k.as_bytes());
            zig_i64(v.len() as i64, &mut out);
            out.extend_from_slice(v);
        }
    }
    out.push(0);
    out.extend_from_slice(sync);
    out.extend_from_slice(data_blocks);
    out
}

fn bytes_hint(entries: &[(String, Vec<u8>)], data_len: usize) -> usize {
    let meta_len: usize = entries.iter().map(|(k, v)| k.len() + v.len() + 8).sum();
    AVRO_OBJ_MAGIC.len() + meta_len + 8 + AVRO_SYNC_MARKER_LEN + data_len
}

fn rewrite_iceberg_schema_compat_fields(
    val: &mut serde_json::Value,
    ns_ids: &HashSet<i32>,
    uuid_ids: &HashSet<i32>,
) {
    match val {
        serde_json::Value::Object(map) => {
            let field_id = map
                .get("id")
                .and_then(serde_json::Value::as_i64)
                .and_then(|id| i32::try_from(id).ok());
            if let Some(id) = field_id
                && let Some(serde_json::Value::String(ty)) = map.get_mut("type")
            {
                if ns_ids.contains(&id) {
                    if ty == "timestamp_ns" {
                        *ty = "timestamp".to_string();
                    } else if ty == "timestamptz_ns" {
                        *ty = "timestamptz".to_string();
                    }
                } else if uuid_ids.contains(&id) && ty == "uuid" {
                    *ty = "fixed[16]".to_string();
                }
            }
            for child in map.values_mut() {
                rewrite_iceberg_schema_compat_fields(child, ns_ids, uuid_ids);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                rewrite_iceberg_schema_compat_fields(item, ns_ids, uuid_ids);
            }
        }
        _ => {}
    }
}

fn rewrite_avro_schema_compat_logical_types(val: &mut serde_json::Value) {
    match val {
        serde_json::Value::Object(map) => {
            let is_fixed_uuid = map.get("type").and_then(serde_json::Value::as_str)
                == Some("fixed")
                && map.get("logicalType").and_then(serde_json::Value::as_str) == Some("uuid");
            if is_fixed_uuid {
                map.remove("logicalType");
            } else if let Some(serde_json::Value::String(lt)) = map.get_mut("logicalType")
                && (lt == "timestamp-nanos" || lt == "local-timestamp-nanos")
            {
                *lt = "timestamp-micros".to_string();
            }
            for child in map.values_mut() {
                rewrite_avro_schema_compat_logical_types(child);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                rewrite_avro_schema_compat_logical_types(item);
            }
        }
        _ => {}
    }
}

/// Parses an Avro [`Manifest`] byte slice, transparently handling Iceberg manifests whose
/// partition spec projects `timestamp_ns` / `timestamptz_ns` or 16-byte `fixed` `uuid` columns.
pub(crate) fn parse_manifest_avro_compat(bytes: &[u8]) -> Result<Manifest> {
    let first_err = match Manifest::parse_avro(bytes) {
        Ok(manifest) => return Ok(manifest),
        Err(err) => err,
    };

    let Some((mut header_entries, sync, data_blocks)) = parse_avro_container_header(bytes) else {
        return Err(ErrorCode::Internal(format!(
            "parse manifest avro error: {first_err:?}"
        )));
    };
    let meta_map: HashMap<String, Vec<u8>> = header_entries.iter().cloned().collect();
    let Ok(original_metadata) = ManifestMetadata::parse(&meta_map) else {
        return Err(ErrorCode::Internal(format!(
            "parse manifest avro error: {first_err:?}"
        )));
    };
    let Ok(orig_partition_type) = original_metadata
        .partition_spec
        .partition_type(&original_metadata.schema)
    else {
        return Err(ErrorCode::Internal(format!(
            "parse manifest avro error: {first_err:?}"
        )));
    };
    let (avro_partition_type, has_nanos_part, has_uuid_part) =
        normalize_avro_compat_partition_struct_type(&orig_partition_type);
    if !has_nanos_part && !has_uuid_part {
        return Err(ErrorCode::Internal(format!(
            "parse manifest avro error: {first_err:?}"
        )));
    }
    let (json_partition_type, _) = normalize_nanos_partition_struct_type(&orig_partition_type);

    let mut ns_source_ids = HashSet::new();
    let mut uuid_source_ids = HashSet::new();
    for pf in original_metadata.partition_spec.fields() {
        let Some(sf) = original_metadata.schema.field_by_id(pf.source_id) else {
            continue;
        };
        match sf.field_type.as_ref() {
            Type::Primitive(PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs) => {
                ns_source_ids.insert(pf.source_id);
            }
            Type::Primitive(PrimitiveType::Uuid) => {
                uuid_source_ids.insert(pf.source_id);
            }
            _ => {}
        }
    }

    for (key, val) in &mut header_entries {
        if key == "schema" {
            let mut schema_json: serde_json::Value = serde_json::from_slice(val).map_err(|e| {
                ErrorCode::Internal(format!("parse manifest schema json error: {e:?}"))
            })?;
            rewrite_iceberg_schema_compat_fields(
                &mut schema_json,
                &ns_source_ids,
                &uuid_source_ids,
            );
            *val = serde_json::to_vec(&schema_json).map_err(|e| {
                ErrorCode::Internal(format!("encode manifest schema json error: {e:?}"))
            })?;
        } else if key == "avro.schema" {
            let mut avro_json: serde_json::Value = serde_json::from_slice(val).map_err(|e| {
                ErrorCode::Internal(format!("parse manifest avro.schema json error: {e:?}"))
            })?;
            rewrite_avro_schema_compat_logical_types(&mut avro_json);
            *val = serde_json::to_vec(&avro_json).map_err(|e| {
                ErrorCode::Internal(format!("encode manifest avro.schema json error: {e:?}"))
            })?;
        }
    }

    let rewritten_bytes = encode_avro_container(&header_entries, &sync, data_blocks);
    let parsed = Manifest::parse_avro(&rewritten_bytes)
        .map_err(|err| ErrorCode::Internal(format!("parse manifest avro error: {err:?}")))?;
    let spec_id = original_metadata.partition_spec.spec_id();
    let format_version = original_metadata.format_version;
    let (raw_entries, _) = parsed.into_parts();
    let mut restored_entries = Vec::with_capacity(raw_entries.len());
    for entry_ref in raw_entries {
        let mut entry: ManifestEntry = Arc::unwrap_or_clone(entry_ref);
        let touches_compat_bounds = ns_source_ids
            .iter()
            .chain(uuid_source_ids.iter())
            .any(|id| {
                entry.data_file.lower_bounds().contains_key(id)
                    || entry.data_file.upper_bounds().contains_key(id)
            });
        if has_uuid_part || touches_compat_bounds {
            let json = iceberg::spec::serialize_data_file_to_json(
                entry.data_file,
                &avro_partition_type,
                format_version,
            )
            .map_err(|e| {
                ErrorCode::Internal(format!("re-encode compat manifest data_file: {e:?}"))
            })?;
            entry.data_file = iceberg::spec::deserialize_data_file_from_json(
                &json,
                spec_id,
                &json_partition_type,
                &original_metadata.schema,
            )
            .map_err(|e| {
                ErrorCode::Internal(format!("restore compat manifest data_file: {e:?}"))
            })?;
        }
        restored_entries.push(entry);
    }

    Ok(Manifest::new(original_metadata, restored_entries))
}

fn inherit_entry_from_manifest_file(entry: &mut ManifestEntry, manifest_file: &ManifestFile) {
    if entry.snapshot_id.is_none() {
        entry.snapshot_id = Some(manifest_file.added_snapshot_id);
    }
    let inherit_seq = entry.status == ManifestStatus::Added
        || manifest_file.sequence_number == INITIAL_SEQUENCE_NUMBER;
    if entry.sequence_number.is_none() && inherit_seq {
        entry.sequence_number = Some(manifest_file.sequence_number);
    }
    if entry.file_sequence_number.is_none() && inherit_seq {
        entry.file_sequence_number = Some(manifest_file.sequence_number);
    }
}

pub(crate) fn parse_manifest_with_inheritance(
    bytes: &[u8],
    manifest_file: &ManifestFile,
) -> Result<Manifest> {
    let parsed = parse_manifest_avro_compat(bytes)?;
    let (entry_refs, metadata) = parsed.into_parts();
    let entries: Vec<ManifestEntry> = entry_refs
        .into_iter()
        .map(|entry_ref| {
            let mut entry = Arc::unwrap_or_clone(entry_ref);
            inherit_entry_from_manifest_file(&mut entry, manifest_file);
            entry
        })
        .collect();
    Ok(Manifest::new(metadata, entries))
}

async fn read_immutable_iceberg_meta_bytes(
    ice_file_io: &IcebergFileIO,
    location: &str,
) -> Option<Result<Bytes>> {
    let Ok((op, rel_path)) = ice_file_io.get_operator_path(location) else {
        return None;
    };
    if op.info().scheme() == opendal::Scheme::Memory.into_static() {
        return None;
    }
    let kind = CacheKind::of::<kinds::parquet::Meta>();
    let disk = DiskCachedStorage::new(op);
    if !disk.uses_disk(kind, CacheFill::ReadWrite) {
        return None;
    }
    Some(disk.read(kind, rel_path, None, CacheFill::ReadWrite).await)
}

/// Loads and decodes a snapshot's `ManifestList`, reading immutable Avro bytes through
/// [`DiskCachedStorage`] (`__disk_pool:meta`) when enabled.
pub(crate) async fn load_manifest_list_with_io(
    table: &iceberg::table::Table,
    snapshot: &Snapshot,
    ice_file_io: &IcebergFileIO,
) -> Result<ManifestList> {
    let manifest_list_path = snapshot.manifest_list();
    if let Some(read_res) = read_immutable_iceberg_meta_bytes(ice_file_io, manifest_list_path).await
    {
        let bytes = read_res?;
        let format_version = table.metadata().format_version();
        return GlobalQueryRuntime::run("IcebergManifestIO::parse_manifest_list", async move {
            ManifestList::parse_with_version(&bytes, format_version).map_err(|err| {
                ErrorCode::Internal(format!("parse cached manifest list error: {err:?}"))
            })
        })
        .await;
    }

    snapshot
        .load_manifest_list(table.file_io(), table.metadata())
        .await
        .map_err(|err| ErrorCode::Internal(format!("load manifest list error: {err:?}")))
}

/// Loads and decodes a single `ManifestFile`, reading immutable Avro bytes through
/// [`DiskCachedStorage`] (`__disk_pool:meta`) when enabled and running Avro decompression/decode
/// on [`GlobalQueryRuntime`] with full v3 `timestamp_ns` partition support and entry inheritance.
pub(crate) async fn load_manifest_cached(
    ice_file_io: &IcebergFileIO,
    fallback_file_io: &iceberg::io::FileIO,
    manifest_file: &ManifestFile,
) -> Result<Manifest> {
    let bytes =
        match read_immutable_iceberg_meta_bytes(ice_file_io, &manifest_file.manifest_path).await {
            Some(read_res) => read_res?,
            None => fallback_file_io
                .new_input(&manifest_file.manifest_path)
                .map_err(|err| ErrorCode::Internal(format!("open manifest file error: {err:?}")))?
                .read()
                .await
                .map_err(|err| ErrorCode::Internal(format!("read manifest file error: {err:?}")))?,
        };
    let mf = manifest_file.clone();
    GlobalQueryRuntime::run("IcebergManifestIO::parse_manifest", async move {
        parse_manifest_with_inheritance(&bytes, &mf)
    })
    .await
}

#[cfg(test)]
mod tests {
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::DataContentType;
    use iceberg::spec::DataFileBuilder;
    use iceberg::spec::DataFileFormat;
    use iceberg::spec::Datum;
    use iceberg::spec::Literal;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::Schema;
    use iceberg::spec::Struct;
    use iceberg::spec::Transform;
    use iceberg::spec::UNASSIGNED_SEQUENCE_NUMBER;

    use super::*;

    #[tokio::test]
    async fn test_parse_manifest_with_inheritance_round_trips_nanos_and_uuid_partitions() {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::required(2, "ts_ns", Type::Primitive(PrimitiveType::TimestampNs))
                        .into(),
                    NestedField::optional(
                        3,
                        "tstz_ns",
                        Type::Primitive(PrimitiveType::TimestamptzNs),
                    )
                    .into(),
                    NestedField::required(4, "u", Type::Primitive(PrimitiveType::Uuid)).into(),
                ])
                .build()
                .unwrap(),
        );
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(1)
            .add_partition_field("ts_ns", "ts_ns", Transform::Identity)
            .unwrap()
            .add_partition_field("tstz_ns", "tstz_ns", Transform::Identity)
            .unwrap()
            .add_partition_field("u", "u", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();

        let io = FileIOBuilder::new("memory").build().unwrap();
        let manifest_path = "memory:///wh/db/t/metadata/m0.avro";
        let uuid_val = uuid::Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap();
        let ns_a = 1_700_000_000_123_456_789_i64;
        let ns_b = -1_000_000_777_i64;
        let df = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("s3://bucket/data-0.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([
                Some(Literal::long(ns_a)),
                Some(Literal::long(ns_b)),
                Some(Literal::uuid(uuid_val)),
            ]))
            .partition_spec_id(1)
            .record_count(1)
            .file_size_in_bytes(512)
            .lower_bounds(HashMap::from([
                (2, Datum::timestamp_nanos(ns_a)),
                (3, Datum::timestamptz_nanos(ns_b)),
                (4, Datum::uuid(uuid_val)),
            ]))
            .upper_bounds(HashMap::from([
                (2, Datum::timestamp_nanos(ns_a)),
                (3, Datum::timestamptz_nanos(ns_b)),
                (4, Datum::uuid(uuid_val)),
            ]))
            .build()
            .unwrap();
        let mut writer = CompatManifestWriter::try_new(
            &io,
            manifest_path.to_string(),
            42,
            FormatVersion::V3,
            schema.clone(),
            spec.clone(),
            ManifestContentType::Data,
        )
        .unwrap();
        writer.add_file(df, UNASSIGNED_SEQUENCE_NUMBER).unwrap();
        let mut mf = writer.write_manifest_file().await.unwrap();
        mf.sequence_number = 9;
        mf.min_sequence_number = 9;

        let raw_bytes = io.new_input(manifest_path).unwrap().read().await.unwrap();
        assert_eq!(mf.manifest_length, raw_bytes.len() as i64);
        let (hdr, _, _) = parse_avro_container_header(&raw_bytes).unwrap();
        let avro_schema_str = hdr
            .iter()
            .find(|(k, _)| k == "avro.schema")
            .map(|(_, v)| std::str::from_utf8(v).unwrap())
            .unwrap();
        assert!(
            avro_schema_str.contains(r#""logicalType":"uuid""#),
            "expected Iceberg uuid logicalType on fixed(16) partition field: {avro_schema_str}"
        );
        assert!(
            Manifest::parse_avro(&raw_bytes).is_err(),
            "upstream Manifest::parse_avro rejects timestamp_ns and fixed(16) uuid identity partition literals"
        );

        let decoded = parse_manifest_with_inheritance(&raw_bytes, &mf).unwrap();
        assert_eq!(decoded.metadata().schema.as_ref(), schema.as_ref());
        assert_eq!(decoded.metadata().partition_spec, spec);
        assert_eq!(decoded.entries().len(), 1);
        let got = &decoded.entries()[0];
        assert_eq!(got.snapshot_id(), Some(42));
        assert_eq!(got.sequence_number(), Some(9));
        assert_eq!(got.file_sequence_number, Some(9));
        assert_eq!(
            got.data_file().partition(),
            &Struct::from_iter([
                Some(Literal::long(ns_a)),
                Some(Literal::long(ns_b)),
                Some(Literal::uuid(uuid_val)),
            ])
        );
        assert_eq!(
            got.data_file().lower_bounds().get(&2),
            Some(&Datum::timestamp_nanos(ns_a))
        );
        assert_eq!(
            got.data_file().upper_bounds().get(&3),
            Some(&Datum::timestamptz_nanos(ns_b))
        );
        assert_eq!(
            got.data_file().lower_bounds().get(&4),
            Some(&Datum::uuid(uuid_val))
        );

        assert!(parse_manifest_avro_compat(b"corrupted-avro").is_err());
    }
}
