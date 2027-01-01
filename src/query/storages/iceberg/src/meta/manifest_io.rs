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

use bytes::Bytes;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_storage::OperatorRegistry;
use databend_storages_common_cache::CacheFill;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::kinds;
use iceberg::spec::Manifest;
use iceberg::spec::ManifestFile;
use iceberg::spec::ManifestList;
use iceberg::spec::Snapshot;

use crate::io::IcebergFileIO;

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
/// [`DiskCachedStorage`] (`__disk_pool:meta`) when enabled.
pub(crate) async fn load_manifest_cached(
    ice_file_io: &IcebergFileIO,
    fallback_file_io: &iceberg::io::FileIO,
    manifest_file: &ManifestFile,
) -> Result<Manifest> {
    if let Some(read_res) =
        read_immutable_iceberg_meta_bytes(ice_file_io, &manifest_file.manifest_path).await
    {
        let bytes = read_res?;
        return GlobalQueryRuntime::run("IcebergManifestIO::parse_manifest", async move {
            Manifest::parse_avro(&bytes)
                .map_err(|err| ErrorCode::Internal(format!("parse cached manifest error: {err:?}")))
        })
        .await;
    }

    manifest_file
        .load_manifest(fallback_file_io)
        .await
        .map_err(|err| ErrorCode::Internal(format!("load manifest file error: {err:?}")))
}
