// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Logs from this module will show up as "[FUSE-VACUUM2] ...".
databend_common_tracing::register_module_tag!("[FUSE-VACUUM2]");

use std::collections::HashSet;
use std::sync::Arc;

use chrono::DateTime;
use chrono::Utc;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::FuseCaches;
use databend_common_storages_fuse::io::TableFiles;
use databend_common_storages_fuse::operations::is_gc_candidate_segment_block;
use databend_storages_common_index::ExternalFile;
use databend_storages_common_table_meta::meta::VACUUM2_OBJECT_KEY_PREFIX;
use databend_storages_common_table_meta::meta::try_extract_uuid_v7_timestamp_from_path;
use futures_util::TryStreamExt;
use log::warn;
use opendal::Operator;

const DELETE_CHUNK_SIZE: usize = 1000;

/// UUID v7 object names encode millisecond precision; floor `gc_root_timestamp` to the
/// same millisecond boundary as `FuseTable::vacuum2_until_prefix` so objects written later
/// within the same millisecond are never treated as older than `gc_root`.
fn uuid_v7_cutoff(gc_root_timestamp: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(gc_root_timestamp.timestamp_millis())
        .unwrap_or(gc_root_timestamp)
}

enum ListingMode {
    Recursive,
    FlatUntil { list_prefix: String, until: String },
}

enum Eligibility {
    /// Only `h`-prefixed UUID-v7 objects older than `uuid_cutoff`.
    UuidV7Only,
    /// `h`-prefixed objects use UUID-v7; non-`h` legacy objects fall back to mtime.
    UuidV7OrLegacyMtime(DateTime<Utc>),
    /// Legacy non-UUID-v7 objects checked by mtime.
    LegacyMtime(DateTime<Utc>),
    /// UUID-v7 older than `uuid_cutoff` AND mtime older than `gc_root_meta_ts`.
    UuidV7AndMtime(DateTime<Utc>),
}

struct DerivedSweep<'a> {
    label: &'a str,
    prefix: &'a str,
    listing: ListingMode,
    eligibility: Eligibility,
    protected_locations: &'a HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
    key_mapper: fn(&str) -> Option<&str>,
    evict_cache: Option<fn(&str)>,
}

fn identity_key(path: &str) -> Option<&str> {
    Some(path)
}

async fn flush_pending(
    file_remover: &TableFiles,
    pending: &mut Vec<String>,
    evict_cache: Option<fn(&str)>,
    removed: &mut usize,
) -> Result<()> {
    if pending.is_empty() {
        return Ok(());
    }
    if let Some(evict) = evict_cache {
        for path in pending.iter() {
            evict(path);
        }
    }
    file_remover.remove_file_in_batch(pending).await?;
    *removed += pending.len();
    pending.clear();
    Ok(())
}

async fn sweep_derived_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    sweep: DerivedSweep<'_>,
) -> Result<usize> {
    let file_remover = TableFiles::create(Arc::clone(ctx), operator.clone());
    let uuid_cutoff = uuid_v7_cutoff(sweep.gc_root_timestamp);
    let mut lister = match &sweep.listing {
        ListingMode::Recursive => operator.lister_with(sweep.prefix).recursive(true).await?,
        ListingMode::FlatUntil { list_prefix, .. } => match operator.lister(list_prefix).await {
            Ok(lister) => lister,
            Err(err) if err.kind() == opendal::ErrorKind::NotFound => return Ok(0),
            Err(err) => return Err(err.into()),
        },
    };
    let mut pending = Vec::with_capacity(DELETE_CHUNK_SIZE);
    let mut removed = 0;

    while let Some(entry) = lister.try_next().await? {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context(format!(
                "aborted while scanning {} under {}",
                sweep.label, sweep.prefix
            )));
        }
        let path = entry.path();
        if let ListingMode::FlatUntil { list_prefix, until } = &sweep.listing {
            if path >= until.as_str() {
                break;
            }
            if !path.starts_with(list_prefix.as_str()) {
                continue;
            }
        }
        if entry.metadata().is_dir() {
            continue;
        }
        let Some(key) = (sweep.key_mapper)(path) else {
            warn!(
                "skip {} with unrecognised naming during vacuum: path={path}",
                sweep.label
            );
            continue;
        };
        if sweep.protected_locations.contains(key) {
            continue;
        }

        let check_uuid = |target: &str| match try_extract_uuid_v7_timestamp_from_path(target) {
            Ok(Some(timestamp)) => timestamp < uuid_cutoff,
            Ok(None) => false,
            Err(error) => {
                warn!(
                    "skip {} with unparsable UUID during vacuum: path={path}, error={error}",
                    sweep.label
                );
                false
            }
        };
        let has_h_prefix = || {
            key.rsplit('/')
                .next()
                .is_some_and(|name| name.starts_with(VACUUM2_OBJECT_KEY_PREFIX))
        };

        let eligible = match sweep.eligibility {
            Eligibility::UuidV7Only => has_h_prefix() && check_uuid(key),
            Eligibility::UuidV7OrLegacyMtime(meta_ts) => {
                if has_h_prefix() {
                    check_uuid(key)
                } else {
                    is_gc_candidate_segment_block(&entry, operator, meta_ts).await?
                }
            }
            Eligibility::LegacyMtime(meta_ts) => {
                is_gc_candidate_segment_block(&entry, operator, meta_ts).await?
            }
            Eligibility::UuidV7AndMtime(meta_ts) => {
                check_uuid(key) && is_gc_candidate_segment_block(&entry, operator, meta_ts).await?
            }
        };
        if !eligible {
            continue;
        }

        pending.push(path.to_string());
        if pending.len() == DELETE_CHUNK_SIZE {
            flush_pending(&file_remover, &mut pending, sweep.evict_cache, &mut removed).await?;
        }
    }

    flush_pending(&file_remover, &mut pending, sweep.evict_cache, &mut removed).await?;
    Ok(removed)
}

/// Index history is independent of the table snapshot retention policy.
pub(super) async fn vacuum_secondary_index(
    table: &FuseTable,
    ctx: &Arc<dyn TableContext>,
    version: &str,
) -> Result<()> {
    let cutoff = Utc::now() - databend_common_meta_app::schema::secondary_index::HISTORY_RETENTION;
    let Some((prefix, protected)) =
        databend_common_storages_fuse::secondary_index::protected_secondary_index_files(
            ctx, table, version, cutoff,
        )
        .await?
    else {
        return Ok(());
    };
    sweep_derived_objects(&table.get_operator(), ctx, DerivedSweep {
        label: "SECONDARY index",
        prefix: &prefix,
        listing: ListingMode::Recursive,
        eligibility: Eligibility::UuidV7Only,
        protected_locations: &protected,
        gc_root_timestamp: cutoff,
        key_mapper: identity_key,
        evict_cache: None,
    })
    .await?;
    Ok(())
}

/// Removes user dictionary objects under `prefix` that no current index definition references.
pub(super) async fn purge_inverted_index_dict_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
) -> Result<usize> {
    sweep_derived_objects(operator, ctx, DerivedSweep {
        label: "inverted-index user dictionaries",
        prefix,
        listing: ListingMode::Recursive,
        eligibility: Eligibility::UuidV7Only,
        protected_locations,
        gc_root_timestamp,
        key_mapper: identity_key,
        evict_cache: None,
    })
    .await
}

/// Removes vector index files under `prefix` not referenced by protected blocks.
pub(super) async fn purge_vector_index_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    legacy: bool,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
    gc_root_meta_ts: DateTime<Utc>,
) -> Result<usize> {
    sweep_derived_objects(operator, ctx, DerivedSweep {
        label: "vector-index objects",
        prefix,
        listing: ListingMode::Recursive,
        eligibility: if legacy {
            Eligibility::LegacyMtime(gc_root_meta_ts)
        } else {
            Eligibility::UuidV7AndMtime(gc_root_meta_ts)
        },
        protected_locations,
        gc_root_timestamp,
        key_mapper: identity_key,
        evict_cache: Some(|p| {
            FuseCaches::instance().index_metas.vector.evict(p);
        }),
    })
    .await
}

/// Removes spatial index files under `prefix` not referenced by protected blocks.
pub(super) async fn purge_spatial_index_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
    gc_root_meta_ts: DateTime<Utc>,
) -> Result<usize> {
    sweep_derived_objects(operator, ctx, DerivedSweep {
        label: "spatial-index objects",
        prefix,
        listing: ListingMode::FlatUntil {
            list_prefix: prefix.to_string(),
            until: FuseTable::vacuum2_until_prefix(prefix, gc_root_timestamp),
        },
        eligibility: Eligibility::UuidV7OrLegacyMtime(gc_root_meta_ts),
        protected_locations,
        gc_root_timestamp,
        key_mapper: identity_key,
        evict_cache: Some(|p| {
            FuseCaches::instance().index_metas.spatial.evict(p);
        }),
    })
    .await
}

/// Removes refreshed ngram bloom index files (`h{uuid_v7}_v{N}.parquet`) not referenced by
/// any protected block. Files without the `h` prefix belong to their block and are removed with it.
pub(super) async fn purge_refreshed_bloom_index_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
) -> Result<usize> {
    sweep_derived_objects(operator, ctx, DerivedSweep {
        label: "refreshed bloom indexes",
        prefix,
        listing: ListingMode::FlatUntil {
            list_prefix: format!("{prefix}{VACUUM2_OBJECT_KEY_PREFIX}"),
            until: FuseTable::vacuum2_until_prefix(prefix, gc_root_timestamp),
        },
        eligibility: Eligibility::UuidV7Only,
        protected_locations,
        gc_root_timestamp,
        key_mapper: identity_key,
        evict_cache: Some(|p| {
            FuseCaches::instance().index_metas.bloom.evict(p);
        }),
    })
    .await
}

/// Removes virtual-column sidecar files under `_vb_v2/` not referenced by protected blocks.
pub(super) async fn purge_virtual_column_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
    gc_root_meta_ts: DateTime<Utc>,
) -> Result<usize> {
    sweep_derived_objects(operator, ctx, DerivedSweep {
        label: "virtual-column objects",
        prefix,
        listing: ListingMode::FlatUntil {
            list_prefix: prefix.to_string(),
            until: FuseTable::vacuum2_until_prefix(prefix, gc_root_timestamp),
        },
        eligibility: Eligibility::UuidV7OrLegacyMtime(gc_root_meta_ts),
        protected_locations,
        gc_root_timestamp,
        key_mapper: identity_key,
        evict_cache: Some(|p| {
            FuseCaches::instance().index_metas.virtual_column.evict(p);
        }),
    })
    .await
}

/// Removes inverted-index V2 bundle objects (`<bundle>`, `<bundle>.idx`, `<bundle>.pos`) not
/// referenced by any protected block.
pub(super) async fn purge_inverted_index_v2_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
    gc_root_meta_ts: DateTime<Utc>,
) -> Result<usize> {
    sweep_derived_objects(operator, ctx, DerivedSweep {
        label: "inverted-index V2 objects",
        prefix,
        listing: ListingMode::Recursive,
        eligibility: Eligibility::UuidV7AndMtime(gc_root_meta_ts),
        protected_locations,
        gc_root_timestamp,
        key_mapper: ExternalFile::bundle_location,
        evict_cache: None,
    })
    .await
}
