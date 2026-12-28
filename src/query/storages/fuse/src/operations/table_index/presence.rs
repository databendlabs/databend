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

//! Adaptive object-existence verifier for manifest-tracked secondary index files.
//!
//! Switches hot directory prefixes from individual `stat` calls to a bounded paginated `LIST`
//! once `PREFIX_LIST_THRESHOLD` objects in that directory need verification.

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream::iter;
use opendal::ErrorKind;
use opendal::Operator;

const PREFIX_LIST_THRESHOLD: usize = 128;

/// An index object recorded in `BlockMeta` whose existence and byte length must match on storage.
#[derive(Clone, Debug)]
pub(crate) struct ObjectCheck {
    pub path: String,
    pub expected_size: u64,
    /// Optional directory component (e.g. `_i_i_v2`, `_i_v_v2`) eligible for batch prefix `LIST`.
    pub list_dir_marker: Option<&'static str>,
}

pub(crate) struct IndexPresence {
    operator: Operator,
    ctx: Option<Arc<dyn TableContext>>,
    /// Cached `prefix -> Some({ path -> size })` (`0` means LIST omitted size and falls back to
    /// `stat`), or `None` when the prefix exceeded `max_list_entries` and stays on targeted `stat`.
    listed: HashMap<String, Option<HashMap<String, u64>>>,
    /// Immutable index objects already verified via `stat` during earlier rounds (`path -> size`).
    verified: HashMap<String, u64>,
    seen: HashMap<String, usize>,
    threshold: usize,
    max_list_entries: usize,
}

impl IndexPresence {
    pub(crate) fn new(
        operator: Operator,
        ctx: Option<Arc<dyn TableContext>>,
        max_list_entries: usize,
    ) -> Self {
        Self {
            operator,
            ctx,
            listed: HashMap::new(),
            verified: HashMap::new(),
            seen: HashMap::new(),
            threshold: PREFIX_LIST_THRESHOLD,
            max_list_entries,
        }
    }

    pub(crate) fn rebind(
        &mut self,
        operator: Operator,
        ctx: Option<Arc<dyn TableContext>>,
        max_list_entries: usize,
    ) {
        self.operator = operator;
        self.ctx = ctx;
        if max_list_entries > self.max_list_entries {
            self.max_list_entries = max_list_entries;
            self.listed.clear();
        } else {
            // Directory listings can miss index objects written by the round that just committed;
            // drop cached entry maps while preserving over-cap `None` prefixes and positive `stat`
            // verifications across rounds.
            self.listed.retain(|_, entries| entries.is_none());
        }
        self.seen.clear();
    }

    pub(crate) fn threshold(&self) -> usize {
        self.threshold
    }

    #[cfg(test)]
    fn listed_count(&self) -> usize {
        self.listed.values().filter(|v| v.is_some()).count()
    }

    pub(crate) async fn find_missing(
        &mut self,
        checks: &[(usize, u16, ObjectCheck)],
        concurrency: usize,
        eager: bool,
    ) -> Result<Vec<(usize, u16)>> {
        let mut pending: HashMap<&str, usize> = HashMap::new();
        for (_, _, check) in checks {
            let trimmed = check.path.trim_start_matches('/');
            if !self.verified.contains_key(trimmed)
                && let Some(prefix) = listable_prefix(&check.path, check.list_dir_marker)
                && !self.listed.contains_key(prefix)
            {
                *pending.entry(prefix).or_insert(0) += 1;
            }
        }
        let mut to_list: Vec<String> = pending
            .into_iter()
            .filter(|(prefix, count)| {
                let prior = self.seen.get(*prefix).copied().unwrap_or(0);
                prior + usize::from(eager) * count >= self.threshold
            })
            .map(|(prefix, _)| prefix.to_string())
            .collect();
        to_list.sort_unstable();
        for prefix in to_list {
            let entries = list_prefix_sizes(
                &self.operator,
                &prefix,
                self.ctx.as_ref(),
                self.max_list_entries,
            )
            .await?;
            self.listed.insert(prefix, entries);
        }

        let mut missing = Vec::new();
        let mut stat_jobs = Vec::new();
        for (slot, spec_idx, check) in checks {
            let trimmed = check.path.trim_start_matches('/');
            if let Some(&verified_size) = self.verified.get(trimmed) {
                if verified_size != check.expected_size {
                    missing.push((*slot, *spec_idx));
                }
                continue;
            }
            if let Some(prefix) = listable_prefix(&check.path, check.list_dir_marker) {
                match self.listed.get(prefix) {
                    Some(Some(entries)) => match entries.get(trimmed).copied() {
                        None => {
                            missing.push((*slot, *spec_idx));
                            continue;
                        }
                        Some(size) if size > 0 => {
                            if size == check.expected_size {
                                self.verified.insert(trimmed.to_string(), size);
                            } else {
                                missing.push((*slot, *spec_idx));
                            }
                            continue;
                        }
                        Some(_) => {}
                    },
                    Some(None) => {}
                    None => {
                        *self.seen.entry(prefix.to_string()).or_insert(0) += 1;
                    }
                }
            }
            stat_jobs.push((*slot, *spec_idx, check.path.clone(), check.expected_size));
        }

        if !stat_jobs.is_empty() {
            let operator = self.operator.clone();
            let results = iter(stat_jobs)
                .map(|(slot, spec_idx, path, expected_size)| {
                    let operator = operator.clone();
                    async move {
                        let present = index_file_present(&operator, &path, expected_size).await?;
                        Ok::<_, ErrorCode>((slot, spec_idx, path, expected_size, present))
                    }
                })
                .buffered(concurrency)
                .try_collect::<Vec<_>>()
                .await?;
            for (slot, spec_idx, path, expected_size, present) in results {
                if present {
                    self.verified
                        .insert(path.trim_start_matches('/').to_string(), expected_size);
                } else {
                    missing.push((slot, spec_idx));
                }
            }
        }
        Ok(missing)
    }
}

fn listable_prefix<'a>(path: &'a str, marker: Option<&str>) -> Option<&'a str> {
    let marker = marker?;
    let prefix = &path[..=path.rfind('/')?];
    prefix.split('/').any(|seg| seg == marker).then_some(prefix)
}

async fn list_prefix_sizes(
    operator: &Operator,
    prefix: &str,
    ctx: Option<&Arc<dyn TableContext>>,
    max_entries: usize,
) -> Result<Option<HashMap<String, u64>>> {
    let mut lister = match operator.lister_with(prefix).await {
        Ok(lister) => lister,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Some(HashMap::new())),
        Err(error) => return Err(error.into()),
    };
    let mut sizes = HashMap::new();
    let mut seen = 0usize;
    while let Some(entry) = lister.try_next().await? {
        seen += 1;
        if seen.is_multiple_of(1000)
            && let Some(ctx) = ctx
        {
            ctx.check_aborting()
                .map_err(|e| e.with_context("planning table index refresh"))?;
        }
        if !entry.metadata().is_dir() {
            if sizes.len() >= max_entries {
                return Ok(None);
            }
            sizes.insert(
                entry.path().trim_start_matches('/').to_string(),
                entry.metadata().content_length(),
            );
        }
    }
    Ok(Some(sizes))
}

async fn index_file_present(operator: &Operator, path: &str, expected_size: u64) -> Result<bool> {
    match operator.stat(path).await {
        Ok(stat) => Ok(stat.content_length() == expected_size),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use chrono::Duration;
    use databend_common_exception::Result;
    use databend_storages_common_table_meta::meta::TableMetaTimestamps;
    use opendal::Operator;
    use opendal::services::Memory;

    use super::*;
    use crate::FUSE_TBL_INVERTED_INDEX_PREFIX_V2;
    use crate::FUSE_TBL_VECTOR_INDEX_PREFIX_V2;
    use crate::io::TableMetaLocationGenerator;

    fn inv_check(path: String, expected_size: u64) -> ObjectCheck {
        ObjectCheck {
            path,
            expected_size,
            list_dir_marker: Some(FUSE_TBL_INVERTED_INDEX_PREFIX_V2),
        }
    }

    #[tokio::test]
    async fn test_presence_checker_switches_to_prefix_list_and_handles_clones() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ts = TableMetaTimestamps::new(None, Duration::zero());
        let owner = TableMetaLocationGenerator::new("1/42".to_string());
        let clone_src = TableMetaLocationGenerator::new("1/7".to_string());

        let (p1_a, p1_b, p1_c, p1_missing) = (
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
        );
        let p2_a = clone_src.gen_inverted_index_v2_location("v1", ts);
        operator.write(&p1_a, vec![1, 2, 3]).await?;
        operator.write(&p1_b, vec![1, 2, 3, 4]).await?;
        operator.write(&p1_c, vec![9]).await?;
        operator.write(&p2_a, vec![7, 8]).await?;

        let mut presence = IndexPresence::new(operator.clone(), None, 100);
        presence.threshold = 3;
        let m1 = presence
            .find_missing(
                &[
                    (0, 0, inv_check(p1_a.clone(), 3)),
                    (1, 0, inv_check(p1_b.clone(), 99)),
                ],
                4,
                false,
            )
            .await?;
        assert_eq!(m1, vec![(1, 0)]);
        assert_eq!(presence.listed_count(), 0);

        let m2 = presence
            .find_missing(
                &[
                    (0, 0, inv_check(p1_a, 3)),
                    (1, 0, inv_check(p1_b, 4)),
                    (2, 0, inv_check(p1_c, 1)),
                    (3, 0, inv_check(p1_missing, 1)),
                    (4, 0, inv_check(p2_a, 2)),
                ],
                4,
                true,
            )
            .await?;
        assert_eq!(m2, vec![(3, 0)]);
        assert_eq!(presence.listed_count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_presence_checker_bounds_oversized_prefix_list_and_falls_back_to_stat()
    -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ts = TableMetaTimestamps::new(None, Duration::zero());
        let src = TableMetaLocationGenerator::new("1/7".to_string());

        let mut paths = Vec::new();
        for _ in 0..6 {
            let p = src.gen_inverted_index_v2_location("v1", ts);
            operator.write(&p, vec![1, 2]).await?;
            paths.push(p);
        }
        let absent = src.gen_inverted_index_v2_location("v1", ts);

        let mut presence = IndexPresence::new(operator, None, 4);
        presence.threshold = 2;
        let missing = presence
            .find_missing(
                &[
                    (0, 0, inv_check(paths[0].clone(), 2)),
                    (1, 0, inv_check(paths[1].clone(), 99)),
                    (2, 0, inv_check(absent, 2)),
                ],
                4,
                true,
            )
            .await?;
        assert_eq!(missing, vec![(1, 0), (2, 0)]);
        assert_eq!(presence.listed_count(), 0);
        assert_eq!(presence.listed.get("1/7/_i_i_v2/v1/"), Some(&None));
        Ok(())
    }

    #[test]
    fn test_listable_prefix_extracts_version_directories() {
        let ts = TableMetaTimestamps::new(None, Duration::zero());
        let loc_gen = TableMetaLocationGenerator::new("1/42".to_string());
        let inv = loc_gen.gen_inverted_index_v2_location("v1", ts);
        let (vec, _) = loc_gen.gen_vector_index_v2_location("v2", ts);
        let ((blk, _), _) = loc_gen.gen_block_location(ts);

        assert_eq!(
            listable_prefix(&inv, Some(FUSE_TBL_INVERTED_INDEX_PREFIX_V2)),
            Some("1/42/_i_i_v2/v1/")
        );
        assert_eq!(
            listable_prefix(&vec, Some(FUSE_TBL_VECTOR_INDEX_PREFIX_V2)),
            Some("1/42/_i_v_v2/v2/")
        );
        assert_eq!(
            listable_prefix("bundle", Some(FUSE_TBL_INVERTED_INDEX_PREFIX_V2)),
            None
        );
        assert_eq!(
            listable_prefix(&blk, Some(FUSE_TBL_INVERTED_INDEX_PREFIX_V2)),
            None
        );
    }

    #[tokio::test]
    async fn test_rebind_clears_stale_prefix_list_while_keeping_stat_verified_objects() -> Result<()>
    {
        let operator = Operator::new(Memory::default())?.finish();
        let ts = TableMetaTimestamps::new(None, Duration::zero());
        let owner = TableMetaLocationGenerator::new("1/99".to_string());

        let (p_stat, p1, p2, p3, p_round1_new) = (
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
        );
        operator.write(&p_stat, vec![1, 2, 3]).await?;
        operator.write(&p1, vec![4, 5]).await?;
        operator.write(&p2, vec![6, 7]).await?;
        operator.write(&p3, vec![8, 9]).await?;

        let mut presence = IndexPresence::new(operator.clone(), None, 100);
        presence.threshold = 2;
        // Non-eager check below threshold verifies `p_stat` via `stat` and records it in `verified`.
        assert!(
            presence
                .find_missing(&[(0, 0, inv_check(p_stat.clone(), 3))], 4, false)
                .await?
                .is_empty()
        );
        assert_eq!(presence.verified.len(), 1);

        // Eager batch triggers directory LIST before `p_round1_new` exists.
        assert!(
            presence
                .find_missing(
                    &[
                        (0, 0, inv_check(p1.clone(), 2)),
                        (1, 0, inv_check(p2.clone(), 2)),
                    ],
                    4,
                    true,
                )
                .await?
                .is_empty()
        );
        assert_eq!(presence.listed_count(), 1);
        assert_eq!(presence.verified.len(), 3);

        // Round 1 commits `p_round1_new` under the same `_i_i_v2/v1/` directory. Delete `p_stat`
        // from storage to prove `rebind` retains `verified` without re-STATing `p_stat`, while
        // clearing stale `listed` so `[p3, p_round1_new]` triggers a fresh LIST and finds `p_round1_new`.
        operator.delete(&p_stat).await?;
        operator.write(&p_round1_new, vec![8, 9, 10, 11]).await?;
        presence.rebind(operator.clone(), None, 100);
        assert_eq!(presence.listed_count(), 0);
        assert_eq!(presence.verified.len(), 3);
        assert!(
            presence
                .find_missing(
                    &[
                        (0, 0, inv_check(p_stat, 3)),
                        (1, 0, inv_check(p1, 2)),
                        (2, 0, inv_check(p3, 2)),
                        (3, 0, inv_check(p_round1_new, 4)),
                    ],
                    4,
                    true,
                )
                .await?
                .is_empty()
        );
        assert_eq!(presence.listed_count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_rebind_preserves_oversized_prefix_stat_fallback() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ts = TableMetaTimestamps::new(None, Duration::zero());
        let owner = TableMetaLocationGenerator::new("1/100".to_string());

        let (o1, o2, o3, o4) = (
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
        );
        for p in [&o1, &o2, &o3, &o4] {
            operator.write(p, vec![1, 2]).await?;
        }

        let mut presence = IndexPresence::new(operator.clone(), None, 2);
        presence.threshold = 2;
        assert!(
            presence
                .find_missing(
                    &[(0, 0, inv_check(o1, 2)), (1, 0, inv_check(o2, 2))],
                    4,
                    true,
                )
                .await?
                .is_empty()
        );
        assert_eq!(presence.listed.get("1/100/_i_i_v2/v1/"), Some(&None));

        // Equal or lower `max_list_entries` keeps the over-cap `None` fallback decision across
        // rounds so subsequent rounds do not repeat capped directory traversals.
        presence.rebind(operator.clone(), None, 2);
        assert_eq!(presence.listed.get("1/100/_i_i_v2/v1/"), Some(&None));
        assert!(
            presence
                .find_missing(
                    &[(0, 0, inv_check(o3, 2)), (1, 0, inv_check(o4, 2))],
                    4,
                    true,
                )
                .await?
                .is_empty()
        );

        // Raising `max_list_entries` clears the previous over-cap marker.
        presence.rebind(operator, None, 10);
        assert!(presence.listed.is_empty());
        Ok(())
    }
}
