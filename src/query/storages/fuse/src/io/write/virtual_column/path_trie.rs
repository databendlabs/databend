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

//! Arena-backed JSON object path trie and zero-copy raw JSONB binary walker
//! shared by [`super::JsonPathStatisticsBuilder`] and [`super::VirtualColumnBuilder`].
//!
//! Reuses wire-format constants, header/JEntry decoders, and container validators
//! from [`databend_common_expression::types::jsonb_codec`].

use ahash::AHashMap;
use databend_common_expression::types::jsonb_codec;
use jsonb::keypath::KeyPath;
use jsonb::keypath::OwnedKeyPath;
use jsonb::keypath::OwnedKeyPaths;

pub(super) const ROOT_NODE_ID: u32 = 0;

#[derive(Clone, Debug, Default)]
struct TrieNode {
    parent: u32,
    key: Box<str>,
    children: AHashMap<Box<str>, u32>,
    path_id: Option<u32>,
}

/// Tree of JSON object field paths for a single Variant column.
///
/// Lookups take `&str` slices borrowed directly from the raw JSONB buffer via
/// `Borrow<str>` on `Box<str>`, so steady-state lookups perform zero allocations.
#[derive(Clone, Debug)]
pub(super) struct JsonbPathTrie {
    nodes: Vec<TrieNode>,
    path_nodes: Vec<u32>,
}

impl Default for JsonbPathTrie {
    fn default() -> Self {
        Self::with_capacity(32)
    }
}

impl JsonbPathTrie {
    pub(super) fn with_capacity(expected_paths: usize) -> Self {
        let mut nodes = Vec::with_capacity(expected_paths.saturating_add(1));
        nodes.push(TrieNode::default());
        Self {
            nodes,
            path_nodes: Vec::with_capacity(expected_paths),
        }
    }

    pub(super) fn clear(&mut self) {
        self.nodes.truncate(1);
        self.nodes[0].children.clear();
        self.nodes[0].path_id = None;
        self.path_nodes.clear();
    }

    #[inline]
    pub(super) fn num_paths(&self) -> usize {
        self.path_nodes.len()
    }

    #[inline]
    pub(super) fn find_child(&self, parent: u32, key: &str) -> Option<u32> {
        self.nodes[parent as usize].children.get(key).copied()
    }

    #[inline]
    pub(super) fn get_or_insert_child(&mut self, parent: u32, key: &str) -> u32 {
        if let Some(id) = self.find_child(parent, key) {
            return id;
        }
        let new_id = self.nodes.len() as u32;
        let owned_key: Box<str> = key.into();
        self.nodes[parent as usize]
            .children
            .insert(owned_key.clone(), new_id);
        self.nodes.push(TrieNode {
            parent,
            key: owned_key,
            children: AHashMap::new(),
            path_id: None,
        });
        new_id
    }

    #[inline]
    pub(super) fn path_id(&self, node_id: u32) -> Option<u32> {
        self.nodes[node_id as usize].path_id
    }

    #[inline]
    pub(super) fn ensure_path_id(&mut self, node_id: u32) -> u32 {
        if let Some(id) = self.nodes[node_id as usize].path_id {
            return id;
        }
        let id = self.path_nodes.len() as u32;
        self.path_nodes.push(node_id);
        self.nodes[node_id as usize].path_id = Some(id);
        id
    }

    pub(super) fn ensure_key_paths(&mut self, key_paths: &[KeyPath<'_>]) -> Option<u32> {
        if key_paths.is_empty() {
            return None;
        }
        let mut node = ROOT_NODE_ID;
        for kp in key_paths {
            node = match kp {
                KeyPath::Name(name) | KeyPath::QuotedName(name) => {
                    self.get_or_insert_child(node, name.as_ref())
                }
                KeyPath::Index(idx) => self.get_or_insert_child(node, &idx.to_string()),
            };
        }
        Some(self.ensure_path_id(node))
    }

    pub(super) fn find_key_paths(&self, key_paths: &[KeyPath<'_>]) -> Option<u32> {
        if key_paths.is_empty() {
            return None;
        }
        let mut node = ROOT_NODE_ID;
        for kp in key_paths {
            node = match kp {
                KeyPath::Name(name) | KeyPath::QuotedName(name) => {
                    self.find_child(node, name.as_ref())?
                }
                KeyPath::Index(idx) => self.find_child(node, &idx.to_string())?,
            };
        }
        self.path_id(node)
    }

    pub(super) fn owned_key_paths(&self, path_id: u32) -> OwnedKeyPaths {
        let mut chain = Vec::with_capacity(4);
        let mut curr = self.path_nodes[path_id as usize];
        while curr != ROOT_NODE_ID {
            chain.push(curr);
            curr = self.nodes[curr as usize].parent;
        }
        let paths = chain
            .into_iter()
            .rev()
            .map(|id| OwnedKeyPath::Name(self.nodes[id as usize].key.to_string()))
            .collect();
        OwnedKeyPaths { paths }
    }

    pub(super) fn canonical_path(&self, path_id: u32) -> String {
        self.owned_key_paths(path_id).to_canonical_path()
    }
}

/// Validated zero-copy leaf slice inside a walked `row_bytes` JSONB document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RawJsonbSlice {
    pub(super) jentry_tag: u32,
    pub(super) rel_offset: usize,
    pub(super) len: usize,
}

#[inline]
fn read_jentry(data: &[u8], offset: usize) -> Result<(u32, usize), ()> {
    jsonb_codec::read_be_u32(data, offset)
        .and_then(jsonb_codec::decode_jentry)
        .ok_or(())
}

#[inline]
fn validate_scalar_entry(type_code: u32, payload: &[u8]) -> Result<(), ()> {
    let valid = match type_code {
        jsonb_codec::NULL_JENTRY | jsonb_codec::TRUE_JENTRY | jsonb_codec::FALSE_JENTRY => true,
        jsonb_codec::STRING_TAG => jsonb_codec::validate_utf8(payload),
        jsonb_codec::NUMBER_TAG => jsonb_codec::validate_number(payload),
        jsonb_codec::EXTENSION_TAG => jsonb_codec::validate_extension(payload),
        _ => false,
    };
    if valid { Ok(()) } else { Err(()) }
}

#[inline]
fn validate_scalar_container(raw: &[u8], depth: usize) -> Result<(u32, usize), ()> {
    jsonb_codec::enter_depth(depth).map_err(|_| ())?;
    let (inner_type, inner_len) = read_jentry(raw, 4)?;
    if inner_type == jsonb_codec::CONTAINER_TAG {
        return Err(());
    }
    let inner_end = 8usize.checked_add(inner_len).ok_or(())?;
    let inner_payload = raw.get(8..inner_end).ok_or(())?;
    validate_scalar_entry(inner_type, inner_payload)?;
    Ok((inner_type, inner_len))
}

/// Validates the root JSONB container header (`ignore_array = true`) and runs
/// `on_non_empty_object(len)` when the root document is a non-empty JSON object.
/// Root arrays never emit virtual-column leaves, so we return immediately after
/// header validation without visiting array elements; nested array leaves inside
/// objects are still recursively validated before sidecar emission.
#[inline]
fn walk_root_object(
    row_bytes: &[u8],
    on_non_empty_object: impl FnOnce(usize) -> Result<(), ()>,
) -> Result<(), ()> {
    match jsonb_codec::validate_header(row_bytes).ok_or(())? {
        (jsonb_codec::SCALAR_CONTAINER_TAG, _) => {
            validate_scalar_container(row_bytes, 0)?;
            Ok(())
        }
        (jsonb_codec::ARRAY_CONTAINER_TAG, _) => Ok(()),
        (jsonb_codec::OBJECT_CONTAINER_TAG, 0) => Ok(()),
        (jsonb_codec::OBJECT_CONTAINER_TAG, len) => on_non_empty_object(len),
        _ => Err(()),
    }
}

/// Canonicalizes non-canonical but readable JSONB bytes (such as objects or
/// nested array elements with unsorted or duplicate keys) via `jsonb::from_slice`.
/// Returns `None` when the input is genuinely unreadable/corrupt JSONB.
pub(super) fn canonicalize_noncanonical_jsonb(row_bytes: &[u8]) -> Option<Vec<u8>> {
    jsonb::from_slice(row_bytes)
        .ok()
        .and_then(|v| v.to_vec().ok())
}

/// Iterates key-value entries of a validated raw JSONB object container.
#[inline]
fn walk_object_entries<F>(
    obj: &[u8],
    obj_rel_offset: usize,
    len: usize,
    depth: usize,
    require_sorted_unique_keys: bool,
    mut on_entry: F,
) -> Result<(), ()>
where
    F: FnMut(&str, u32, &[u8], usize, usize) -> Result<(), ()>,
{
    let next_depth = jsonb_codec::enter_depth(depth).map_err(|_| ())?;
    let mut keys_byte_len = 0usize;
    for i in 0..len {
        let (key_type, key_len) = read_jentry(obj, 4 + 4 * i)?;
        if key_type != jsonb_codec::STRING_TAG {
            return Err(());
        }
        keys_byte_len = keys_byte_len.checked_add(key_len).ok_or(())?;
    }

    let mut key_jentry_pos = 4usize;
    let mut val_jentry_pos = 4 + 4 * len;
    let mut key_offset = 4 + 8 * len;
    let mut val_offset = key_offset.checked_add(keys_byte_len).ok_or(())?;
    let mut prev_key: Option<&[u8]> = None;

    for _ in 0..len {
        let (_, key_len) = read_jentry(obj, key_jentry_pos)?;
        let key_end = key_offset.checked_add(key_len).ok_or(())?;
        let key_bytes = obj.get(key_offset..key_end).ok_or(())?;
        if require_sorted_unique_keys && prev_key.is_some_and(|prev| prev >= key_bytes) {
            return Err(());
        }
        prev_key = Some(key_bytes);
        let key_str = std::str::from_utf8(key_bytes).map_err(|_| ())?;
        key_jentry_pos += 4;
        key_offset = key_end;

        let (val_type, val_len) = read_jentry(obj, val_jentry_pos)?;
        let val_end = val_offset.checked_add(val_len).ok_or(())?;
        let val_bytes = obj.get(val_offset..val_end).ok_or(())?;
        let val_rel_offset = obj_rel_offset + val_offset;
        val_jentry_pos += 4;
        val_offset = val_end;

        on_entry(key_str, val_type, val_bytes, val_rel_offset, next_depth)?;
    }
    Ok(())
}

/// Walks a raw JSONB document (`ignore_array = true`), updating `trie`
/// incrementally and emitting validated zero-copy [`RawJsonbSlice`] entries.
pub(super) fn visit_raw_jsonb_object_leaves<F>(
    row_bytes: &[u8],
    trie: &mut JsonbPathTrie,
    mut on_leaf: F,
) -> Result<(), ()>
where
    F: FnMut(u32, RawJsonbSlice),
{
    walk_root_object(row_bytes, |len| {
        walk_leaves_recursive(row_bytes, 0, len, ROOT_NODE_ID, 0, trie, &mut on_leaf)
    })
}

fn walk_leaves_recursive<F>(
    obj: &[u8],
    obj_rel_offset: usize,
    len: usize,
    parent: u32,
    depth: usize,
    trie: &mut JsonbPathTrie,
    on_leaf: &mut F,
) -> Result<(), ()>
where
    F: FnMut(u32, RawJsonbSlice),
{
    walk_object_entries(
        obj,
        obj_rel_offset,
        len,
        depth,
        true,
        |key, val_type, val_bytes, val_rel_offset, next_depth| {
            let child = trie.get_or_insert_child(parent, key);
            if val_type == jsonb_codec::CONTAINER_TAG {
                match jsonb_codec::validate_header(val_bytes).ok_or(())? {
                    (jsonb_codec::OBJECT_CONTAINER_TAG, sub_len) if sub_len > 0 => {
                        walk_leaves_recursive(
                            val_bytes,
                            val_rel_offset,
                            sub_len,
                            child,
                            next_depth,
                            trie,
                            on_leaf,
                        )?;
                    }
                    (jsonb_codec::SCALAR_CONTAINER_TAG, _) => {
                        let (inner_type, inner_len) =
                            validate_scalar_container(val_bytes, next_depth)?;
                        on_leaf(trie.ensure_path_id(child), RawJsonbSlice {
                            jentry_tag: inner_type,
                            rel_offset: val_rel_offset + 8,
                            len: inner_len,
                        });
                    }
                    (jsonb_codec::ARRAY_CONTAINER_TAG | jsonb_codec::OBJECT_CONTAINER_TAG, _) => {
                        jsonb_codec::validate_container(val_bytes, next_depth).ok_or(())?;
                        on_leaf(trie.ensure_path_id(child), RawJsonbSlice {
                            jentry_tag: jsonb_codec::CONTAINER_TAG,
                            rel_offset: val_rel_offset,
                            len: val_bytes.len(),
                        });
                    }
                    _ => return Err(()),
                }
            } else {
                validate_scalar_entry(val_type, val_bytes)?;
                on_leaf(trie.ensure_path_id(child), RawJsonbSlice {
                    jentry_tag: val_type,
                    rel_offset: val_rel_offset,
                    len: val_bytes.len(),
                });
            }
            Ok(())
        },
    )
}

/// Bounded path-frequency walker for [`super::JsonPathStatisticsBuilder`]
/// (`ignore_array = true`), capping newly interned paths at `max_paths`.
///
/// Array leaves are skipped in `O(1)` after header validation (statistics
/// collection never materializes array bytes), whereas [`visit_raw_jsonb_object_leaves`]
/// performs full recursive payload validation before copying slices into sidecars.
pub(super) fn visit_raw_jsonb_object_paths_bounded(
    row_bytes: &[u8],
    trie: &mut JsonbPathTrie,
    counts: &mut Vec<u64>,
    complete: &mut bool,
    max_paths: usize,
    weight: u64,
) -> Result<(), ()> {
    match jsonb_codec::validate_header(row_bytes) {
        Some((jsonb_codec::SCALAR_CONTAINER_TAG, _))
            if validate_scalar_container(row_bytes, 0).is_ok() =>
        {
            Ok(())
        }
        Some((jsonb_codec::ARRAY_CONTAINER_TAG, _))
        | Some((jsonb_codec::OBJECT_CONTAINER_TAG, 0)) => Ok(()),
        Some((jsonb_codec::OBJECT_CONTAINER_TAG, len)) => walk_paths_bounded_recursive(
            row_bytes,
            Some(ROOT_NODE_ID),
            len,
            0,
            trie,
            counts,
            complete,
            max_paths,
            weight,
        ),
        _ => {
            // Fall back via `jsonb::from_slice` (e.g. legacy UTF-8 text JSON rows)
            // before mutating `trie`/`counts`, keeping path-statistics extraction
            // aligned with `VirtualColumnBuilder`'s canonicalization fallback.
            let canonical = canonicalize_noncanonical_jsonb(row_bytes).ok_or(())?;
            match jsonb_codec::validate_header(&canonical).ok_or(())? {
                (jsonb_codec::OBJECT_CONTAINER_TAG, len) if len > 0 => {
                    walk_paths_bounded_recursive(
                        &canonical,
                        Some(ROOT_NODE_ID),
                        len,
                        0,
                        trie,
                        counts,
                        complete,
                        max_paths,
                        weight,
                    )
                }
                _ => Ok(()),
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn walk_paths_bounded_recursive(
    obj: &[u8],
    parent: Option<u32>,
    len: usize,
    depth: usize,
    trie: &mut JsonbPathTrie,
    counts: &mut Vec<u64>,
    complete: &mut bool,
    max_paths: usize,
    weight: u64,
) -> Result<(), ()> {
    walk_object_entries(
        obj,
        0,
        len,
        depth,
        false,
        |key, val_type, val_bytes, _, next_depth| {
            if val_type != jsonb_codec::CONTAINER_TAG {
                validate_scalar_entry(val_type, val_bytes)?;
            }
            let child = parent.and_then(|parent_node| {
                if counts.len() < max_paths {
                    Some(trie.get_or_insert_child(parent_node, key))
                } else {
                    trie.find_child(parent_node, key)
                }
            });
            if val_type == jsonb_codec::CONTAINER_TAG {
                jsonb_codec::enter_depth(next_depth).map_err(|_| ())?;
                let (sub_type, sub_len) = jsonb_codec::validate_header(val_bytes).ok_or(())?;
                if sub_type == jsonb_codec::OBJECT_CONTAINER_TAG && sub_len > 0 {
                    return walk_paths_bounded_recursive(
                        val_bytes, child, sub_len, next_depth, trie, counts, complete, max_paths,
                        weight,
                    );
                }
            }
            match child {
                Some(node) => {
                    if let Some(pid) = trie.path_id(node) {
                        counts[pid as usize] += weight;
                    } else if counts.len() < max_paths {
                        let pid = trie.ensure_path_id(node);
                        debug_assert_eq!(pid as usize, counts.len());
                        counts.push(weight);
                    } else {
                        *complete = false;
                    }
                }
                None => *complete = false,
            }
            Ok(())
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_trie_growth_and_special_key_canonical_paths() {
        let mut trie = JsonbPathTrie::with_capacity(4);
        let mut ids = Vec::new();
        for i in 0..300 {
            let parent = trie.get_or_insert_child(ROOT_NODE_ID, "root.with.dot");
            let key = format!("field'quote\\slash_{i}");
            let child = trie.get_or_insert_child(parent, &key);
            let pid = trie.ensure_path_id(child);
            ids.push((pid, key));
        }
        assert_eq!(trie.num_paths(), 300);

        for (pid, key) in &ids {
            let parent = trie.find_child(ROOT_NODE_ID, "root.with.dot").unwrap();
            let child = trie.find_child(parent, key).unwrap();
            assert_eq!(trie.path_id(child), Some(*pid));
            let expected = OwnedKeyPaths {
                paths: vec![
                    OwnedKeyPath::Name("root.with.dot".to_string()),
                    OwnedKeyPath::Name(key.clone()),
                ],
            }
            .to_canonical_path();
            assert_eq!(trie.canonical_path(*pid), expected);
        }

        trie.clear();
        assert_eq!(trie.num_paths(), 0);
        assert_eq!(trie.find_child(ROOT_NODE_ID, "root.with.dot"), None);
    }

    #[test]
    fn test_zero_copy_walker_matches_jsonb_semantics() {
        let doc = r#"{
            "null_v": null,
            "bool_t": true,
            "bool_f": false,
            "int_neg": -42,
            "uint_pos": 42,
            "flt": 3.25,
            "str_ascii": "hello",
            "str_utf8": "你好🚀",
            "empty_obj": {},
            "empty_arr": [],
            "variations": [{"id": 1, "attrs": ["red", "blue"]}, {"id": 2}],
            "nested": {"a.b": 100, "sub": {"leaf": "ok"}}
        }"#;
        let bytes = doc.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();

        let mut trie = JsonbPathTrie::default();
        let mut raw_observed = Vec::new();
        visit_raw_jsonb_object_leaves(&bytes, &mut trie, |pid, leaf| {
            raw_observed.push((pid, leaf));
        })
        .unwrap();
        let observed: Vec<(String, RawJsonbSlice)> = raw_observed
            .into_iter()
            .map(|(pid, leaf)| (trie.canonical_path(pid), leaf))
            .collect();

        let mut expected_paths = Vec::new();
        jsonb::RawJsonb::new(&bytes)
            .visit_scalar_key_values(true, |kps, _| {
                let owned = jsonb::keypath::KeyPaths {
                    paths: kps.to_vec(),
                }
                .to_owned();
                expected_paths.push(owned.to_canonical_path());
                Ok(())
            })
            .unwrap();

        let actual_paths: Vec<String> = observed.iter().map(|(p, _)| p.clone()).collect();
        assert_eq!(actual_paths, expected_paths);

        for (path, leaf) in &observed {
            if matches!(path.as_str(), "variations" | "empty_obj" | "empty_arr") {
                assert_eq!(leaf.jentry_tag, jsonb_codec::CONTAINER_TAG);
                let slice = &bytes[leaf.rel_offset..leaf.rel_offset + leaf.len];
                assert!(jsonb::RawJsonb::new(slice).to_value().is_ok());
            }
        }

        for root_doc in ["123", "\"root_str\"", "[1, 2, 3]", "{}"] {
            let root_bytes = root_doc.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
            let mut count = 0usize;
            visit_raw_jsonb_object_leaves(&root_bytes, &mut trie, |_, _| count += 1).unwrap();
            assert_eq!(count, 0);
        }

        let mut corrupt = r#"{"ok": 1, "arr": [1, "unterminated"]}"#
            .parse::<jsonb::OwnedJsonb>()
            .unwrap()
            .to_vec();
        corrupt.pop();
        assert!(visit_raw_jsonb_object_leaves(&corrupt, &mut trie, |_, _| {}).is_err());
    }

    #[test]
    fn test_bounded_path_walker_caps_paths_and_rejects_corrupt_jsonb() {
        let mut trie = JsonbPathTrie::default();
        let mut counts = Vec::new();
        let mut complete = true;

        let doc1 = r#"{"a": 1, "b": [1, {"ignored": 2}], "c": {"d": "x"}}"#
            .parse::<jsonb::OwnedJsonb>()
            .unwrap()
            .to_vec();
        visit_raw_jsonb_object_paths_bounded(&doc1, &mut trie, &mut counts, &mut complete, 2, 1)
            .unwrap();
        assert!(!complete);
        assert_eq!(counts, vec![1, 1]);

        let doc2 = r#"{"a": 2, "z": 9}"#.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        visit_raw_jsonb_object_paths_bounded(&doc2, &mut trie, &mut counts, &mut complete, 2, 1)
            .unwrap();
        assert_eq!(counts, vec![2, 1]);
        assert_eq!(trie.num_paths(), 2);

        let mut bad = doc2;
        bad.pop();
        assert!(
            visit_raw_jsonb_object_paths_bounded(
                &bad,
                &mut trie,
                &mut counts,
                &mut complete,
                10,
                1
            )
            .is_err()
        );
    }

    #[test]
    fn test_corrupt_array_rejected_by_value_walker_and_bounded_contract_in_stats_walker() {
        let w = |ws: &[u32], t: &[u8]| {
            let mut v: Vec<u8> = ws.iter().flat_map(|x| x.to_be_bytes()).collect();
            v.extend_from_slice(t);
            v
        };
        // Corrupt object nested inside an array: {"arr": [<bad_utf8_obj>]}
        let bad_inner_obj = w(
            &[
                jsonb_codec::OBJECT_CONTAINER_TAG | 1,
                jsonb_codec::STRING_TAG | 1,
                jsonb_codec::STRING_TAG | 2,
            ],
            &[b'x', 0xFF, 0xFE],
        );
        let bad_arr = w(
            &[
                jsonb_codec::ARRAY_CONTAINER_TAG | 1,
                jsonb_codec::CONTAINER_TAG | (bad_inner_obj.len() as u32),
            ],
            &bad_inner_obj,
        );
        let mut root_payload = b"arr".to_vec();
        root_payload.extend_from_slice(&bad_arr);
        let doc_with_bad_array_elem = w(
            &[
                jsonb_codec::OBJECT_CONTAINER_TAG | 1,
                jsonb_codec::STRING_TAG | 3,
                jsonb_codec::CONTAINER_TAG | (bad_arr.len() as u32),
            ],
            &root_payload,
        );

        let mut trie = JsonbPathTrie::default();
        assert!(
            visit_raw_jsonb_object_leaves(&doc_with_bad_array_elem, &mut trie, |_, _| {}).is_err(),
            "value walker must reject corrupt element inside array leaf before copying to sidecar"
        );

        // A root array never emits virtual-column cells: `walk_root_object` returns
        // after validating the root header without visiting any array elements.
        let mut root_cells = 0usize;
        assert!(
            visit_raw_jsonb_object_leaves(&bad_arr, &mut trie, |_, _| {
                root_cells += 1;
            })
            .is_ok(),
            "root array must return after header check without visiting inner elements"
        );
        assert_eq!(root_cells, 0);
        assert_eq!(trie.num_paths(), 0);

        // Statistics-only walker checks array header in O(1) without walking array descendants:
        // when saturated (`max_paths = 1`), the skipped array adds no path and marks `complete = false`.
        let seed = r#"{"hot": 1}"#.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let mut counts = Vec::new();
        let mut complete = true;
        visit_raw_jsonb_object_paths_bounded(&seed, &mut trie, &mut counts, &mut complete, 1, 1)
            .unwrap();
        assert!(complete);
        assert_eq!(trie.num_paths(), 1);
        assert_eq!(counts, vec![1]);

        visit_raw_jsonb_object_paths_bounded(
            &doc_with_bad_array_elem,
            &mut trie,
            &mut counts,
            &mut complete,
            1,
            3,
        )
        .unwrap();
        assert!(!complete);
        assert_eq!(trie.num_paths(), 1);
        assert_eq!(counts, vec![1]);
    }

    #[test]
    fn test_empty_keys_and_reuse_after_clear() {
        let mut trie = JsonbPathTrie::default();
        for round in 0..3 {
            let doc = format!(r#"{{"": {round}, "a": {{"": "v{round}", "b.c": true}}}}"#);
            let bytes = doc.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
            let mut pids = Vec::new();
            visit_raw_jsonb_object_leaves(&bytes, &mut trie, |pid, _| {
                pids.push(pid);
            })
            .unwrap();
            assert_eq!(pids.len(), 3);
            for pid in pids {
                assert_eq!(
                    trie.canonical_path(pid),
                    trie.owned_key_paths(pid).to_canonical_path()
                );
            }
            trie.clear();
            assert_eq!(trie.num_paths(), 0);
        }
    }

    #[test]
    fn test_bounded_path_walker_falls_back_on_raw_text_json() {
        let mut trie = JsonbPathTrie::default();
        let mut counts = Vec::new();
        let mut complete = true;

        visit_raw_jsonb_object_paths_bounded(
            br#"  {"a": 1, "nested": {"b": "x"}}"#,
            &mut trie,
            &mut counts,
            &mut complete,
            16,
            2,
        )
        .unwrap();
        assert!(complete);
        assert_eq!(trie.num_paths(), 2);
        assert_eq!(counts, vec![2, 2]);
        let mut paths = vec![trie.canonical_path(0), trie.canonical_path(1)];
        paths.sort();
        assert_eq!(paths, vec!["a".to_string(), "nested.b".to_string()]);

        assert!(
            visit_raw_jsonb_object_paths_bounded(
                b"{not valid json",
                &mut trie,
                &mut counts,
                &mut complete,
                16,
                1,
            )
            .is_err()
        );
        assert_eq!(trie.num_paths(), 2);
        assert_eq!(counts, vec![2, 2]);
    }
}
