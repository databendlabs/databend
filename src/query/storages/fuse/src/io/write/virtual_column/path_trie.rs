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

//! Arena-backed JSON object path trie shared by [`super::JsonPathStatisticsBuilder`]
//! and [`super::VirtualColumnBuilder`], filled by the zero-copy leaf visitors of
//! `jsonb` ([`jsonb::RawJsonb::visit_leaves`] and [`jsonb::RawJsonb::visit_leaf_paths`]),
//! which own the JSONB wire format and its validation.

use ahash::AHashMap;
use jsonb::Leaf;
use jsonb::LeafPathVisitor;
use jsonb::LeafSpan;
use jsonb::LeafVisitor;
use jsonb::RawJsonb;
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

/// Canonicalizes non-canonical but readable JSONB bytes (such as objects or
/// nested array elements with unsorted or duplicate keys) via `jsonb::from_slice`.
/// Returns `None` when the input is genuinely unreadable/corrupt JSONB.
pub(super) fn canonicalize_noncanonical_jsonb(row_bytes: &[u8]) -> Option<Vec<u8>> {
    jsonb::from_slice(row_bytes)
        .ok()
        .and_then(|v| v.to_vec().ok())
}

/// Interns the path of every leaf in the trie and hands each validated leaf to `on_leaf`.
struct LeafCollector<'a, F> {
    trie: &'a mut JsonbPathTrie,
    on_leaf: F,
}

impl<F: FnMut(u32, LeafSpan)> LeafVisitor<'_> for LeafCollector<'_, F> {
    type Node = u32;

    #[inline]
    fn member(&mut self, parent: u32, key: &str) -> u32 {
        self.trie.get_or_insert_child(parent, key)
    }

    #[inline]
    fn leaf(&mut self, node: u32, leaf: Leaf<'_>) {
        // A root that is a scalar or an empty object has no path.
        if node == ROOT_NODE_ID {
            return;
        }
        (self.on_leaf)(self.trie.ensure_path_id(node), leaf.span());
    }
}

/// Walks a raw JSONB document, updating `trie` incrementally and emitting the
/// path id and the validated zero-copy [`LeafSpan`] of every leaf under the root
/// object. Offsets are relative to `row_bytes`.
///
/// Arrays are leaves, the default of the `jsonb` visitors: a root array emits
/// nothing, and a nested array is fully validated before it is emitted, since
/// its bytes are copied into sidecars. Fails for corrupt JSONB and for readable but
/// non-canonical JSONB (unsorted or duplicate object keys); leaves emitted
/// before the failure must be discarded by the caller.
pub(super) fn visit_raw_jsonb_object_leaves<F>(
    row_bytes: &[u8],
    trie: &mut JsonbPathTrie,
    on_leaf: F,
) -> Result<(), jsonb::Error>
where
    F: FnMut(u32, LeafSpan),
{
    let raw = RawJsonb::new(row_bytes);
    // A root array has no path to be a leaf at, so it is not walked, which
    // would validate all of it.
    if matches!(raw.is_array(), Ok(true)) {
        return Ok(());
    }
    let mut collector = LeafCollector { trie, on_leaf };
    raw.visit_leaves(ROOT_NODE_ID, &mut collector)
}

/// Counts the path of every leaf, interning new paths until there are
/// `max_paths` of them. A node is `None` for a path that the saturated trie
/// does not hold, and so are all nodes under it.
struct PathCounter<'a> {
    trie: &'a mut JsonbPathTrie,
    counts: &'a mut Vec<u64>,
    complete: &'a mut bool,
    max_paths: usize,
    weight: u64,
}

impl LeafPathVisitor<'_> for PathCounter<'_> {
    type Node = Option<u32>;

    #[inline]
    fn member(&mut self, parent: Option<u32>, key: &str) -> Option<u32> {
        let parent = parent?;
        if self.counts.len() < self.max_paths {
            Some(self.trie.get_or_insert_child(parent, key))
        } else {
            self.trie.find_child(parent, key)
        }
    }

    #[inline]
    fn path(&mut self, node: Option<u32>) {
        let Some(node) = node else {
            *self.complete = false;
            return;
        };
        // A root that is not an object with members has no path.
        if node == ROOT_NODE_ID {
            return;
        }
        if let Some(pid) = self.trie.path_id(node) {
            self.counts[pid as usize] += self.weight;
        } else if self.counts.len() < self.max_paths {
            let pid = self.trie.ensure_path_id(node);
            debug_assert_eq!(pid as usize, self.counts.len());
            self.counts.push(self.weight);
        } else {
            *self.complete = false;
        }
    }
}

/// Bounded path-frequency walker for [`super::JsonPathStatisticsBuilder`],
/// with arrays as leaves, capping newly interned paths at `max_paths` and
/// adding `weight` to the count of every leaf path.
///
/// Statistics never materialize bytes, so an array leaf is skipped in `O(1)`
/// after its header and object keys may be in any order, whereas
/// [`visit_raw_jsonb_object_leaves`] validates everything it emits.
pub(super) fn visit_raw_jsonb_object_paths_bounded(
    row_bytes: &[u8],
    trie: &mut JsonbPathTrie,
    counts: &mut Vec<u64>,
    complete: &mut bool,
    max_paths: usize,
    weight: u64,
) -> Result<(), jsonb::Error> {
    let mut counter = PathCounter {
        trie,
        counts,
        complete,
        max_paths,
        weight,
    };
    let raw = RawJsonb::new(row_bytes);
    let is_container = matches!(raw.is_object(), Ok(true)) || matches!(raw.is_array(), Ok(true));
    match raw.visit_leaf_paths(Some(ROOT_NODE_ID), &mut counter) {
        // The root is not readable as JSONB, which leaves `trie`/`counts`
        // untouched. Fall back via `jsonb::from_slice` (e.g. legacy UTF-8 text
        // JSON rows), keeping path-statistics extraction aligned with
        // `VirtualColumnBuilder`'s canonicalization fallback.
        Err(_) if !is_container => {
            let canonical =
                canonicalize_noncanonical_jsonb(row_bytes).ok_or(jsonb::Error::InvalidJsonb)?;
            RawJsonb::new(&canonical).visit_leaf_paths(Some(ROOT_NODE_ID), &mut counter)
        }
        result => result,
    }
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
        let observed: Vec<(String, LeafSpan)> = raw_observed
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
                let kind = if path == "empty_obj" {
                    jsonb::LeafKind::Object
                } else {
                    jsonb::LeafKind::Array
                };
                assert_eq!(leaf.kind(), kind);
                let start = leaf.payload_offset();
                let slice = &bytes[start..start + leaf.payload_len()];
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
        // JSONB container headers and `JEntry` types.
        const ARRAY_CONTAINER_TAG: u32 = 0x8000_0000;
        const OBJECT_CONTAINER_TAG: u32 = 0x4000_0000;
        const STRING_TAG: u32 = 0x1000_0000;
        const CONTAINER_TAG: u32 = 0x5000_0000;
        let w = |ws: &[u32], t: &[u8]| {
            let mut v: Vec<u8> = ws.iter().flat_map(|x| x.to_be_bytes()).collect();
            v.extend_from_slice(t);
            v
        };
        // Corrupt object nested inside an array: {"arr": [<bad_utf8_obj>]}
        let bad_inner_obj = w(
            &[OBJECT_CONTAINER_TAG | 1, STRING_TAG | 1, STRING_TAG | 2],
            &[b'x', 0xFF, 0xFE],
        );
        let bad_arr = w(
            &[
                ARRAY_CONTAINER_TAG | 1,
                CONTAINER_TAG | (bad_inner_obj.len() as u32),
            ],
            &bad_inner_obj,
        );
        let mut root_payload = b"arr".to_vec();
        root_payload.extend_from_slice(&bad_arr);
        let doc_with_bad_array_elem = w(
            &[
                OBJECT_CONTAINER_TAG | 1,
                STRING_TAG | 3,
                CONTAINER_TAG | (bad_arr.len() as u32),
            ],
            &root_payload,
        );

        let mut trie = JsonbPathTrie::default();
        assert!(
            visit_raw_jsonb_object_leaves(&doc_with_bad_array_elem, &mut trie, |_, _| {}).is_err(),
            "value walker must reject corrupt element inside array leaf before copying to sidecar"
        );

        // A root array never emits virtual-column cells: the walk returns after
        // validating the root header without visiting any array elements.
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
