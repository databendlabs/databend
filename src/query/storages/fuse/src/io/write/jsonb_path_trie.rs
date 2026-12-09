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

//! Incremental object-key path trie and zero-copy raw JSONB binary walker
//! shared by `JsonPathStatisticsBuilder` and `VirtualColumnBuilder`.
//!
//! Walking raw JSONB container headers and `JEntry` slots directly avoids:
//! 1. Re-hashing full root-to-leaf `&[KeyPath]` slices with 128-bit SipHash on
//!    every cell (replaced by an `O(1)` `(parent_node_id, child_key)` lookup).
//! 2. Parsing nested arrays and empty objects into heap `jsonb::Value` DOM
//!    trees only to re-serialize them back to `Vec<u8>`.

use databend_common_expression::types::i256;
use jsonb::Decimal64;
use jsonb::Decimal128;
use jsonb::Decimal256;
use jsonb::keypath::KeyPath;
use jsonb::keypath::OwnedKeyPath;
use jsonb::keypath::OwnedKeyPaths;

// Container header tags (top 3 bits of big-endian u32).
pub(crate) const SCALAR_CONTAINER_TAG: u32 = 0x2000_0000;
pub(crate) const OBJECT_CONTAINER_TAG: u32 = 0x4000_0000;
pub(crate) const ARRAY_CONTAINER_TAG: u32 = 0x8000_0000;
const CONTAINER_HEADER_TYPE_MASK: u32 = 0xE000_0000;
const CONTAINER_HEADER_LEN_MASK: u32 = 0x1FFF_FFFF;

// JEntry type tags (bits 28..31) and 28-bit length mask.
pub(crate) const NULL_TAG: u32 = 0x0000_0000;
pub(crate) const STRING_TAG: u32 = 0x1000_0000;
pub(crate) const NUMBER_TAG: u32 = 0x2000_0000;
pub(crate) const FALSE_TAG: u32 = 0x3000_0000;
pub(crate) const TRUE_TAG: u32 = 0x4000_0000;
pub(crate) const CONTAINER_TAG: u32 = 0x5000_0000;
pub(crate) const EXTENSION_TAG: u32 = 0x6000_0000;
const JENTRY_TYPE_MASK: u32 = 0x7000_0000;
const JENTRY_OFF_LEN_MASK: u32 = 0x0FFF_FFFF;

const NO_PAYLOAD_TYPES: u32 =
    (1 << (NULL_TAG >> 28)) | (1 << (FALSE_TAG >> 28)) | (1 << (TRUE_TAG >> 28));

// Number payload type tags (matching `jsonb::core::databend::constants`).
pub(crate) const NUMBER_ZERO: u8 = 0x00;
pub(crate) const NUMBER_NAN: u8 = 0x10;
pub(crate) const NUMBER_INF: u8 = 0x20;
pub(crate) const NUMBER_NEG_INF: u8 = 0x30;
pub(crate) const NUMBER_INT: u8 = 0x40;
pub(crate) const NUMBER_UINT: u8 = 0x50;
pub(crate) const NUMBER_FLOAT: u8 = 0x60;
pub(crate) const NUMBER_DECIMAL: u8 = 0x70;

// Extension payload type tags (matching `jsonb::core::databend::constants`).
pub(crate) const EXTENSION_BINARY: u8 = 0x00;
pub(crate) const EXTENSION_DATE: u8 = 0x10;
pub(crate) const EXTENSION_TIMESTAMP: u8 = 0x20;
pub(crate) const EXTENSION_TIMESTAMP_TZ: u8 = 0x30;
pub(crate) const EXTENSION_INTERVAL: u8 = 0x40;
pub(crate) const EXTENSION_TIMESTAMP_NTZ: u8 = 0x50;

/// Matches `jsonb::constants::MAX_NESTING_DEPTH`.
const MAX_NESTING_DEPTH: usize = 512;

pub(crate) const ROOT_NODE_ID: u32 = 0;
const NO_PATH_ID: u32 = u32::MAX;

const TRIE_HASHER: ahash::RandomState = ahash::RandomState::with_seeds(
    0x517c_c1b7_2722_0a95,
    0x9e37_79b9_7f4a_7c15,
    0xbf58_476d_1ce4_e5b9,
    0x94d0_49bb_1331_11eb,
);

#[derive(Clone, Copy, Debug)]
struct TrieNode {
    parent: u32,
    key_start: u32,
    key_len: u32,
    path_id: u32,
}

/// Compact arena-backed trie of object field paths for a single Variant column.
///
/// Node `0` is the synthetic root (never stored as a child in `buckets`, so `0`
/// serves as the empty-bucket sentinel). Each distinct leaf node is assigned a
/// dense `path_id` in `0..num_paths()`.
#[derive(Clone, Debug)]
pub(crate) struct JsonbPathTrie {
    nodes: Vec<TrieNode>,
    key_arena: String,
    path_nodes: Vec<u32>,
    buckets: Vec<u32>,
    mask: usize,
}

impl Default for JsonbPathTrie {
    fn default() -> Self {
        Self::with_capacity(64)
    }
}

impl JsonbPathTrie {
    pub(crate) fn with_capacity(expected_paths: usize) -> Self {
        let bucket_cap = (expected_paths.saturating_mul(2))
            .next_power_of_two()
            .max(64);
        let mut nodes = Vec::with_capacity(expected_paths.saturating_add(1));
        nodes.push(TrieNode {
            parent: 0,
            key_start: 0,
            key_len: 0,
            path_id: NO_PATH_ID,
        });
        Self {
            nodes,
            key_arena: String::with_capacity(expected_paths.saturating_mul(16)),
            path_nodes: Vec::with_capacity(expected_paths),
            buckets: vec![0; bucket_cap],
            mask: bucket_cap - 1,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.nodes.truncate(1);
        self.nodes[0].path_id = NO_PATH_ID;
        self.key_arena.clear();
        self.path_nodes.clear();
        self.buckets.fill(0);
    }

    #[inline]
    pub(crate) fn num_paths(&self) -> usize {
        self.path_nodes.len()
    }

    #[inline]
    fn hash_edge(parent: u32, key: &str) -> usize {
        TRIE_HASHER.hash_one((parent, key.as_bytes())) as usize
    }

    #[inline]
    fn node_key(&self, node_id: u32) -> &str {
        let node = &self.nodes[node_id as usize];
        let start = node.key_start as usize;
        let end = start + node.key_len as usize;
        &self.key_arena[start..end]
    }

    #[inline]
    pub(crate) fn find_child(&self, parent: u32, key: &str) -> Option<u32> {
        let mut idx = Self::hash_edge(parent, key) & self.mask;
        let key_len = key.len() as u32;
        loop {
            let slot = self.buckets[idx];
            if slot == 0 {
                return None;
            }
            let node = &self.nodes[slot as usize];
            if node.parent == parent && node.key_len == key_len && self.node_key(slot) == key {
                return Some(slot);
            }
            idx = (idx + 1) & self.mask;
        }
    }

    #[inline]
    pub(crate) fn get_or_insert_child(&mut self, parent: u32, key: &str) -> u32 {
        let hash = Self::hash_edge(parent, key);
        let mut idx = hash & self.mask;
        let key_len = key.len() as u32;
        loop {
            let slot = self.buckets[idx];
            if slot == 0 {
                return self.insert_child_cold(parent, key, hash, idx);
            }
            let node = &self.nodes[slot as usize];
            if node.parent == parent && node.key_len == key_len && self.node_key(slot) == key {
                return slot;
            }
            idx = (idx + 1) & self.mask;
        }
    }

    #[cold]
    #[inline(never)]
    fn insert_child_cold(&mut self, parent: u32, key: &str, hash: usize, mut idx: usize) -> u32 {
        if (self.nodes.len() + 1) * 2 > self.buckets.len() {
            self.grow();
            idx = hash & self.mask;
            while self.buckets[idx] != 0 {
                idx = (idx + 1) & self.mask;
            }
        }
        let key_start = self.key_arena.len() as u32;
        let key_len = key.len() as u32;
        self.key_arena.push_str(key);
        let new_id = self.nodes.len() as u32;
        self.nodes.push(TrieNode {
            parent,
            key_start,
            key_len,
            path_id: NO_PATH_ID,
        });
        self.buckets[idx] = new_id;
        new_id
    }

    fn grow(&mut self) {
        let new_cap = (self.buckets.len() * 2).max(64);
        let new_mask = new_cap - 1;
        let mut new_buckets = vec![0u32; new_cap];
        for node_id in 1..(self.nodes.len() as u32) {
            let parent = self.nodes[node_id as usize].parent;
            let key = self.node_key(node_id);
            let mut idx = Self::hash_edge(parent, key) & new_mask;
            while new_buckets[idx] != 0 {
                idx = (idx + 1) & new_mask;
            }
            new_buckets[idx] = node_id;
        }
        self.buckets = new_buckets;
        self.mask = new_mask;
    }

    #[inline]
    pub(crate) fn path_id(&self, node_id: u32) -> Option<u32> {
        let id = self.nodes[node_id as usize].path_id;
        (id != NO_PATH_ID).then_some(id)
    }

    #[inline]
    pub(crate) fn ensure_path_id(&mut self, node_id: u32) -> u32 {
        let existing = self.nodes[node_id as usize].path_id;
        if existing != NO_PATH_ID {
            return existing;
        }
        let id = self.path_nodes.len() as u32;
        self.path_nodes.push(node_id);
        self.nodes[node_id as usize].path_id = id;
        id
    }

    /// Walks a `&[KeyPath]` slice from root (supporting test helpers that pass
    /// explicit `KeyPath` slices).
    pub(crate) fn ensure_key_paths(&mut self, key_paths: &[KeyPath<'_>]) -> Option<u32> {
        if key_paths.is_empty() {
            return None;
        }
        let mut node = ROOT_NODE_ID;
        for kp in key_paths {
            match kp {
                KeyPath::Name(name) | KeyPath::QuotedName(name) => {
                    node = self.get_or_insert_child(node, name.as_ref());
                }
                KeyPath::Index(idx) => {
                    let s = idx.to_string();
                    node = self.get_or_insert_child(node, &s);
                }
            }
        }
        Some(self.ensure_path_id(node))
    }

    pub(crate) fn find_key_paths(&self, key_paths: &[KeyPath<'_>]) -> Option<u32> {
        if key_paths.is_empty() {
            return None;
        }
        let mut node = ROOT_NODE_ID;
        for kp in key_paths {
            match kp {
                KeyPath::Name(name) | KeyPath::QuotedName(name) => {
                    node = self.find_child(node, name.as_ref())?;
                }
                KeyPath::Index(idx) => {
                    let s = idx.to_string();
                    node = self.find_child(node, &s)?;
                }
            }
        }
        self.path_id(node)
    }

    pub(crate) fn owned_key_paths(&self, path_id: u32) -> OwnedKeyPaths {
        let mut chain = Vec::with_capacity(4);
        let mut curr = self.path_nodes[path_id as usize];
        while curr != ROOT_NODE_ID {
            chain.push(curr);
            curr = self.nodes[curr as usize].parent;
        }
        let paths = chain
            .into_iter()
            .rev()
            .map(|node_id| OwnedKeyPath::Name(self.node_key(node_id).to_owned()))
            .collect();
        OwnedKeyPaths { paths }
    }

    pub(crate) fn canonical_path(&self, path_id: u32) -> String {
        self.owned_key_paths(path_id).to_canonical_path()
    }
}

/// Decoded or zero-copy-sliced leaf value observed inside a raw JSONB document.
///
/// Relative byte ranges (`rel_offset..rel_offset + len`) index directly into
/// the input `row_bytes` slice passed to [`visit_raw_jsonb_object_leaves`].
#[derive(Clone, Copy, Debug)]
pub(crate) enum RawJsonbLeaf {
    Null,
    Bool(bool),
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    Decimal64 {
        value: i64,
        scale: u8,
    },
    Decimal128 {
        value: i128,
        scale: u8,
    },
    Decimal256 {
        value: i256,
        scale: u8,
    },
    /// Validated UTF-8 string payload inside `row_bytes`.
    String {
        rel_offset: usize,
        len: u32,
    },
    /// Raw binary extension payload inside `row_bytes`.
    Binary {
        rel_offset: usize,
        len: u32,
    },
    Date(i32),
    Timestamp(i64),
    TimestampTz {
        value: i64,
        offset: i32,
    },
    TimestampNtz(i64),
    Interval {
        months: i32,
        days: i32,
        micros: i64,
    },
    /// Validated complete JSONB container bytes (e.g. an Array or empty Object `{}`)
    /// inside `row_bytes` — ready to be copied verbatim with zero DOM parsing.
    RawContainer {
        rel_offset: usize,
        len: u32,
    },
}

#[derive(Clone, Copy)]
struct DecodedJEntry {
    type_code: u32,
    length: u32,
}

#[inline]
fn enter_container(depth: usize) -> Result<usize, ()> {
    if depth >= MAX_NESTING_DEPTH {
        Err(())
    } else {
        Ok(depth + 1)
    }
}

#[inline]
fn read_u32_be(data: &[u8], offset: usize) -> Result<u32, ()> {
    let bytes: [u8; 4] = data
        .get(offset..offset + 4)
        .ok_or(())?
        .try_into()
        .map_err(|_| ())?;
    Ok(u32::from_be_bytes(bytes))
}

#[inline]
fn read_header(data: &[u8]) -> Result<(u32, usize), ()> {
    let header = read_u32_be(data, 0)?;
    let header_type = header & CONTAINER_HEADER_TYPE_MASK;
    let header_len = (header & CONTAINER_HEADER_LEN_MASK) as usize;
    let jentries_per_item = match header_type {
        SCALAR_CONTAINER_TAG if header_len != 0 => return Err(()),
        SCALAR_CONTAINER_TAG => return Ok((header_type, 0)),
        ARRAY_CONTAINER_TAG => 1,
        OBJECT_CONTAINER_TAG => 2,
        _ => return Err(()),
    };
    let available = data.len().saturating_sub(4) / 4;
    if header_len > available / jentries_per_item {
        return Err(());
    }
    Ok((header_type, header_len))
}

#[inline]
fn read_jentry(data: &[u8], offset: usize) -> Result<DecodedJEntry, ()> {
    let encoded = read_u32_be(data, offset)?;
    let type_code = encoded & JENTRY_TYPE_MASK;
    let length = encoded & JENTRY_OFF_LEN_MASK;
    if length != 0 && ((NO_PAYLOAD_TYPES >> (type_code >> 28)) & 1) != 0 {
        return Err(());
    }
    Ok(DecodedJEntry { type_code, length })
}

#[inline]
fn validate_utf8(bytes: &[u8]) -> Result<&str, ()> {
    if bytes.is_ascii() {
        // SAFETY: ASCII bytes are valid UTF-8.
        return Ok(unsafe { std::str::from_utf8_unchecked(bytes) });
    }
    simdutf8::basic::from_utf8(bytes).map_err(|_| ())
}

#[inline]
fn i256_from_be_bytes(bytes: [u8; 32]) -> i256 {
    let hi = i128::from_be_bytes(bytes[0..16].try_into().unwrap());
    let lo = i128::from_be_bytes(bytes[16..32].try_into().unwrap());
    i256::from_words(hi, lo)
}

fn widen_decimal(scale: u8, value: i256) -> RawJsonbLeaf {
    let raw = value.0;
    if let Some(d) = i128::try_from(raw)
        .ok()
        .and_then(|v| Decimal128::new(scale, v).ok())
    {
        return RawJsonbLeaf::Decimal128 {
            value: d.value,
            scale: d.scale,
        };
    }
    match Decimal256::new(scale, raw) {
        Ok(d) => RawJsonbLeaf::Decimal256 {
            value: i256(d.value),
            scale: d.scale,
        },
        Err(_) => RawJsonbLeaf::Float64(Decimal256 { scale, value: raw }.to_float64()),
    }
}

#[inline]
fn decode_number_leaf(bytes: &[u8]) -> Result<RawJsonbLeaf, ()> {
    let Some((&ty, payload)) = bytes.split_first() else {
        return Err(());
    };
    let len = payload.len();
    let leaf = match ty {
        NUMBER_ZERO | NUMBER_NAN | NUMBER_INF | NUMBER_NEG_INF if len != 0 => return Err(()),
        NUMBER_ZERO => RawJsonbLeaf::UInt64(0),
        NUMBER_NAN => RawJsonbLeaf::Float64(f64::NAN),
        NUMBER_INF => RawJsonbLeaf::Float64(f64::INFINITY),
        NUMBER_NEG_INF => RawJsonbLeaf::Float64(f64::NEG_INFINITY),
        NUMBER_INT => match len {
            1 => RawJsonbLeaf::Int64(i8::from_be_bytes(payload.try_into().unwrap()) as i64),
            2 => RawJsonbLeaf::Int64(i16::from_be_bytes(payload.try_into().unwrap()) as i64),
            4 => RawJsonbLeaf::Int64(i32::from_be_bytes(payload.try_into().unwrap()) as i64),
            8 => RawJsonbLeaf::Int64(i64::from_be_bytes(payload.try_into().unwrap())),
            _ => return Err(()),
        },
        NUMBER_UINT => match len {
            1 => RawJsonbLeaf::UInt64(u8::from_be_bytes(payload.try_into().unwrap()) as u64),
            2 => RawJsonbLeaf::UInt64(u16::from_be_bytes(payload.try_into().unwrap()) as u64),
            4 => RawJsonbLeaf::UInt64(u32::from_be_bytes(payload.try_into().unwrap()) as u64),
            8 => RawJsonbLeaf::UInt64(u64::from_be_bytes(payload.try_into().unwrap())),
            _ => return Err(()),
        },
        NUMBER_FLOAT => {
            let arr: [u8; 8] = payload.try_into().map_err(|_| ())?;
            RawJsonbLeaf::Float64(f64::from_be_bytes(arr))
        }
        NUMBER_DECIMAL => match len {
            9 => {
                let value = i64::from_be_bytes(bytes[1..9].try_into().unwrap());
                let scale = bytes[9];
                match Decimal64::new(scale, value) {
                    Ok(d) => RawJsonbLeaf::Decimal64 {
                        value: d.value,
                        scale: d.scale,
                    },
                    Err(_) => widen_decimal(scale, i256::from(value)),
                }
            }
            17 => {
                let value = i128::from_be_bytes(bytes[1..17].try_into().unwrap());
                let scale = bytes[17];
                match Decimal128::new(scale, value) {
                    Ok(d) => RawJsonbLeaf::Decimal128 {
                        value: d.value,
                        scale: d.scale,
                    },
                    Err(_) => widen_decimal(scale, i256::from(value)),
                }
            }
            18 => {
                let value = i128::from_be_bytes(bytes[1..17].try_into().unwrap());
                let scale = bytes[18];
                match Decimal128::new(scale, value) {
                    Ok(d) => RawJsonbLeaf::Decimal128 {
                        value: d.value,
                        scale: d.scale,
                    },
                    Err(_) => widen_decimal(scale, i256::from(value)),
                }
            }
            33 => {
                let value = i256_from_be_bytes(bytes[1..33].try_into().unwrap());
                let scale = bytes[33];
                match Decimal256::new(scale, value.0) {
                    Ok(d) => RawJsonbLeaf::Decimal256 {
                        value: i256(d.value),
                        scale: d.scale,
                    },
                    Err(_) => widen_decimal(scale, value),
                }
            }
            34 => {
                let value = i256_from_be_bytes(bytes[1..33].try_into().unwrap());
                let scale = bytes[34];
                match Decimal256::new(scale, value.0) {
                    Ok(d) => RawJsonbLeaf::Decimal256 {
                        value: i256(d.value),
                        scale: d.scale,
                    },
                    Err(_) => widen_decimal(scale, value),
                }
            }
            _ => return Err(()),
        },
        _ => return Err(()),
    };
    Ok(leaf)
}

#[inline]
fn decode_extension_leaf(bytes: &[u8], payload_rel_offset: usize) -> Result<RawJsonbLeaf, ()> {
    let Some((&ty, payload)) = bytes.split_first() else {
        return Err(());
    };
    let len = payload.len();
    let leaf = match ty {
        EXTENSION_BINARY => RawJsonbLeaf::Binary {
            rel_offset: payload_rel_offset + 1,
            len: len as u32,
        },
        EXTENSION_DATE => {
            if len != 4 {
                return Err(());
            }
            RawJsonbLeaf::Date(i32::from_be_bytes(bytes[1..5].try_into().unwrap()))
        }
        EXTENSION_TIMESTAMP => {
            if len != 8 {
                return Err(());
            }
            RawJsonbLeaf::Timestamp(i64::from_be_bytes(bytes[1..9].try_into().unwrap()))
        }
        EXTENSION_TIMESTAMP_TZ => {
            if len != 9 && len != 12 {
                return Err(());
            }
            let value = i64::from_be_bytes(bytes[1..9].try_into().unwrap());
            let offset = if len == 9 {
                (bytes[9] as i8 as i32) * 3_600
            } else {
                i32::from_be_bytes(bytes[9..13].try_into().unwrap())
            };
            RawJsonbLeaf::TimestampTz { value, offset }
        }
        EXTENSION_INTERVAL => {
            if len != 16 {
                return Err(());
            }
            let months = i32::from_be_bytes(bytes[1..5].try_into().unwrap());
            let days = i32::from_be_bytes(bytes[5..9].try_into().unwrap());
            let micros = i64::from_be_bytes(bytes[9..17].try_into().unwrap());
            RawJsonbLeaf::Interval {
                months,
                days,
                micros,
            }
        }
        EXTENSION_TIMESTAMP_NTZ => {
            if len != 8 {
                return Err(());
            }
            RawJsonbLeaf::TimestampNtz(i64::from_be_bytes(bytes[1..9].try_into().unwrap()))
        }
        _ => return Err(()),
    };
    Ok(leaf)
}

#[inline]
fn decode_scalar_entry(
    type_code: u32,
    payload: &[u8],
    payload_rel_offset: usize,
) -> Result<RawJsonbLeaf, ()> {
    match type_code {
        NULL_TAG => Ok(RawJsonbLeaf::Null),
        TRUE_TAG => Ok(RawJsonbLeaf::Bool(true)),
        FALSE_TAG => Ok(RawJsonbLeaf::Bool(false)),
        STRING_TAG => {
            validate_utf8(payload)?;
            Ok(RawJsonbLeaf::String {
                rel_offset: payload_rel_offset,
                len: payload.len() as u32,
            })
        }
        NUMBER_TAG => decode_number_leaf(payload),
        EXTENSION_TAG => decode_extension_leaf(payload, payload_rel_offset),
        _ => Err(()),
    }
}

/// Validates a nested JSONB container (such as an Array or empty Object) in-place
/// with zero heap allocations, matching `RawJsonb::to_value()` error semantics.
fn validate_raw_container_in_place(container: &[u8], depth: usize) -> Result<(), ()> {
    let (header_type, len) = read_header(container)?;
    match header_type {
        SCALAR_CONTAINER_TAG => {
            let jentry = read_jentry(container, 4)?;
            if jentry.type_code == CONTAINER_TAG {
                return Err(());
            }
            let end = 8usize.saturating_add(jentry.length as usize);
            let payload = container.get(8..end).ok_or(())?;
            decode_scalar_entry(jentry.type_code, payload, 0)?;
            Ok(())
        }
        ARRAY_CONTAINER_TAG => {
            let next_depth = enter_container(depth)?;
            let mut jentry_idx = 4usize;
            let mut payload_start = 4usize + 4 * len;
            for _ in 0..len {
                let jentry = read_jentry(container, jentry_idx)?;
                let payload_end = payload_start.saturating_add(jentry.length as usize);
                let payload = container.get(payload_start..payload_end).ok_or(())?;
                jentry_idx += 4;
                payload_start = payload_end;
                if jentry.type_code == CONTAINER_TAG {
                    validate_raw_container_in_place(payload, next_depth)?;
                } else {
                    decode_scalar_entry(jentry.type_code, payload, 0)?;
                }
            }
            Ok(())
        }
        OBJECT_CONTAINER_TAG => {
            let next_depth = enter_container(depth)?;
            let mut keys_len = 0usize;
            for i in 0..len {
                let kj = read_jentry(container, 4 + 4 * i)?;
                if kj.type_code != STRING_TAG {
                    return Err(());
                }
                keys_len = keys_len.saturating_add(kj.length as usize);
            }
            let mut key_jentry_idx = 4usize;
            let mut val_jentry_idx = 4usize + 4 * len;
            let mut key_payload_start = 4usize + 8 * len;
            let mut val_payload_start = key_payload_start.saturating_add(keys_len);
            for _ in 0..len {
                let kj = read_jentry(container, key_jentry_idx)?;
                let key_end = key_payload_start.saturating_add(kj.length as usize);
                let key_bytes = container.get(key_payload_start..key_end).ok_or(())?;
                validate_utf8(key_bytes)?;
                key_jentry_idx += 4;
                key_payload_start = key_end;

                let vj = read_jentry(container, val_jentry_idx)?;
                let val_end = val_payload_start.saturating_add(vj.length as usize);
                let val_bytes = container.get(val_payload_start..val_end).ok_or(())?;
                val_jentry_idx += 4;
                val_payload_start = val_end;

                if vj.type_code == CONTAINER_TAG {
                    validate_raw_container_in_place(val_bytes, next_depth)?;
                } else {
                    decode_scalar_entry(vj.type_code, val_bytes, 0)?;
                }
            }
            Ok(())
        }
        _ => Err(()),
    }
}

/// Walks a raw JSONB document with `ignore_array = true`, updating `trie`
/// incrementally and invoking `on_leaf(path_id, leaf)` for every leaf value.
///
/// Exact semantic equivalent of `RawJsonb::visit_scalar_key_values(true, ...)`,
/// without allocating `KeyPath` vectors, `String`s, or `JsonbValue` DOM trees.
pub(crate) fn visit_raw_jsonb_object_leaves<F>(
    row_bytes: &[u8],
    trie: &mut JsonbPathTrie,
    mut on_leaf: F,
) -> Result<(), ()>
where
    F: FnMut(u32, RawJsonbLeaf),
{
    let (header_type, len) = read_header(row_bytes)?;
    match header_type {
        SCALAR_CONTAINER_TAG => {
            let jentry = read_jentry(row_bytes, 4)?;
            if jentry.type_code == CONTAINER_TAG {
                return Err(());
            }
            let end = 8usize.saturating_add(jentry.length as usize);
            let payload = row_bytes.get(8..end).ok_or(())?;
            // `JsonbItem::from_raw_jsonb` validates UTF-8 strings at root; numbers
            // and extensions are not decoded when root path is empty.
            if jentry.type_code == STRING_TAG {
                validate_utf8(payload)?;
            } else if !matches!(
                jentry.type_code,
                NULL_TAG | TRUE_TAG | FALSE_TAG | NUMBER_TAG | EXTENSION_TAG
            ) {
                return Err(());
            }
            Ok(())
        }
        ARRAY_CONTAINER_TAG => Ok(()),
        OBJECT_CONTAINER_TAG => {
            if len == 0 {
                return Ok(());
            }
            walk_object_leaves_recursive(
                row_bytes,
                0,
                row_bytes.len(),
                len,
                ROOT_NODE_ID,
                0,
                trie,
                &mut on_leaf,
            )
        }
        _ => Err(()),
    }
}

#[allow(clippy::too_many_arguments)]
fn walk_object_leaves_recursive<F>(
    row_bytes: &[u8],
    obj_rel_offset: usize,
    obj_end: usize,
    len: usize,
    parent_node: u32,
    depth: usize,
    trie: &mut JsonbPathTrie,
    on_leaf: &mut F,
) -> Result<(), ()>
where
    F: FnMut(u32, RawJsonbLeaf),
{
    let next_depth = enter_container(depth)?;
    let obj = &row_bytes[obj_rel_offset..obj_end];

    // Match `Entries::object`: verify all key JEntries are strings and sum key lengths.
    let mut keys_len = 0usize;
    for i in 0..len {
        let kj = read_jentry(obj, 4 + 4 * i)?;
        if kj.type_code != STRING_TAG {
            return Err(());
        }
        keys_len = keys_len.saturating_add(kj.length as usize);
    }

    let mut key_jentry_idx = 4usize;
    let mut val_jentry_idx = 4usize + 4 * len;
    let mut key_payload_start = 4usize + 8 * len;
    let mut val_payload_start = key_payload_start.saturating_add(keys_len);

    for _ in 0..len {
        let kj = read_jentry(obj, key_jentry_idx)?;
        let key_end = key_payload_start.saturating_add(kj.length as usize);
        let key_bytes = obj.get(key_payload_start..key_end).ok_or(())?;
        let key_str = validate_utf8(key_bytes)?;
        key_jentry_idx += 4;
        key_payload_start = key_end;

        let vj = read_jentry(obj, val_jentry_idx)?;
        let val_end = val_payload_start.saturating_add(vj.length as usize);
        let val_bytes = obj.get(val_payload_start..val_end).ok_or(())?;
        let val_rel_offset = obj_rel_offset + val_payload_start;
        val_jentry_idx += 4;
        val_payload_start = val_end;

        let child_node = trie.get_or_insert_child(parent_node, key_str);

        if vj.type_code == CONTAINER_TAG {
            enter_container(next_depth)?;
            let (sub_type, sub_len) = read_header(val_bytes)?;
            match sub_type {
                OBJECT_CONTAINER_TAG if sub_len > 0 => {
                    walk_object_leaves_recursive(
                        row_bytes,
                        val_rel_offset,
                        val_rel_offset + val_bytes.len(),
                        sub_len,
                        child_node,
                        next_depth,
                        trie,
                        on_leaf,
                    )?;
                }
                SCALAR_CONTAINER_TAG => {
                    let inner_jentry = read_jentry(val_bytes, 4)?;
                    if inner_jentry.type_code == CONTAINER_TAG {
                        return Err(());
                    }
                    let inner_end = 8usize.saturating_add(inner_jentry.length as usize);
                    let inner_payload = val_bytes.get(8..inner_end).ok_or(())?;
                    let leaf = decode_scalar_entry(
                        inner_jentry.type_code,
                        inner_payload,
                        val_rel_offset + 8,
                    )?;
                    let path_id = trie.ensure_path_id(child_node);
                    on_leaf(path_id, leaf);
                }
                ARRAY_CONTAINER_TAG | OBJECT_CONTAINER_TAG => {
                    validate_raw_container_in_place(val_bytes, 0)?;
                    let path_id = trie.ensure_path_id(child_node);
                    on_leaf(path_id, RawJsonbLeaf::RawContainer {
                        rel_offset: val_rel_offset,
                        len: val_bytes.len() as u32,
                    });
                }
                _ => return Err(()),
            }
        } else {
            let leaf = decode_scalar_entry(vj.type_code, val_bytes, val_rel_offset)?;
            let path_id = trie.ensure_path_id(child_node);
            on_leaf(path_id, leaf);
        }
    }
    Ok(())
}

/// Fast path-only walker for `JsonPathStatisticsBuilder` (`ignore_array = true`).
///
/// Skips decoding numbers, extensions, and entire array subtrees in `O(1)` while
/// respecting `max_paths` so unbounded dynamic keys never grow the trie past the
/// configured statistics cap.
pub(crate) fn visit_raw_jsonb_object_paths_bounded(
    row_bytes: &[u8],
    trie: &mut JsonbPathTrie,
    counts: &mut Vec<u64>,
    complete: &mut bool,
    max_paths: usize,
) -> Result<(), ()> {
    let (header_type, len) = read_header(row_bytes)?;
    match header_type {
        SCALAR_CONTAINER_TAG => {
            let jentry = read_jentry(row_bytes, 4)?;
            if jentry.type_code == CONTAINER_TAG {
                return Err(());
            }
            let end = 8usize.saturating_add(jentry.length as usize);
            let payload = row_bytes.get(8..end).ok_or(())?;
            if jentry.type_code == STRING_TAG {
                validate_utf8(payload)?;
            } else if !matches!(
                jentry.type_code,
                NULL_TAG | TRUE_TAG | FALSE_TAG | NUMBER_TAG | EXTENSION_TAG
            ) {
                return Err(());
            }
            Ok(())
        }
        ARRAY_CONTAINER_TAG => Ok(()),
        OBJECT_CONTAINER_TAG => {
            if len == 0 {
                return Ok(());
            }
            walk_object_paths_bounded_recursive(
                row_bytes,
                Some(ROOT_NODE_ID),
                len,
                0,
                trie,
                counts,
                complete,
                max_paths,
            )
        }
        _ => Err(()),
    }
}

#[allow(clippy::too_many_arguments)]
fn walk_object_paths_bounded_recursive(
    obj: &[u8],
    parent_node: Option<u32>,
    len: usize,
    depth: usize,
    trie: &mut JsonbPathTrie,
    counts: &mut Vec<u64>,
    complete: &mut bool,
    max_paths: usize,
) -> Result<(), ()> {
    let next_depth = enter_container(depth)?;

    let mut keys_len = 0usize;
    for i in 0..len {
        let kj = read_jentry(obj, 4 + 4 * i)?;
        if kj.type_code != STRING_TAG {
            return Err(());
        }
        keys_len = keys_len.saturating_add(kj.length as usize);
    }

    let mut key_jentry_idx = 4usize;
    let mut val_jentry_idx = 4usize + 4 * len;
    let mut key_payload_start = 4usize + 8 * len;
    let mut val_payload_start = key_payload_start.saturating_add(keys_len);

    for _ in 0..len {
        let kj = read_jentry(obj, key_jentry_idx)?;
        let key_end = key_payload_start.saturating_add(kj.length as usize);
        let key_bytes = obj.get(key_payload_start..key_end).ok_or(())?;
        let key_str = validate_utf8(key_bytes)?;
        key_jentry_idx += 4;
        key_payload_start = key_end;

        let vj = read_jentry(obj, val_jentry_idx)?;
        let val_end = val_payload_start.saturating_add(vj.length as usize);
        let val_bytes = obj.get(val_payload_start..val_end).ok_or(())?;
        val_jentry_idx += 4;
        val_payload_start = val_end;

        // Validate value entry type / string UTF-8 to match `ObjectIterator` error behavior.
        match vj.type_code {
            NULL_TAG | TRUE_TAG | FALSE_TAG | NUMBER_TAG | EXTENSION_TAG => {}
            STRING_TAG => {
                validate_utf8(val_bytes)?;
            }
            CONTAINER_TAG => {}
            _ => return Err(()),
        }

        let child_node = match parent_node {
            Some(parent) if trie.num_paths() < max_paths => {
                Some(trie.get_or_insert_child(parent, key_str))
            }
            Some(parent) => trie.find_child(parent, key_str),
            None => None,
        };

        if vj.type_code == CONTAINER_TAG {
            enter_container(next_depth)?;
            let (sub_type, sub_len) = read_header(val_bytes)?;
            if sub_type == OBJECT_CONTAINER_TAG && sub_len > 0 {
                walk_object_paths_bounded_recursive(
                    val_bytes, child_node, sub_len, next_depth, trie, counts, complete, max_paths,
                )?;
                continue;
            }
        }

        match child_node {
            Some(node) => {
                if let Some(pid) = trie.path_id(node) {
                    counts[pid as usize] += 1;
                } else if trie.num_paths() < max_paths {
                    let pid = trie.ensure_path_id(node);
                    debug_assert_eq!(pid as usize, counts.len());
                    counts.push(1);
                } else {
                    *complete = false;
                }
            }
            None => {
                *complete = false;
            }
        }
    }
    Ok(())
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
        let observed: Vec<(String, RawJsonbLeaf)> = raw_observed
            .into_iter()
            .map(|(pid, leaf)| (trie.canonical_path(pid), leaf))
            .collect();

        let mut expected_paths = Vec::new();
        jsonb::RawJsonb::new(&bytes)
            .visit_scalar_key_values(true, |kps, _val| {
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

        // Verify `variations`, `empty_obj`, and `empty_arr` were sliced zero-copy as RawContainer.
        for (path, leaf) in &observed {
            if matches!(path.as_str(), "variations" | "empty_obj" | "empty_arr") {
                let RawJsonbLeaf::RawContainer { rel_offset, len } = *leaf else {
                    panic!("expected RawContainer for {path}, got {leaf:?}");
                };
                let slice = &bytes[rel_offset..rel_offset + len as usize];
                assert!(jsonb::RawJsonb::new(slice).to_value().is_ok());
            }
        }

        // Root scalars and root arrays emit zero leaves without failing.
        for root_doc in ["123", "\"root_str\"", "[1, 2, 3]", "{}"] {
            let root_bytes = root_doc.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
            let mut count = 0usize;
            visit_raw_jsonb_object_leaves(&root_bytes, &mut trie, |_, _| count += 1).unwrap();
            assert_eq!(count, 0);
        }

        // Corrupt nested array inside object must return Err(()) so VirtualColumnBuilder rolls back.
        let mut corrupt = r#"{"ok": 1, "arr": [1, "unterminated"]}"#
            .parse::<jsonb::OwnedJsonb>()
            .unwrap()
            .to_vec();
        corrupt.pop();
        assert!(visit_raw_jsonb_object_leaves(&corrupt, &mut trie, |_, _| {}).is_err());
    }
}
