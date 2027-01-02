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

//! Filter the entries visible to `BlockMeta`'s existing `col_stats` decoder.
//! The derived decoder still owns field defaults, duplicate detection and all
//! other fields. In particular, physical column locations are never projected.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use databend_common_expression::ColumnId;
use serde::Deserialize;
use serde::Deserializer;
use serde::de::DeserializeSeed;
use serde::de::IgnoredAny;
use serde::de::IntoDeserializer;
use serde::de::MapAccess;
use serde::de::SeqAccess;
use serde::de::Visitor;
use serde::de::value::MapAccessDeserializer;
use serde::de::value::SeqAccessDeserializer;

use crate::meta::BlockMeta;
use crate::meta::format::MAX_SEGMENT_BLOCK_NUMBER;

pub(super) fn decode(
    bytes: &[u8],
    columns: &HashSet<ColumnId>,
) -> Result<Vec<Arc<BlockMeta>>, rmp_serde::decode::Error> {
    let mut de = rmp_serde::Deserializer::from_read_ref(bytes);
    de.deserialize_seq(Blocks(columns))
}

struct Blocks<'a>(&'a HashSet<ColumnId>);

impl<'de> Visitor<'de> for Blocks<'_> {
    type Value = Vec<Arc<BlockMeta>>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a sequence of block metadata")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let capacity = seq.size_hint().unwrap_or(0).min(MAX_SEGMENT_BLOCK_NUMBER);
        let mut blocks = Vec::with_capacity(capacity);
        while let Some(block) = seq.next_element_seed(Block(self.0))? {
            blocks.push(Arc::new(block));
        }
        Ok(blocks)
    }
}

struct Block<'a>(&'a HashSet<ColumnId>);

impl<'de> DeserializeSeed<'de> for Block<'_> {
    type Value = BlockMeta;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<BlockMeta, D::Error> {
        de.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for Block<'_> {
    type Value = BlockMeta;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("block metadata")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<BlockMeta, A::Error> {
        BlockMeta::deserialize(MapAccessDeserializer::new(BlockFields {
            map,
            columns: self.0,
            is_stats: false,
        }))
    }

    // Positional encodings have no field names. Don't assume a field offset.
    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<BlockMeta, A::Error> {
        BlockMeta::deserialize(SeqAccessDeserializer::new(seq))
    }
}

struct BlockFields<'a, A> {
    map: A,
    columns: &'a HashSet<ColumnId>,
    is_stats: bool,
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for BlockFields<'_, A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, A::Error> {
        let Some(name) = self.map.next_key::<&str>()? else {
            return Ok(None);
        };
        self.is_stats = name == "col_stats";
        seed.deserialize(name.into_deserializer()).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, A::Error> {
        if self.is_stats {
            self.map.next_value_seed(StatsMap {
                columns: self.columns,
                inner: seed,
            })
        } else {
            self.map.next_value_seed(seed)
        }
    }
}

struct StatsMap<'a, T> {
    columns: &'a HashSet<ColumnId>,
    inner: T,
}

impl<'de, S: DeserializeSeed<'de>> DeserializeSeed<'de> for StatsMap<'_, S> {
    type Value = S::Value;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<S::Value, D::Error> {
        de.deserialize_map(self)
    }
}

impl<'de, S: DeserializeSeed<'de>> Visitor<'de> for StatsMap<'_, S> {
    type Value = S::Value;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("column statistics keyed by column id")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<S::Value, A::Error> {
        self.inner.deserialize(MapAccessDeserializer::new(StatsMap {
            columns: self.columns,
            inner: map,
        }))
    }
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for StatsMap<'_, A> {
    type Error = A::Error;

    fn size_hint(&self) -> Option<usize> {
        self.inner.size_hint().map(|n| n.min(self.columns.len()))
    }

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, A::Error> {
        while let Some(id) = self.inner.next_key::<ColumnId>()? {
            if self.columns.contains(&id) {
                return seed.deserialize(id.into_deserializer()).map(Some);
            }
            self.inner.next_value::<IgnoredAny>()?;
        }
        Ok(None)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, A::Error> {
        self.inner.next_value_seed(seed)
    }
}
