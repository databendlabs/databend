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

use databend_common_expression::FixedKey;
use databend_common_expression::HashMethodFixedKeys;
use databend_common_expression::HashMethodSerializer;
use databend_common_expression::HashMethodSingleBinary;
use databend_common_hashtable::HashtableKeyable;
use ethnum::U256;

use crate::pipelines::processors::transforms::hash_join_table::BinaryHashJoinHashMap;
use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashMap;

pub type UniqueSerializerHashJoinHashTable = SerializerHashJoinHashTable<true>;
pub type UniqueSingleBinaryHashJoinHashTable = SingleBinaryHashJoinHashTable<true>;
pub type UniqueFixedKeyHashJoinHashTable<T> = FixedKeyHashJoinHashTable<T, true>;

pub struct SerializerHashJoinHashTable<const UNIQUE: bool = false> {
    pub(crate) hash_table: BinaryHashJoinHashMap<UNIQUE>,
    pub(crate) hash_method: HashMethodSerializer,
}

pub struct SingleBinaryHashJoinHashTable<const UNIQUE: bool = false> {
    pub(crate) hash_table: BinaryHashJoinHashMap<UNIQUE>,
    pub(crate) hash_method: HashMethodSingleBinary,
}

pub struct FixedKeyHashJoinHashTable<T: HashtableKeyable + FixedKey, const UNIQUE: bool = false> {
    pub(crate) hash_table: HashJoinHashMap<T, UNIQUE>,
    pub(crate) hash_method: HashMethodFixedKeys<T>,
}

pub enum HashJoinHashTable {
    Null,
    Serializer(SerializerHashJoinHashTable),
    UniqueSerializer(UniqueSerializerHashJoinHashTable),
    SingleBinary(SingleBinaryHashJoinHashTable),
    UniqueSingleBinary(UniqueSingleBinaryHashJoinHashTable),
    KeysU8(FixedKeyHashJoinHashTable<u8>),
    UniqueKeysU8(UniqueFixedKeyHashJoinHashTable<u8>),
    KeysU16(FixedKeyHashJoinHashTable<u16>),
    UniqueKeysU16(UniqueFixedKeyHashJoinHashTable<u16>),
    KeysU32(FixedKeyHashJoinHashTable<u32>),
    UniqueKeysU32(UniqueFixedKeyHashJoinHashTable<u32>),
    KeysU64(FixedKeyHashJoinHashTable<u64>),
    UniqueKeysU64(UniqueFixedKeyHashJoinHashTable<u64>),
    KeysU128(FixedKeyHashJoinHashTable<u128>),
    UniqueKeysU128(UniqueFixedKeyHashJoinHashTable<u128>),
    KeysU256(FixedKeyHashJoinHashTable<U256>),
    UniqueKeysU256(UniqueFixedKeyHashJoinHashTable<U256>),
}
