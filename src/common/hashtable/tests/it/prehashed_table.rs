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

use databend_common_hashtable::PrehashedKey;
use databend_common_hashtable::PrehashedTable;

#[test]
fn test_prehashed_table_counts_distinct_keys_across_growth() {
    let mut set = PrehashedTable::<u64, ()>::with_slots(0);
    let mix = |key: u64| key.wrapping_mul(0x9e3779b97f4a7c15);
    let mut hashes = (0..10_000u64).map(mix).collect::<Vec<_>>();
    hashes.extend((0..10_000u64).rev().map(mix));
    // The key that marks empty slots, and one placed in the last slots at every size.
    hashes.extend([u64::EMPTY, u64::EMPTY, u64::MAX - 1, u64::MAX - 1]);
    let mut inserted = 0;
    set.insert_all(&hashes, &hashes, |_| inserted += 1);
    assert_eq!(inserted, 10_002);
    assert_eq!(set.len(), 10_002);
    assert!(set.capacity() >= 2 * set.len());
    assert_eq!(set.iter().count(), 10_002);

    // A reset keeps no key.
    set.reset(64);
    assert!(set.is_empty());
    assert_eq!(set.iter().count(), 0);
}

#[test]
fn test_prehashed_table_values_add_up() {
    let mut counts = PrehashedTable::<u64, u64>::with_slots(0);
    for key in (0..1000u64).chain(0..1000).chain([u64::EMPTY]) {
        *counts.value_mut(key) += 1;
    }
    assert_eq!(counts.len(), 1001);
    assert!(
        counts
            .iter()
            .all(|(key, count)| count == if key == u64::EMPTY { 1 } else { 2 })
    );
}
