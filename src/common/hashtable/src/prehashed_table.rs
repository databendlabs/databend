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

//! An open addressing hash table of fixed-size keys that are, or hold, their own hash, as the
//! keys of `COUNT(DISTINCT)` that a bijection mapped to hashes. It stores no hash and never
//! rehashes a key, writes its empty slots when it allocates them, and inserts a batch of keys
//! with prefetching.

/// A key of [`PrehashedTable`] that is its own hash, or holds one, already mixed.
pub trait PrehashedKey: Copy + Eq {
    /// Marks an empty slot. Not zero, so that the slots are not allocated zeroed: the first write
    /// to a lazily zeroed page copies the shared zero page, and every copy flushes the TLBs of
    /// all the threads of the process.
    const EMPTY: Self;

    /// The hash that places the key: the table takes its low 32 bits.
    fn slot_hash(&self) -> u64;
}

/// A hash, already mixed.
impl PrehashedKey for u64 {
    const EMPTY: Self = u64::MAX;

    #[inline(always)]
    fn slot_hash(&self) -> u64 {
        *self
    }
}

/// An open addressing hash table with linear probing. It places a key by the low 32 bits of its
/// hash, scaled to any number of slots, and grows before it is more than half full.
pub struct PrehashedTable<K: PrehashedKey, V: Copy + Default> {
    slots: Vec<(K, V)>,
    len: usize,
    /// The value of `K::EMPTY`, which no slot can hold.
    empty: Option<V>,
}

impl<K: PrehashedKey, V: Copy + Default> PrehashedTable<K, V> {
    /// Prefetching the slot of the key this many keys ahead hides most memory latency of a
    /// table that exceeds the caches.
    const PREFETCH_DISTANCE: usize = 16;

    /// The most slots: an index is scaled from 32 bits.
    const MAX_SLOTS: usize = 1 << 32;

    pub fn with_slots(slots: usize) -> Self {
        PrehashedTable {
            slots: vec![(K::EMPTY, V::default()); slots.clamp(16, Self::MAX_SLOTS)],
            len: 0,
            empty: None,
        }
    }

    /// The first slot to probe for a hash, among `slots`.
    #[inline(always)]
    fn index_of(hash: u64, slots: usize) -> usize {
        ((hash as u32 as u64 * slots as u64) >> 32) as usize
    }

    pub fn len(&self) -> usize {
        self.len + self.empty.is_some() as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The slots of the table.
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// Empties the table, to `slots` slots unless it has between them and four times as many.
    pub fn reset(&mut self, slots: usize) {
        let slots = slots.clamp(16, Self::MAX_SLOTS);
        if self.slots.len() < slots || self.slots.len() > slots * 4 {
            self.slots = vec![(K::EMPTY, V::default()); slots];
        } else {
            self.slots.fill((K::EMPTY, V::default()));
        }
        self.len = 0;
        self.empty = None;
    }

    /// The value of `key`, inserted with the default value if absent.
    #[inline(always)]
    pub fn value_mut(&mut self, key: K) -> &mut V {
        self.entry(key, key.slot_hash()).0
    }

    /// The value of `key` whose `slot_hash` is `hash`, inserted with the default value if
    /// absent, and whether it was inserted.
    #[inline(always)]
    pub fn entry(&mut self, key: K, hash: u64) -> (&mut V, bool) {
        if key == K::EMPTY {
            let inserted = self.empty.is_none();
            return (self.empty.get_or_insert_with(V::default), inserted);
        }
        if (self.len + 1) * 2 > self.slots.len() {
            self.grow();
        }
        let slots = self.slots.len();
        let mut index = Self::index_of(hash, slots);
        let inserted = loop {
            // SAFETY: `index_of` and the wrap below keep `index` below `slots`.
            let slot = unsafe { self.slots.get_unchecked_mut(index) };
            if slot.0 == K::EMPTY {
                slot.0 = key;
                self.len += 1;
                break true;
            }
            if slot.0 == key {
                break false;
            }
            index += 1;
            if index == slots {
                index = 0;
            }
        };
        // SAFETY: as above.
        (
            unsafe { &mut self.slots.get_unchecked_mut(index).1 },
            inserted,
        )
    }

    /// Hints the CPU to load the slot of a key whose `slot_hash` is `hash`.
    #[inline(always)]
    fn prefetch(&self, hash: u64) {
        // SAFETY: `index_of` is below `slots.len()`.
        let slot = unsafe {
            self.slots
                .get_unchecked(Self::index_of(hash, self.slots.len()))
        };
        #[cfg(target_arch = "x86_64")]
        // SAFETY: a prefetch is only a hint, of a valid address.
        unsafe {
            use std::arch::x86_64::_MM_HINT_T0;
            use std::arch::x86_64::_mm_prefetch;
            _mm_prefetch::<_MM_HINT_T0>(slot as *const (K, V) as *const i8);
        }
        #[cfg(not(target_arch = "x86_64"))]
        let _ = slot;
    }

    fn grow(&mut self) {
        let slots = (self.slots.len() * 2).min(Self::MAX_SLOTS);
        let old = std::mem::replace(&mut self.slots, vec![(K::EMPTY, V::default()); slots]);
        for (key, value) in old.into_iter().filter(|(key, _)| *key != K::EMPTY) {
            let mut index = Self::index_of(key.slot_hash(), slots);
            while self.slots[index].0 != K::EMPTY {
                index = (index + 1) % slots;
            }
            self.slots[index] = (key, value);
        }
    }

    /// The keys and values, in the order of their slots.
    ///
    /// Do not insert them in this order into a table that grows and places its keys by the same
    /// `slot_hash`: they would fill its first slots and each insertion would probe past all the
    /// others. Size that table for them first, or give its keys another hash.
    pub fn iter(&self) -> impl Iterator<Item = (K, V)> + '_ {
        let empty = self.empty.map(|value| (K::EMPTY, value));
        self.slots
            .iter()
            .copied()
            .filter(|(key, _)| *key != K::EMPTY)
            .chain(empty)
    }
}

impl<K: PrehashedKey> PrehashedTable<K, ()> {
    /// Inserts `keys` whose `slot_hash` are `hashes`, and calls `inserted` with each key that
    /// was absent.
    pub fn insert_all(&mut self, keys: &[K], hashes: &[u64], mut inserted: impl FnMut(K)) {
        for (i, (key, hash)) in keys.iter().zip(hashes).enumerate() {
            if let Some(ahead) = hashes.get(i + Self::PREFETCH_DISTANCE) {
                self.prefetch(*ahead);
            }
            if self.entry(*key, *hash).1 {
                inserted(*key);
            }
        }
    }
}
