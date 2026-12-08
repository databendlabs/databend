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

//! The group keys of an `AggregateHashTable`, whatever their types and the shape of the blocks
//! that bring them: the table holds one group per distinct key, gives back the keys it was
//! given, and does not depend on how the keys are represented, batched or combined.

#![allow(clippy::arc_with_non_send_sync)]

use std::sync::Arc;

use bumpalo::Bump;
use databend_common_expression::AggregateHashTable;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::HashTableConfig;
use databend_common_expression::PayloadFlushState;
use databend_common_expression::ProbeState;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::RandomOptions;
use databend_common_expression::Scalar;
use databend_common_expression::types::AggregateStateDataType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::DictColumn;
use databend_common_expression::types::EncodedColumn;
use databend_common_expression::types::ForColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::VectorDataType;
use proptest::prelude::*;

const MAX_KEYS: usize = 4;
const MAX_POOL: usize = 4;
const MAX_BATCHES: usize = 4;
const MAX_BATCH_ROWS: usize = 40;

/// How a key column of a batch is given to the table.
#[derive(Debug, Clone, Copy)]
enum Shape {
    Full,
    /// The first value of the batch, for all its rows.
    Const,
    /// Dictionary or frame of reference encoded, full if the column cannot be.
    Encoded,
}

#[derive(Debug, Clone)]
struct Batch {
    /// The value of each key column, by row, as an index into the pool of the column.
    picks: Vec<Vec<usize>>,
    shapes: Vec<Shape>,
}

#[derive(Debug, Clone)]
struct Case {
    types: Vec<DataType>,
    seed: u64,
    pool_size: usize,
    batches: Vec<Batch>,
}

fn leaf_type() -> impl Strategy<Value = DataType> {
    let numbers = [
        NumberDataType::UInt8,
        NumberDataType::UInt16,
        NumberDataType::UInt32,
        NumberDataType::UInt64,
        NumberDataType::Int8,
        NumberDataType::Int16,
        NumberDataType::Int32,
        NumberDataType::Int64,
        NumberDataType::Float32,
        NumberDataType::Float64,
    ];
    prop_oneof![
        Just(DataType::Null),
        Just(DataType::EmptyArray),
        Just(DataType::EmptyMap),
        Just(DataType::Boolean),
        Just(DataType::String),
        Just(DataType::Binary),
        Just(DataType::Bitmap),
        Just(DataType::Variant),
        Just(DataType::Geometry),
        Just(DataType::Geography),
        Just(DataType::Timestamp),
        Just(DataType::TimestampNtz),
        Just(DataType::TimestampTz),
        Just(DataType::Date),
        Just(DataType::Interval),
        prop::sample::select(numbers.to_vec()).prop_map(DataType::Number),
        prop::sample::select(vec![(10, 2), (30, 3), (60, 4)])
            .prop_map(|(p, s)| DataType::Decimal(DecimalSize::new_unchecked(p, s))),
        prop::sample::select(vec![VectorDataType::Int8(2), VectorDataType::Float32(3)])
            .prop_map(DataType::Vector),
    ]
}

/// A state stored as the type.
fn aggregate_state(state_type: DataType) -> DataType {
    DataType::AggregateState(Box::new(AggregateStateDataType {
        function_name: "sum".to_string(),
        params: vec![],
        argument_types: vec![],
        state_type: Box::new(state_type),
        state_version: 0,
    }))
}

fn key_type() -> impl Strategy<Value = DataType> {
    let data_type = leaf_type().prop_recursive(2, 6, 2, |inner| {
        prop_oneof![
            inner.clone().prop_map(|ty| ty.wrap_nullable()),
            inner.clone().prop_map(|ty| DataType::Array(Box::new(ty))),
            prop::collection::vec(inner, 1..=2).prop_map(DataType::Tuple),
        ]
    });
    // A state is a column of its own, not a field of another value. Its state type is not
    // nullable, and not `Null`: the group hash of a constant reads such a state as a non null
    // value.
    let data_type = (data_type, any::<bool>(), any::<bool>()).prop_map(|(ty, state, nullable)| {
        let ty = match ty.remove_nullable() {
            DataType::Null => ty,
            state_type if state => aggregate_state(state_type),
            _ => ty,
        };
        if nullable { ty.wrap_nullable() } else { ty }
    });
    // An opaque value has no default, so it cannot be nested or nullable. `Opaque(1)` does not
    // fit the row: its slot is 8 bytes, it is written as the 12 bytes of a serialized value.
    prop_oneof![
        9 => data_type,
        1 => (2..=3_usize).prop_map(DataType::Opaque),
    ]
}

fn shape() -> impl Strategy<Value = Shape> {
    prop_oneof![Just(Shape::Full), Just(Shape::Const), Just(Shape::Encoded)]
}

fn case() -> impl Strategy<Value = Case> {
    (
        prop::collection::vec(key_type(), 1..=MAX_KEYS),
        any::<u64>(),
        1..=MAX_POOL,
    )
        .prop_flat_map(|(types, seed, pool_size)| {
            let keys = types.len();
            let batch = (1..=MAX_BATCH_ROWS).prop_flat_map(move |rows| {
                (
                    prop::collection::vec(
                        prop::collection::vec(0..pool_size, rows..=rows),
                        keys..=keys,
                    ),
                    prop::collection::vec(shape(), keys..=keys),
                )
                    .prop_map(|(picks, shapes)| Batch { picks, shapes })
            });
            (
                Just(types),
                Just(seed),
                Just(pool_size),
                prop::collection::vec(batch, 1..=MAX_BATCHES),
            )
        })
        .prop_map(|(types, seed, pool_size, batches)| Case {
            types,
            seed,
            pool_size,
            batches,
        })
}

impl Case {
    /// The values a key column takes its values from.
    fn pools(&self) -> Vec<Column> {
        self.types
            .iter()
            .enumerate()
            .map(|(i, ty)| {
                Column::random(
                    ty,
                    self.pool_size,
                    Some(RandomOptions {
                        seed: Some(self.seed.wrapping_add(i as u64)),
                        min_string_len: 0,
                        max_string_len: 3,
                        max_array_len: 2,
                    }),
                )
            })
            .collect()
    }

    /// The blocks of the batches, in their shapes, and as full columns.
    fn blocks(&self) -> Vec<(DataBlock, DataBlock)> {
        let pools = self.pools();
        self.batches
            .iter()
            .map(|batch| {
                let rows = batch.picks[0].len();
                let (shaped, full) = self
                    .types
                    .iter()
                    .zip(&pools)
                    .zip(batch.picks.iter().zip(&batch.shapes))
                    .map(|((ty, pool), (picks, shape))| {
                        let value = |i: usize| pool.index(i).unwrap();
                        let mut builder = ColumnBuilder::with_capacity(ty, rows);
                        for &pick in picks {
                            match shape {
                                Shape::Const => builder.push(value(picks[0])),
                                _ => builder.push(value(pick)),
                            }
                        }
                        let full = builder.build();
                        let shaped = match shape {
                            Shape::Full => BlockEntry::from(full.clone()),
                            Shape::Const => BlockEntry::new_const_column(
                                ty.clone(),
                                value(picks[0]).to_owned(),
                                rows,
                            ),
                            Shape::Encoded => BlockEntry::from(encode(&full)),
                        };
                        (shaped, BlockEntry::from(full))
                    })
                    .unzip::<_, _, Vec<_>, Vec<_>>();
                (DataBlock::new(shaped, rows), DataBlock::new(full, rows))
            })
            .collect()
    }

    fn new_table(&self) -> AggregateHashTable {
        AggregateHashTable::new(
            self.types.clone(),
            vec![],
            HashTableConfig::default(),
            Arc::new(Bump::new()),
        )
    }
}

fn encode(column: &Column) -> Column {
    if let Some(c) = DictColumn::try_encode(column, 1 << 16) {
        Column::Encoded(Box::new(EncodedColumn::Dict(c)))
    } else if let Some(c) = ForColumn::try_encode(column) {
        Column::Encoded(Box::new(EncodedColumn::For(c)))
    } else {
        column.clone()
    }
}

/// Adds the groups of the block, returns the number of new groups.
fn add(table: &mut AggregateHashTable, block: &DataBlock) -> usize {
    table
        .add_groups(
            &mut ProbeState::default(),
            ProjectedBlock::from(block.columns()),
            &[],
            (&[]).into(),
            block.num_rows(),
        )
        .unwrap()
}

fn rows(block: &DataBlock) -> Vec<Vec<Scalar>> {
    let columns = block
        .columns()
        .iter()
        .map(|entry| entry.to_column())
        .collect::<Vec<_>>();
    (0..block.num_rows())
        .map(|row| {
            columns
                .iter()
                .map(|column| column.index(row).unwrap().to_owned())
                .collect()
        })
        .collect()
}

/// Rows, in any order.
#[derive(Debug)]
struct Keys(Vec<Vec<Scalar>>);

impl PartialEq for Keys {
    fn eq(&self, other: &Self) -> bool {
        let within = |a: &Self, b: &Self| a.0.iter().all(|row| b.0.contains(row));
        self.0.len() == other.0.len() && within(self, other) && within(other, self)
    }
}

/// The keys of the groups of the table.
fn keys(table: &AggregateHashTable) -> Keys {
    Keys(rows(&table.payload.aggregate_flush_all().unwrap()))
}

/// The distinct rows of the blocks.
fn distinct(blocks: &[DataBlock]) -> Keys {
    let mut distinct: Vec<Vec<Scalar>> = vec![];
    for row in blocks.iter().flat_map(rows) {
        if !distinct.contains(&row) {
            distinct.push(row);
        }
    }
    Keys(distinct)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn test_group_keys(case in case()) {
        let (shaped, full): (Vec<_>, Vec<_>) = case.blocks().into_iter().unzip();
        let expected = distinct(&full);

        // One group per distinct key, keeping the key.
        let mut table = case.new_table();
        for block in &full {
            add(&mut table, block);
        }
        prop_assert_eq!(table.payload.len(), expected.0.len());
        prop_assert_eq!(&keys(&table), &expected);

        // The keys it gives back are its keys.
        let flushed = table.payload.aggregate_flush_all().unwrap();
        prop_assert_eq!(add(&mut table, &flushed), 0);
        prop_assert_eq!(table.payload.len(), expected.0.len());

        // Constant and encoded columns are their values.
        let mut shaped_table = case.new_table();
        for block in &shaped {
            add(&mut shaped_table, block);
        }
        prop_assert_eq!(&keys(&shaped_table), &expected);

        // Combining tables, into new groups then into the groups they made, is adding their rows.
        let partials = shaped
            .iter()
            .map(|block| {
                let mut partial = case.new_table();
                add(&mut partial, block);
                partial
            })
            .collect::<Vec<_>>();
        let mut combined = case.new_table();
        let mut flush_state = PayloadFlushState::default();
        for _ in 0..2 {
            for partial in &partials {
                combined
                    .combine_payloads(&partial.payload, &mut flush_state)
                    .unwrap();
            }
            prop_assert_eq!(&keys(&combined), &expected);
        }
    }
}
