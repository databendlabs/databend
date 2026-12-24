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
use databend_common_expression::FromData;
use databend_common_expression::HashTableConfig;
use databend_common_expression::PayloadFlushState;
use databend_common_expression::ProbeState;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::RandomOptions;
use databend_common_expression::Scalar;
use databend_common_expression::types::ALL_NUMERICS_TYPES;
use databend_common_expression::types::AggregateStateDataType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::DictColumn;
use databend_common_expression::types::EncodedColumn;
use databend_common_expression::types::ForColumn;
use databend_common_expression::types::OpaqueType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::VariantType;
use databend_common_expression::types::VectorDataType;
use databend_common_expression::with_opaque_size;
use proptest::prelude::*;
use proptest::test_runner::TestCaseResult;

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
    /// Dictionary encoded when supported, full otherwise.
    Dict,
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

fn leaf_types() -> Vec<DataType> {
    let mut types = vec![
        DataType::Null,
        DataType::EmptyArray,
        DataType::EmptyMap,
        DataType::Boolean,
        DataType::String,
        DataType::Binary,
        DataType::Bitmap,
        DataType::Variant,
        DataType::Geometry,
        DataType::Geography,
        DataType::Timestamp,
        DataType::TimestampNtz,
        DataType::TimestampTz,
        DataType::Date,
        DataType::Interval,
        DataType::Vector(VectorDataType::Int8(2)),
        DataType::Vector(VectorDataType::Float32(3)),
    ];
    types.extend(ALL_NUMERICS_TYPES.iter().copied().map(DataType::Number));
    types.extend(
        [(10, 2), (30, 3), (60, 4)]
            .into_iter()
            .map(|(p, s)| DataType::Decimal(DecimalSize::new_unchecked(p, s))),
    );
    types.extend((1..=6).map(DataType::Opaque));
    types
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
    let data_type = prop::sample::select(leaf_types()).prop_recursive(2, 6, 2, |inner| {
        prop_oneof![
            inner.clone().prop_map(|ty| ty.wrap_nullable()),
            inner.clone().prop_map(|ty| DataType::Array(Box::new(ty))),
            prop::collection::vec(inner, 1..=2).prop_map(DataType::Tuple),
        ]
    });
    // A state is a column of its own, not a field of another value. Its state type is not
    // nullable, and not `Null`, the server never makes such states.
    (data_type, any::<bool>(), any::<bool>()).prop_map(|(ty, state, nullable)| {
        let ty = match ty.remove_nullable() {
            DataType::Null => ty,
            state_type if state => aggregate_state(state_type),
            _ => ty,
        };
        if nullable { ty.wrap_nullable() } else { ty }
    })
}

fn shape() -> impl Strategy<Value = Shape> {
    prop_oneof![Just(Shape::Full), Just(Shape::Const), Just(Shape::Dict)]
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
                            Shape::Dict => DictColumn::try_encode(&full, MAX_POOL)
                                .map(|dict| Column::Encoded(Box::new(EncodedColumn::Dict(dict))))
                                .unwrap_or_else(|| full.clone())
                                .into(),
                        };
                        (shaped, BlockEntry::from(full))
                    })
                    .unzip::<_, _, Vec<_>, Vec<_>>();
                (DataBlock::new(shaped, rows), DataBlock::new(full, rows))
            })
            .collect()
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

fn check_group_keys(types: &[DataType], blocks: Vec<(DataBlock, DataBlock)>) -> TestCaseResult {
    let new_table = || {
        AggregateHashTable::new(
            types.to_vec(),
            vec![],
            HashTableConfig::default(),
            Arc::new(Bump::new()),
        )
    };
    let (shaped, full): (Vec<_>, Vec<_>) = blocks.into_iter().unzip();
    let expected = distinct(&full);

    // One group per distinct key, keeping the key.
    let mut table = new_table();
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
    let mut shaped_table = new_table();
    for block in &shaped {
        add(&mut shaped_table, block);
    }
    prop_assert_eq!(&keys(&shaped_table), &expected);
    for (shaped, full) in shaped.iter().zip(&full) {
        prop_assert_eq!(add(&mut table, shaped), 0);
        prop_assert_eq!(add(&mut shaped_table, full), 0);
    }

    // Combining tables, into new groups then into the groups they made, is adding their rows.
    let partials = shaped
        .iter()
        .map(|block| {
            let mut partial = new_table();
            add(&mut partial, block);
            partial
        })
        .collect::<Vec<_>>();
    let mut combined = new_table();
    let mut flush_state = PayloadFlushState::default();
    for _ in 0..2 {
        for partial in &partials {
            combined
                .combine_payloads(&partial.payload, &mut flush_state)
                .unwrap();
        }
        prop_assert_eq!(&keys(&combined), &expected);
    }
    Ok(())
}

#[test]
fn test_group_key_layouts() {
    // Each leaf layout and wrapper runs on every invocation, regardless of the proptest seed.
    for leaf in leaf_types() {
        let samples = match &leaf {
            DataType::Binary => BinaryType::from_data(vec![&b""[..], &b"\xff"[..]]),
            DataType::String => StringType::from_data(vec!["", "é"]),
            DataType::Variant => VariantType::from_data(
                [b"1", b"2"]
                    .map(|text| jsonb::parse_value(text).unwrap().to_vec().unwrap())
                    .to_vec(),
            ),
            DataType::Opaque(width) => with_opaque_size!(|N| match *width {
                N => {
                    let a = [0; N];
                    let mut b = a;
                    b[N - 1] = 1;
                    OpaqueType::<N>::upcast_column(vec![a, b].into())
                }
                _ => unreachable!(),
            }),
            _ => Column::random(
                &leaf,
                2,
                Some(RandomOptions {
                    seed: Some(42),
                    ..RandomOptions::default()
                }),
            ),
        };
        let mut types = vec![leaf.clone()];
        if leaf != DataType::Null {
            let state = aggregate_state(leaf.clone());
            types.extend([leaf.wrap_nullable(), state.clone(), state.wrap_nullable()]);
        }
        for ty in types {
            check_group_keys(
                &[ty.clone(), UInt64Type::data_type()],
                layout_blocks(&ty, &samples),
            )
            .unwrap_or_else(|err| panic!("{ty:?}: {err}"));
        }
    }
}

fn layout_blocks(ty: &DataType, samples: &Column) -> Vec<(DataBlock, DataBlock)> {
    let a = samples.index(0).unwrap();
    let b = samples.index(1).unwrap();
    let mut keys = ColumnBuilder::with_capacity(ty, 4);
    keys.push(a.clone());
    keys.push(b);
    keys.push(a.clone());
    keys.push(if ty.is_nullable() {
        Scalar::Null.as_ref()
    } else {
        a.clone()
    });
    let keys = keys.build();
    // Reuse one key with two tags to detect overlap with its neighboring slot.
    let tags = UInt64Type::from_data(vec![7, 7, 8, 7]);
    let full = DataBlock::new_from_columns(vec![keys.clone(), tags.clone()]);
    let dict = DictColumn::try_encode(&tags, 2).unwrap();
    let frame = ForColumn::try_encode(&tags).unwrap();
    let encoded = [EncodedColumn::Dict(dict), EncodedColumn::For(frame)];
    let mut blocks = vec![(full.clone(), full.clone())];
    blocks.extend(encoded.map(|tags| {
        let block =
            DataBlock::new_from_columns(vec![keys.clone(), Column::Encoded(Box::new(tags))]);
        (block, full.clone())
    }));

    let mut const_keys = vec![a.to_owned()];
    if ty.is_nullable() {
        const_keys.push(Scalar::Null);
    }
    for scalar in const_keys {
        let shaped = DataBlock::new(
            vec![
                BlockEntry::new_const_column(ty.clone(), scalar, 2),
                BlockEntry::new_const_column_arg::<UInt64Type>(7, 2),
            ],
            2,
        );
        let full = shaped.convert_to_full();
        blocks.push((shaped, full));
    }
    blocks
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn test_group_keys(case in case()) {
        check_group_keys(&case.types, case.blocks())?;
    }
}
