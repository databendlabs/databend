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

#![allow(clippy::arc_with_non_send_sync)]

use std::alloc::Layout;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicIsize;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bumpalo::Bump;
use databend_common_column::bitmap::Bitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateType;
use databend_common_expression::AggregateHashTable;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::DistinctSampler;
use databend_common_expression::EmitReason;
use databend_common_expression::FromData;
use databend_common_expression::HashTableConfig;
use databend_common_expression::MAX_GROW_CAPACITY;
use databend_common_expression::MAX_PARTIAL_TABLE_BYTES;
use databend_common_expression::MIN_PARTIAL_TABLE_BYTES;
use databend_common_expression::PartialAddStats;
use databend_common_expression::PartialAggregateMode;
use databend_common_expression::PartialObservation;
use databend_common_expression::PartialState;
use databend_common_expression::Payload;
use databend_common_expression::PayloadFlushState;
use databend_common_expression::ProbeState;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::StagedGroups;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::aggregate::aggregate_function::*;
use databend_common_expression::aggregate_function::EagerAggregation;
use databend_common_expression::block_debug::assert_block_value_sort_eq;
use databend_common_expression::group_hash_entries;
use databend_common_expression::partial_table_bytes;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::ArrayColumn;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalColumn;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt64Type;

const ROWS: usize = 4096;
const GROUPS: usize = 4;
const BYTES_PER_ROW: usize = 64;
const FAIL_ON_ACCUMULATE: u64 = u64::MAX - 1;
const FAIL_ON_BATCH_MERGE: u64 = u64::MAX - 2;
const FAIL_ON_MERGE: u64 = u64::MAX;
const FAIL_ON_MERGE_RESULT: u64 = u64::MAX - 3;
const FAIL_ON_SERIALIZE: u64 = u64::MAX - 4;

struct TrackedHeapAggregateFunction {
    live_bytes: Arc<AtomicIsize>,
    drop_count: Arc<AtomicUsize>,
    bytes_per_row: usize,
}

struct TrackedHeapState {
    bytes: Vec<u8>,
    failures: TrackedHeapFailures,
    live_bytes: Arc<AtomicIsize>,
    drop_count: Arc<AtomicUsize>,
}

#[derive(Clone, Copy, Default)]
struct TrackedHeapFailures {
    merge: bool,
    merge_result: bool,
    serialize: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TrackedHeapFailureTrigger {
    None,
    Accumulate,
    BatchMerge,
    Merge,
    MergeResult,
    Serialize,
}

impl TrackedHeapFailures {
    fn record(&mut self, trigger: TrackedHeapFailureTrigger) {
        match trigger {
            TrackedHeapFailureTrigger::None
            | TrackedHeapFailureTrigger::Accumulate
            | TrackedHeapFailureTrigger::BatchMerge => {}
            TrackedHeapFailureTrigger::Merge => self.merge = true,
            TrackedHeapFailureTrigger::MergeResult => self.merge_result = true,
            TrackedHeapFailureTrigger::Serialize => self.serialize = true,
        }
    }

    fn merge_from(&mut self, rhs: TrackedHeapFailures) {
        self.merge |= rhs.merge;
        self.merge_result |= rhs.merge_result;
        self.serialize |= rhs.serialize;
    }
}

impl Drop for TrackedHeapState {
    fn drop(&mut self) {
        self.drop_count.fetch_add(1, Ordering::SeqCst);
        self.live_bytes
            .fetch_sub(self.bytes.len() as isize, Ordering::SeqCst);
    }
}

impl TrackedHeapState {
    fn append(&mut self, bytes: usize) {
        self.bytes.extend(std::iter::repeat_n(0xDB, bytes));
        self.live_bytes.fetch_add(bytes as isize, Ordering::SeqCst);
    }

    fn append_row(&mut self, bytes: usize, trigger: TrackedHeapFailureTrigger) -> Result<()> {
        self.append(bytes);
        self.failures.record(trigger);

        if trigger == TrackedHeapFailureTrigger::Accumulate {
            return Err(ErrorCode::Internal(
                "injected tracked_heap accumulate failure",
            ));
        }

        Ok(())
    }
}

impl fmt::Display for TrackedHeapAggregateFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tracked_heap")
    }
}

impl AggregateCall for TrackedHeapAggregateFunction {
    fn signature(&self) -> &AggregateSignature {
        static SIGNATURE: std::sync::LazyLock<AggregateSignature> =
            std::sync::LazyLock::new(|| AggregateSignature {
                name: "tracked_heap".to_string(),
                params: vec![],
                args_type: vec![],
                distinct: false,
                order_by: vec![],
                return_type: UInt64Type::data_type(),
            });
        &SIGNATURE
    }

    fn features(&self) -> &AggregateFeatures {
        static FEATURES: AggregateFeatures = AggregateFeatures {
            eager_aggregation: EagerAggregation::Unsupported,
            supports_filter: false,
            supports_state: false,
            sort_policy: databend_common_expression::aggregate::aggregate_function::SortPolicy::Unsupported,
            distinct_policy: databend_common_expression::aggregate::aggregate_function::DistinctPolicy::Unsupported,
            hide_doc: false,
            category: "",
            description: "",
            definition: "",
            example: "",
        };
        &FEATURES
    }

    fn input_layout(&self) -> &FunctionInputLayout {
        &FunctionInputLayout::Identity
    }

    fn state(&self) -> &AggregateStateDescription {
        static STATE: std::sync::LazyLock<AggregateStateDescription> =
            std::sync::LazyLock::new(|| {
                AggregateStateDescription::new(
                    vec![AggrStateType::Custom(Layout::new::<TrackedHeapState>())],
                    vec![StateSerdeItem::DataType(UInt64Type::data_type())],
                )
                .with_manual_drop(true)
            });
        &STATE
    }

    fn init_state(&self, state: AggrState) {
        let live_bytes = self.live_bytes.clone();
        let drop_count = self.drop_count.clone();
        state.write(|| TrackedHeapState {
            bytes: Vec::new(),
            failures: TrackedHeapFailures::default(),
            live_bytes,
            drop_count,
        });
    }

    fn accumulate(&self, state: AggrState<'_>, columns: ProjectedBlock<'_>) -> Result<()> {
        let state = state.get::<TrackedHeapState>();
        for row in 0..columns.num_rows() {
            state.append_row(self.bytes_per_row, tracked_heap_row_trigger(columns, row))?;
        }
        Ok(())
    }

    fn accumulate_keys(
        &self,
        states: AggregateStateSet<'_>,
        columns: ProjectedBlock<'_>,
    ) -> Result<()> {
        for (row, state) in states.iter().enumerate() {
            state
                .get::<TrackedHeapState>()
                .append_row(self.bytes_per_row, tracked_heap_row_trigger(columns, row))?;
        }
        Ok(())
    }

    fn accumulate_row(
        &self,
        state: AggrState<'_>,
        columns: ProjectedBlock<'_>,
        row: usize,
    ) -> Result<()> {
        state
            .get::<TrackedHeapState>()
            .append_row(self.bytes_per_row, tracked_heap_row_trigger(columns, row))
    }

    fn accumulate_row_count(&self, _state: AggrState<'_>, _rows: usize) -> Result<()> {
        Ok(())
    }

    fn serialize(
        &self,
        states: AggregateStateSet<'_>,
        builders: &mut [ColumnBuilder],
    ) -> Result<()> {
        let builder = &mut builders[0];
        for state in states.iter() {
            let state = state.get::<TrackedHeapState>();
            if state.failures.serialize {
                return Err(ErrorCode::Internal(
                    "injected tracked_heap serialize failure",
                ));
            }
            builder.push(ScalarRef::Number(NumberScalar::UInt64(
                state.bytes.len() as u64
            )));
        }
        Ok(())
    }

    fn merge_serialized(
        &self,
        states: AggregateStateSet<'_>,
        serialized: &BlockEntry,
    ) -> Result<()> {
        for (row, state) in states.iter().enumerate() {
            let target = state.get::<TrackedHeapState>();
            let trigger = tracked_heap_trigger_from_entry(serialized, row);
            let bytes = match trigger {
                TrackedHeapFailureTrigger::BatchMerge => self.bytes_per_row,
                _ => tracked_heap_bytes_from_scalar(unsafe { serialized.index_unchecked(row) })
                    .unwrap_or(0),
            };
            target.append(bytes);

            if trigger == TrackedHeapFailureTrigger::BatchMerge {
                return Err(ErrorCode::Internal(
                    "injected tracked_heap batch_merge failure",
                ));
            }
        }
        Ok(())
    }

    fn merge_states(&self, state: AggrState<'_>, rhs: AggrState<'_>) -> Result<()> {
        let state = state.get::<TrackedHeapState>();
        let rhs = rhs.get::<TrackedHeapState>();
        state.bytes.extend_from_slice(&rhs.bytes);
        state
            .live_bytes
            .fetch_add(rhs.bytes.len() as isize, Ordering::SeqCst);
        state.failures.merge_from(rhs.failures);

        if rhs.failures.merge {
            return Err(ErrorCode::Internal("injected tracked_heap merge failure"));
        }

        Ok(())
    }

    fn merge_result(&self, state: AggrState<'_>, builder: &mut ColumnBuilder) -> Result<()> {
        let state = state.get::<TrackedHeapState>();
        if state.failures.merge_result {
            return Err(ErrorCode::Internal(
                "injected tracked_heap merge_result failure",
            ));
        }
        builder.push(ScalarRef::Number(NumberScalar::UInt64(
            state.bytes.len() as u64
        )));
        Ok(())
    }

    fn merge_result_read_only(
        &self,
        state: AggrState<'_>,
        builder: &mut ColumnBuilder,
    ) -> Result<()> {
        self.merge_result(state, builder)
    }

    unsafe fn drop_state(&self, state: AggrState) {
        let state = state.get::<TrackedHeapState>();
        unsafe { std::ptr::drop_in_place(state) };
    }
}

fn tracked_heap_row_trigger(columns: ProjectedBlock, row: usize) -> TrackedHeapFailureTrigger {
    if columns.is_empty() {
        return TrackedHeapFailureTrigger::None;
    }

    tracked_heap_trigger_from_scalar(unsafe { columns[0].index_unchecked(row) })
}

fn tracked_heap_trigger_from_entry(entry: &BlockEntry, row: usize) -> TrackedHeapFailureTrigger {
    tracked_heap_trigger_from_scalar(unsafe { entry.index_unchecked(row) })
}

fn tracked_heap_trigger_from_scalar(scalar: ScalarRef) -> TrackedHeapFailureTrigger {
    match scalar {
        ScalarRef::Number(NumberScalar::UInt64(FAIL_ON_ACCUMULATE)) => {
            TrackedHeapFailureTrigger::Accumulate
        }
        ScalarRef::Number(NumberScalar::UInt64(FAIL_ON_BATCH_MERGE)) => {
            TrackedHeapFailureTrigger::BatchMerge
        }
        ScalarRef::Number(NumberScalar::UInt64(FAIL_ON_MERGE)) => TrackedHeapFailureTrigger::Merge,
        ScalarRef::Number(NumberScalar::UInt64(FAIL_ON_MERGE_RESULT)) => {
            TrackedHeapFailureTrigger::MergeResult
        }
        ScalarRef::Number(NumberScalar::UInt64(FAIL_ON_SERIALIZE)) => {
            TrackedHeapFailureTrigger::Serialize
        }
        ScalarRef::Tuple(fields) => fields
            .into_iter()
            .next()
            .map(tracked_heap_trigger_from_scalar)
            .unwrap_or(TrackedHeapFailureTrigger::None),
        _ => TrackedHeapFailureTrigger::None,
    }
}

fn tracked_heap_bytes_from_scalar(scalar: ScalarRef) -> Option<usize> {
    match scalar {
        ScalarRef::Number(NumberScalar::UInt64(bytes)) => Some(bytes as usize),
        ScalarRef::Tuple(fields) => fields
            .into_iter()
            .next()
            .and_then(tracked_heap_bytes_from_scalar),
        _ => None,
    }
}

struct TrackedHeapFixture {
    live_bytes: Arc<AtomicIsize>,
    drop_count: Arc<AtomicUsize>,
}

impl TrackedHeapFixture {
    fn new() -> Self {
        Self {
            live_bytes: Arc::new(AtomicIsize::new(0)),
            drop_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn aggrs(&self) -> Vec<AggregateCallRef> {
        vec![Arc::new(TrackedHeapAggregateFunction {
            live_bytes: self.live_bytes.clone(),
            drop_count: self.drop_count.clone(),
            bytes_per_row: BYTES_PER_ROW,
        })]
    }

    fn empty_table(&self, config: HashTableConfig) -> AggregateHashTable {
        AggregateHashTable::new(
            vec![Int64Type::data_type()],
            self.aggrs(),
            config,
            Arc::new(Bump::new()),
        )
    }

    fn build_from_rows(&self, marker: u64, config: HashTableConfig) -> AggregateHashTable {
        self.try_build_from_rows(marker, config).unwrap()
    }

    fn try_build_from_rows(
        &self,
        marker: u64,
        config: HashTableConfig,
    ) -> Result<AggregateHashTable> {
        let mut hashtable = self.empty_table(config);
        let mut state = ProbeState::default();
        let params = [vec![Self::heap_markers(marker)]];
        let params: Vec<ProjectedBlock> = params.iter().map(|v| v.into()).collect();
        let group_columns = Self::group_columns();

        hashtable.add_groups(
            &mut state,
            (&group_columns).into(),
            &params,
            (&[]).into(),
            ROWS,
        )?;

        Ok(hashtable)
    }

    fn try_build_from_serialized_states(
        &self,
        marker: u64,
        config: HashTableConfig,
    ) -> Result<AggregateHashTable> {
        let mut hashtable = self.empty_table(config);
        let mut state = ProbeState::default();
        let params: Vec<ProjectedBlock> = vec![];
        let agg_states = [Self::heap_markers(marker)];
        let group_columns = Self::group_columns();

        hashtable.add_groups(
            &mut state,
            (&group_columns).into(),
            &params,
            (&agg_states).into(),
            ROWS,
        )?;

        Ok(hashtable)
    }

    fn assert_result(&self, hashtable: AggregateHashTable) {
        assert_block_value_sort_eq(
            &self.merge_result_block(hashtable),
            &self.expected_result_block(),
        );
    }

    /// The result of `hashtable` as the final aggregate outputs it: payload by payload, the
    /// aggregate results before the group columns.
    fn merge_result_block(&self, hashtable: AggregateHashTable) -> DataBlock {
        let mut merge_state = PayloadFlushState::default();
        let mut blocks = Vec::new();
        for payload in hashtable.into_payloads() {
            while let Some(block) = payload.merge_result(&mut merge_state).unwrap() {
                blocks.push(block);
            }
            merge_state.clear();
        }

        DataBlock::concat(&blocks).unwrap()
    }

    fn expected_result_block(&self) -> DataBlock {
        let count_per_group = ROWS / GROUPS;
        let entries = vec![
            UInt64Type::from_data(vec![(count_per_group * BYTES_PER_ROW) as u64; GROUPS]).into(),
            Int64Type::from_data((0..GROUPS).map(|x| x as i64).collect::<Vec<_>>()).into(),
        ];
        DataBlock::new(entries, GROUPS)
    }

    fn live_bytes(&self) -> isize {
        self.live_bytes.load(Ordering::SeqCst)
    }

    fn drop_count(&self) -> usize {
        self.drop_count.load(Ordering::SeqCst)
    }

    fn assert_all_states_dropped(&self) {
        assert_eq!(self.live_bytes(), 0);
        assert!(self.drop_count() > 0);
    }

    fn group_columns() -> Vec<BlockEntry> {
        vec![
            Int64Type::from_data((0..ROWS).map(|x| (x % GROUPS) as i64).collect::<Vec<_>>()).into(),
        ]
    }

    fn heap_markers(marker: u64) -> BlockEntry {
        UInt64Type::from_data(
            (0..ROWS)
                .map(|row| if row == 0 { marker } else { 0_u64 })
                .collect::<Vec<_>>(),
        )
        .into()
    }
}

#[test]
fn test_singleton_group_keys_merge_across_blocks() -> Result<()> {
    for (data_type, scalar) in [
        (DataType::Null, Scalar::Null),
        (DataType::EmptyArray, Scalar::EmptyArray),
        (DataType::EmptyMap, Scalar::EmptyMap),
    ] {
        for materialize in [false, true] {
            let mut hashtable = AggregateHashTable::new(
                vec![data_type.clone(), Int64Type::data_type()],
                vec![],
                HashTableConfig::default(),
                Arc::new(Bump::new()),
            );
            let mut state = ProbeState::default();
            let block = DataBlock::new(
                vec![
                    BlockEntry::new_const_column(data_type.clone(), scalar.clone(), 1),
                    BlockEntry::new_const_column_arg::<Int64Type>(7, 1),
                ],
                1,
            );
            let block = if materialize {
                block.convert_to_full()
            } else {
                block
            };

            for _ in 0..3 {
                hashtable.add_groups(
                    &mut state,
                    ProjectedBlock::from(block.columns()),
                    &[],
                    (&[]).into(),
                    1,
                )?;
                assert_eq!(hashtable.payload.len(), 1, "group key: {data_type:?}");
            }
        }
    }
    Ok(())
}

#[test]
fn test_partitioned_payload_public_bucket_iterators() {
    let fixture = TrackedHeapFixture::new();

    {
        let hashtable = fixture.build_from_rows(0, HashTableConfig::default());
        let rows = hashtable.payload.len();
        let buckets = hashtable.payload.into_bucket_payloads().collect::<Vec<_>>();
        assert_eq!(buckets.len(), 8);
        assert_eq!(
            buckets
                .iter()
                .map(|(_, payload)| payload.len())
                .sum::<usize>(),
            rows
        );

        let hashtable = fixture.build_from_rows(0, HashTableConfig::default());
        let rows = hashtable.payload.len();
        let non_empty = hashtable
            .payload
            .into_non_empty_bucket_payloads()
            .collect::<Vec<_>>();
        assert!(!non_empty.is_empty());
        assert!(non_empty.len() <= 8);
        assert_eq!(
            non_empty
                .iter()
                .map(|(_, payload)| payload.len())
                .sum::<usize>(),
            rows
        );
    }

    fixture.assert_all_states_dropped();
}

/// Scatter every partition of `hashtable` into `buckets` payloads, as the partial aggregate
/// routes its output to the final aggregates.
fn scatter_into_buckets(hashtable: AggregateHashTable, buckets: usize) -> Vec<Payload> {
    hashtable
        .into_payloads()
        .into_iter()
        .flat_map(|payload| payload.scatter_into_buckets(buckets))
        .collect()
}

#[test]
fn test_payload_scatter_preserves_results() {
    let fixture = TrackedHeapFixture::new();

    {
        let hashtable = fixture.build_from_rows(0, HashTableConfig::default());
        let rows = hashtable.payload.len();
        let scattered = scatter_into_buckets(hashtable, 3);
        assert_eq!(
            scattered.iter().map(|payload| payload.len()).sum::<usize>(),
            rows
        );

        let mut merged = fixture.empty_table(HashTableConfig::default());
        let mut flush_state = PayloadFlushState::default();
        for payload in &scattered {
            merged.combine_payload(payload, &mut flush_state).unwrap();
        }
        fixture.assert_result(merged);
    }

    fixture.assert_all_states_dropped();
}

#[test]
fn test_routed_payload_scatter_preserves_results() {
    let fixture = TrackedHeapFixture::new();

    {
        // The partitions of a routed table go to the final aggregates as they are, and are
        // scattered by row into other partitions, whose pages are laid out like theirs.
        let config = HashTableConfig::default().with_route_partitions(3);
        for buckets in [3, 2] {
            let hashtable = fixture.build_from_rows(0, config.clone());
            let payloads = hashtable.into_payloads();
            assert!(payloads.iter().all(|p| p.routed_partitions() == 3));
            let routed = match buckets {
                3 => payloads,
                _ => payloads
                    .into_iter()
                    .flat_map(|p| p.scatter_into_buckets(buckets))
                    .collect(),
            };

            let mut merged = fixture.empty_table(HashTableConfig::default());
            let mut flush_state = PayloadFlushState::default();
            for payload in &routed {
                merged.combine_payload(payload, &mut flush_state).unwrap();
            }
            fixture.assert_result(merged);
        }
    }

    fixture.assert_all_states_dropped();
}

#[test]
fn test_add_serialized_groups_matches_combine_and_drops_states() {
    let fixture = TrackedHeapFixture::new();

    {
        let hashtable =
            fixture.build_from_rows(0, HashTableConfig::default().with_initial_radix_bits(0));
        let serialized = hashtable.payload.aggregate_flush_all().unwrap();
        let rows = serialized.num_rows();
        let states = ProjectedBlock::project(&[0], &serialized);
        let groups = ProjectedBlock::project(&[1], &serialized);

        let mut flush_state = PayloadFlushState::default();
        let mut once = fixture.empty_table(HashTableConfig::default());
        once.add_serialized_groups(&mut flush_state, groups, states, rows)
            .unwrap();
        fixture.assert_result(once);

        // Merged again into existing groups, like through a temporary table.
        let mut direct = fixture.empty_table(HashTableConfig::default());
        for _ in 0..2 {
            direct
                .add_serialized_groups(&mut flush_state, groups, states, rows)
                .unwrap();
        }
        let mut combined = fixture.empty_table(HashTableConfig::default());
        for _ in 0..2 {
            combined
                .combine_payloads(&hashtable.payload, &mut PayloadFlushState::default())
                .unwrap();
        }
        assert_block_value_sort_eq(
            &fixture.merge_result_block(direct),
            &fixture.merge_result_block(combined),
        );
    }

    fixture.assert_all_states_dropped();
}

#[test]
fn test_tracked_heap_accumulate_failure_drops_states() {
    let fixture = TrackedHeapFixture::new();

    {
        let result = fixture.try_build_from_rows(FAIL_ON_ACCUMULATE, HashTableConfig::default());

        assert!(result.is_err());
    }

    fixture.assert_all_states_dropped();
}

#[test]
fn test_tracked_heap_batch_merge_failure_drops_states() {
    let fixture = TrackedHeapFixture::new();

    {
        let result = fixture
            .try_build_from_serialized_states(FAIL_ON_BATCH_MERGE, HashTableConfig::default());

        assert!(result.is_err());
    }

    fixture.assert_all_states_dropped();
}

#[test]
fn test_tracked_heap_merge_failure_drops_states() {
    let fixture = TrackedHeapFixture::new();
    let rows_before;

    {
        let hashtable = fixture.build_from_rows(FAIL_ON_MERGE, HashTableConfig::default());
        rows_before = hashtable.payload.len();
        let scattered = scatter_into_buckets(hashtable, 3);

        let mut merged = fixture.empty_table(HashTableConfig::default());
        let mut flush_state = PayloadFlushState::default();
        let result = scattered
            .iter()
            .try_for_each(|payload| merged.combine_payload(payload, &mut flush_state));

        assert!(result.is_err());
        assert!(fixture.live_bytes() > (ROWS * BYTES_PER_ROW) as isize);
    }

    assert_eq!(fixture.live_bytes(), 0);
    assert!(fixture.drop_count() > rows_before);
}

#[test]
fn test_tracked_heap_merge_result_failure_drops_states() {
    let fixture = TrackedHeapFixture::new();
    let rows_before;

    {
        let hashtable = fixture.build_from_rows(FAIL_ON_MERGE_RESULT, HashTableConfig::default());
        rows_before = hashtable.payload.len();
        let scattered = scatter_into_buckets(hashtable, 3);

        let mut merged = fixture.empty_table(HashTableConfig::default());
        let mut flush_state = PayloadFlushState::default();
        for payload in &scattered {
            merged.combine_payload(payload, &mut flush_state).unwrap();
        }

        // Fails like the final aggregate outputting the table, with its payloads still alive.
        let payloads = merged.into_payloads();
        let mut merge_state = PayloadFlushState::default();
        let result = payloads.iter().try_for_each(|payload| -> Result<()> {
            while payload.merge_result(&mut merge_state)?.is_some() {}
            merge_state.clear();
            Ok(())
        });
        assert!(result.is_err());
        assert!(fixture.live_bytes() > (ROWS * BYTES_PER_ROW) as isize);
    }

    assert_eq!(fixture.live_bytes(), 0);
    assert!(fixture.drop_count() > rows_before);
}

#[test]
fn test_tracked_heap_payload_scatter_failure_drops_states() {
    let fixture = TrackedHeapFixture::new();

    {
        let config = HashTableConfig::default().with_initial_radix_bits(0);
        let hashtable = fixture.build_from_rows(FAIL_ON_SERIALIZE, config);

        let source = hashtable
            .payload
            .into_bucket_payloads()
            .next()
            .map(|(_, payload)| payload)
            .unwrap();
        let scattered = source.scatter_into_buckets(3);

        assert!(
            scattered
                .iter()
                .any(|payload| payload.aggregate_flush_all().is_err())
        );
        assert!(fixture.live_bytes() > 0);
    }

    fixture.assert_all_states_dropped();
}

#[test]
fn test_partitioned_payload_combine_failure_drops_states() {
    let fixture = TrackedHeapFixture::new();

    {
        let source = fixture.build_from_rows(FAIL_ON_SERIALIZE, HashTableConfig::default());
        let mut target = fixture.empty_table(HashTableConfig::default());

        target
            .combine_payloads(&source.payload, &mut PayloadFlushState::default())
            .unwrap();

        assert!(target.payload.aggregate_flush_all().is_err());
        assert!(fixture.live_bytes() > 0);
    }

    fixture.assert_all_states_dropped();
}

#[test]
fn test_partitioned_payload_cross_partition_combine_failure_drops_states() {
    let fixture = TrackedHeapFixture::new();

    {
        let source = fixture.build_from_rows(FAIL_ON_SERIALIZE, HashTableConfig::default());
        let mut target_config = HashTableConfig::default();
        target_config.initial_radix_bits += 1;
        let mut target = fixture.empty_table(target_config);

        target
            .combine_payloads(&source.payload, &mut PayloadFlushState::default())
            .unwrap();

        assert!(target.payload.aggregate_flush_all().is_err());
        assert!(fixture.live_bytes() > 0);
    }

    fixture.assert_all_states_dropped();
}

#[test]
fn test_combined_payload_bucket_extraction_keeps_states_valid() {
    let fixture = TrackedHeapFixture::new();

    {
        let source = fixture.build_from_rows(0, HashTableConfig::default());
        let mut target = fixture.empty_table(HashTableConfig::default());
        target
            .combine_payloads(&source.payload, &mut PayloadFlushState::default())
            .unwrap();
        assert!(fixture.live_bytes() > 0);

        let extracted = target
            .payload
            .into_non_empty_bucket_payloads()
            .collect::<Vec<_>>();
        assert!(!extracted.is_empty());
        let mut flushed_rows = 0;
        for (_, payload) in extracted {
            flushed_rows += payload.aggregate_flush_all().unwrap().num_rows();
        }
        assert_eq!(flushed_rows, GROUPS);
    }

    fixture.assert_all_states_dropped();
}

#[test]
fn test_payload_split_pages_keeps_rows_and_states() -> Result<()> {
    // Distinct keys in one partition, so the payload spans several pages.
    const KEYS: usize = 40_000;
    let fixture = TrackedHeapFixture::new();

    {
        let config = HashTableConfig::default().with_initial_radix_bits(0);
        let mut source = fixture.empty_table(config.clone());
        let group_columns: Vec<BlockEntry> =
            vec![Int64Type::from_data((0..KEYS as i64).collect::<Vec<_>>()).into()];
        let params = [vec![UInt64Type::from_data(vec![0_u64; KEYS]).into()]];
        let params: Vec<ProjectedBlock> = params.iter().map(|v| v.into()).collect();
        source.add_groups(
            &mut ProbeState::default(),
            (&group_columns).into(),
            &params,
            (&[]).into(),
            KEYS,
        )?;

        let (_, payload) = source
            .payload
            .into_non_empty_bucket_payloads()
            .next()
            .unwrap();
        let bytes = payload.memory_size();

        // Within the limits: kept whole.
        let mut whole = payload.split_pages(KEYS, bytes);
        assert_eq!(whole.len(), 1);

        // Byte limit: whole pages up to half of the payload.
        let halves = whole.pop().unwrap().split_pages(usize::MAX, bytes / 2);
        assert!(halves.len() >= 2);
        assert!(halves.iter().all(|p| p.memory_size() <= bytes / 2));

        // A page over the row limit makes a payload of its own.
        let mut pieces = vec![];
        for half in halves {
            pieces.extend(half.split_pages(1, usize::MAX));
        }
        assert!(pieces.len() >= 2);
        assert_eq!(pieces.iter().map(|p| p.len()).sum::<usize>(), KEYS);

        // Merge some pieces and drop the others unmerged: the states of each must be dropped
        // exactly once, although the pieces share one arena.
        let unmerged = pieces.split_off(pieces.len() / 2);
        let mut merged = fixture.empty_table(config);
        let mut flush_state = PayloadFlushState::default();
        for piece in &pieces {
            merged.combine_payload(piece, &mut flush_state)?;
        }
        assert_eq!(
            merged.payload.len(),
            pieces.iter().map(|p| p.len()).sum::<usize>()
        );
        drop(unmerged);
        drop(pieces);
        assert!(fixture.live_bytes() > 0);
    }

    fixture.assert_all_states_dropped();
    Ok(())
}

fn group_hashes(entry: BlockEntry) -> Vec<u64> {
    let entries = vec![entry];
    let mut hashes = vec![0; entries[0].len()];
    group_hash_entries((&entries).into(), &mut hashes);
    hashes
}

/// The distinct estimate of the partial aggregate is accurate for short string keys, whose
/// group hashes are poorly mixed in their low bits.
#[test]
fn test_distinct_sampler_estimates_string_keys() {
    for keys in [20_000, 50_000, 200_000] {
        for (name, format) in [("n", "".to_string()), ("vn", "v".to_string())] {
            let strings = (0..keys).map(|key| format!("{format}{key}"));
            let hashes = group_hashes(StringType::from_data(strings.collect::<Vec<_>>()).into());
            let mut sampler = DistinctSampler::default();
            sampler.start(0);
            sampler.observe(&hashes);
            let estimate = sampler.distinct().unwrap() as f64;
            let error = (estimate / keys as f64 - 1.0).abs();
            assert!(error < 0.05, "{keys} keys '{name}': estimated {estimate}");
        }
    }
}

/// The distinct estimate counts the groups of the first window too: unique keys are estimated
/// near their number, not near the keys after the first window.
#[test]
fn test_distinct_sampler_counts_the_first_window() -> Result<()> {
    const KEYS: u64 = 50_000;
    const BLOCK_ROWS: u64 = 8192;
    let mut table = AggregateHashTable::new(
        vec![DataType::Number(NumberDataType::UInt64)],
        vec![],
        HashTableConfig::partial_aggregate(),
        Arc::new(Bump::new()),
    );
    let mut partial = PartialState::new(PartialAggregateMode::Auto);
    let mut probe = ProbeState::default();
    for start in (0..KEYS).step_by(BLOCK_ROWS as usize) {
        let end = (start + BLOCK_ROWS).min(KEYS);
        let entries = vec![UInt64Type::from_data((start..end).collect::<Vec<_>>()).into()];
        let capacity = partial.capacity();
        table.add_groups_partial(
            &mut probe,
            (&entries).into(),
            &[],
            (end - start) as usize,
            capacity,
            partial.sampler(),
            None,
        )?;
    }
    assert!(table.partial_restarted());
    let estimate = partial.sampler().unwrap().distinct().unwrap() as f64;
    let error = (estimate / KEYS as f64 - 1.0).abs();
    assert!(error < 0.05, "estimated {estimate}");
    Ok(())
}

/// Memory pressure is only checked for a grown table.
fn unexpected_pressure() -> bool {
    panic!("memory pressure checked outside the grown state")
}

/// An observation of `stats` and of groups of `group_bytes` each.
fn observed(stats: PartialAddStats, group_bytes: usize) -> PartialObservation {
    PartialObservation {
        stats,
        group_bytes,
        ..Default::default()
    }
}

/// The grown index holds the estimated distinct groups even with an estimate a little low.
#[test]
fn test_partial_grows_with_margin_over_estimate() {
    // Just under what an index of 65536 slots holds, so an estimate a little low would size it
    // that small.
    const KEYS: u64 = 48_000;
    let (partial, reason) = learn_keys(KEYS, 256 * 1024, 256 * 1024, 0, MAX_PARTIAL_TABLE_BYTES);
    assert_eq!(reason, Some(EmitReason::Grow), "{partial:?}");
    let keys = KEYS as usize;
    assert!(partial.capacity() >= AggregateHashTable::capacity_for_groups(keys + keys / 20));
}

/// Learn `keys` distinct groups of `group_bytes` each among many more materialized ones, which
/// asks to grow.
fn learn_recurring_keys(keys: u64, group_bytes: usize) -> (PartialState, Option<EmitReason>) {
    learn_recurring_keys_within(keys, group_bytes, MAX_PARTIAL_TABLE_BYTES)
}

/// `learn_recurring_keys` with a table of at most `max_table_bytes`.
fn learn_recurring_keys_within(
    keys: u64,
    group_bytes: usize,
    max_table_bytes: usize,
) -> (PartialState, Option<EmitReason>) {
    let rows = 16 * keys as usize;
    learn_keys(keys, rows, rows, group_bytes, max_table_bytes)
}

/// Learn `keys` distinct groups in `rows` rows, of which `new_groups` were materialized.
fn learn_keys(
    keys: u64,
    rows: usize,
    new_groups: usize,
    group_bytes: usize,
    max_table_bytes: usize,
) -> (PartialState, Option<EmitReason>) {
    let mut partial = PartialState::new(PartialAggregateMode::Auto);
    let sampler = partial.sampler().unwrap();
    sampler.start(0);
    sampler.observe(&group_hashes(
        UInt64Type::from_data((0..keys).collect::<Vec<_>>()).into(),
    ));
    let stats = PartialAddStats {
        rows,
        new_groups,
        windows: rows / 24_000,
    };
    let reason = partial.step(
        observed(stats, group_bytes),
        max_table_bytes,
        unexpected_pressure,
    );
    (partial, reason)
}

/// Once the estimated distinct groups are beyond the largest grown index, no later decision uses
/// the estimate, which only grows: the partial aggregate stops sampling, and keeps deciding on
/// the groups it materializes. Below that, it keeps sampling.
#[test]
fn test_partial_stops_sampling_beyond_any_index() {
    let bytes = MAX_PARTIAL_TABLE_BYTES;
    let (mut partial, reason) = learn_keys(5_000_000, 20_000_000, 5_000_000, 32, bytes);
    assert_eq!(reason, None);
    assert!(matches!(partial, PartialState::Learning(_)), "{partial:?}");
    assert!(partial.sampler().is_none());
    // The groups still recur in the window at the next checkpoint: it keeps learning.
    let recur = PartialAddStats {
        rows: 60_000_000,
        new_groups: 15_000_000,
        windows: 2500,
    };
    let reason = partial.step(observed(recur, 32), bytes, unexpected_pressure);
    assert_eq!(reason, None);
    assert!(partial.sampler().is_none());
    // Then they stop recurring: it bypasses, as with the sampler.
    let distinct = PartialAddStats {
        rows: 1_200_000_000,
        new_groups: 1_200_000_000,
        windows: 50_000,
    };
    let reason = partial.step(observed(distinct, 32), bytes, unexpected_pressure);
    assert_eq!(reason, Some(EmitReason::Bypass));

    let (mut partial, reason) = learn_keys(1_000_000, 4_000_000, 1_500_000, 32, bytes);
    assert_eq!(reason, None);
    assert!(partial.sampler().is_some());
}

/// The partial aggregate grows up to `MAX_GROW_CAPACITY`, one of the sizes of an index, and does
/// not grow at all when the distinct groups would not fit: a smaller table would absorb little of
/// them. With a window that absorbs nothing either, it bypasses.
#[test]
fn test_partial_grows_up_to_max_capacity() {
    assert_eq!(
        AggregateHashTable::capacity_for_groups(4_400_000),
        MAX_GROW_CAPACITY
    );

    let (partial, reason) = learn_recurring_keys(4_000_000, 0);
    assert_eq!(reason, Some(EmitReason::Grow));
    assert_eq!(partial.capacity(), MAX_GROW_CAPACITY);

    let (partial, reason) = learn_recurring_keys(5_000_000, 0);
    assert_eq!(reason, Some(EmitReason::Bypass));
    assert!(matches!(partial, PartialState::Bypass), "{partial:?}");
}

/// The grown table must also fit in `MAX_PARTIAL_TABLE_BYTES` with the bytes a group takes:
/// a table cut short by its memory would absorb little of the distinct groups.
#[test]
fn test_partial_grows_within_table_bytes() {
    // 2M groups of 50 bytes: 16 MiB of index and 105 MiB of groups.
    let grown_capacity = AggregateHashTable::capacity_for_groups(2_200_000);
    let (partial, reason) = learn_recurring_keys(2_000_000, 50);
    assert_eq!(reason, Some(EmitReason::Grow));
    assert_eq!(partial.capacity(), grown_capacity);

    // 2M groups of 150 bytes: 16 MiB of index and 315 MiB of groups.
    let (partial, reason) = learn_recurring_keys(2_000_000, 150);
    assert_eq!(reason, Some(EmitReason::Bypass));
    assert!(matches!(partial, PartialState::Bypass), "{partial:?}");

    // Few groups that take much memory each, such as large `array_agg` states.
    let (_, reason) = learn_recurring_keys(100_000, 4096);
    assert_eq!(reason, Some(EmitReason::Bypass));
    let (_, reason) = learn_recurring_keys(100_000, 1024);
    assert_eq!(reason, Some(EmitReason::Grow));

    let index = AggregateHashTable::index_bytes_for(MAX_GROW_CAPACITY);
    assert!(index < MAX_PARTIAL_TABLE_BYTES / 4);

    // The same 2M groups of 50 bytes do not fit in a table that leaves them 100 MiB.
    let table_bytes = AggregateHashTable::index_bytes_for(grown_capacity) + (100 << 20);
    let (partial, reason) = learn_recurring_keys_within(2_000_000, 50, table_bytes);
    assert_eq!(reason, Some(EmitReason::Bypass));
    assert!(matches!(partial, PartialState::Bypass), "{partial:?}");
}

/// Only a table that can be built counts: when no grown table holds the distinct groups, the
/// window decides, so the partial aggregate bypasses only if the window absorbs nothing.
#[test]
fn test_partial_bypasses_only_what_no_table_absorbs() {
    // Keys repeat far apart (D / R = 0.5), but 5M of them do not fit a grown table and the
    // window absorbs nothing: bypass.
    let (partial, reason) =
        learn_keys(5_000_000, 10_000_000, 9_800_000, 0, MAX_PARTIAL_TABLE_BYTES);
    assert_eq!(reason, Some(EmitReason::Bypass));
    assert!(matches!(partial, PartialState::Bypass), "{partial:?}");

    // The same keys with a window that absorbs half the rows: keep learning.
    let (partial, reason) =
        learn_keys(5_000_000, 10_000_000, 5_000_000, 0, MAX_PARTIAL_TABLE_BYTES);
    assert_eq!(reason, None);
    assert!(matches!(partial, PartialState::Learning(_)), "{partial:?}");

    // 1M keys fit a grown table, which would absorb 1 / 6 of 1.2M rows: neither bypass nor grow
    // pays yet, keep learning.
    let (partial, reason) = learn_keys(1_000_000, 1_200_000, 1_200_000, 0, MAX_PARTIAL_TABLE_BYTES);
    assert_eq!(reason, None);
    assert!(matches!(partial, PartialState::Learning(_)), "{partial:?}");
}

/// The memory of a partial table is a share of `max_memory_usage` per thread, within bounds.
#[test]
fn test_partial_table_bytes() {
    const GIB: usize = 1 << 30;
    const MIB: usize = 1 << 20;
    // 16 threads, 128 GiB of which 80% may be used, 2% for the partial tables: about 128 MiB.
    let bytes = partial_table_bytes(128 * GIB / 10 * 8, 16);
    assert!((120 * MIB..140 * MIB).contains(&bytes), "{bytes}");
    // Little memory per thread.
    assert_eq!(partial_table_bytes(16 * GIB, 16), MIN_PARTIAL_TABLE_BYTES);
    // Few threads.
    assert_eq!(partial_table_bytes(200 * GIB, 2), MAX_PARTIAL_TABLE_BYTES);
    assert_eq!(partial_table_bytes(0, 16), MIN_PARTIAL_TABLE_BYTES);
}

/// Without a change of state, the table is emitted once it holds `MAX_PARTIAL_TABLE_BYTES`, or
/// once its payload outgrew the index; in bypass there is no table to emit.
#[test]
fn test_partial_emits_held_memory_and_full_payload() {
    let quiet = PartialObservation::default();
    let mut partial = PartialState::new(PartialAggregateMode::Auto);
    assert_eq!(
        partial.step(quiet, MAX_PARTIAL_TABLE_BYTES, unexpected_pressure),
        None
    );
    let held = PartialObservation {
        held_bytes: MAX_PARTIAL_TABLE_BYTES,
        ..quiet
    };
    assert_eq!(
        partial.step(held, MAX_PARTIAL_TABLE_BYTES, unexpected_pressure),
        Some(EmitReason::MemoryFull)
    );
    let full = PartialObservation {
        payload_full: true,
        ..quiet
    };
    assert_eq!(
        partial.step(full, MAX_PARTIAL_TABLE_BYTES, unexpected_pressure),
        Some(EmitReason::PayloadFull)
    );
    assert!(matches!(partial, PartialState::Learning(_)), "{partial:?}");

    let mut bypass = PartialState::new(PartialAggregateMode::Bypass);
    let both = PartialObservation {
        held_bytes: MAX_PARTIAL_TABLE_BYTES,
        payload_full: true,
        ..quiet
    };
    assert_eq!(
        bypass.step(both, MAX_PARTIAL_TABLE_BYTES, unexpected_pressure),
        None
    );
}

/// A grown table shrinks back to the small index under memory pressure, for good: no further
/// decisions, and memory pressure is no longer checked.
#[test]
fn test_partial_shrinks_grown_table() {
    let quiet = PartialObservation::default();
    let (mut partial, reason) = learn_recurring_keys(100_000, 0);
    assert_eq!(reason, Some(EmitReason::Grow));
    assert_eq!(partial.step(quiet, MAX_PARTIAL_TABLE_BYTES, || false), None);

    assert_eq!(
        partial.step(quiet, MAX_PARTIAL_TABLE_BYTES, || true),
        Some(EmitReason::Shrink)
    );
    assert!(matches!(partial, PartialState::Shrunk), "{partial:?}");
    assert_eq!(
        partial.capacity(),
        AggregateHashTable::capacity_for_groups(0)
    );
    assert!(partial.sampler().is_none());
    let stats = PartialAddStats {
        rows: 1 << 24,
        new_groups: 1 << 24,
        windows: 1 << 10,
    };
    assert_eq!(
        partial.step(
            observed(stats, 0),
            MAX_PARTIAL_TABLE_BYTES,
            unexpected_pressure
        ),
        None
    );
    let held = PartialObservation {
        held_bytes: MAX_PARTIAL_TABLE_BYTES,
        ..quiet
    };
    assert_eq!(
        partial.step(held, MAX_PARTIAL_TABLE_BYTES, unexpected_pressure),
        Some(EmitReason::MemoryFull)
    );
}

/// String keys in a cyclic order, more than a 65536-slot index holds: the partial aggregate
/// grows to hold them all and absorbs every repeat afterwards.
#[test]
fn test_partial_absorbs_cyclic_string_keys() -> Result<()> {
    const KEYS: usize = 50_000;
    const BLOCK_ROWS: usize = 8192;
    let mut table = AggregateHashTable::new(
        vec![DataType::String],
        vec![],
        HashTableConfig::partial_aggregate(),
        Arc::new(Bump::new()),
    );
    let mut partial = PartialState::new(PartialAggregateMode::Auto);
    let mut probe = ProbeState::default();
    let (mut grown_rows, mut grown_new_groups) = (0, 0);
    for start in (0..40 * KEYS).step_by(BLOCK_ROWS) {
        let keys = (start..start + BLOCK_ROWS).map(|row| (row % KEYS).to_string());
        let entries = vec![StringType::from_data(keys.collect::<Vec<_>>()).into()];
        let grown = matches!(partial, PartialState::Grown { .. });
        let capacity = partial.capacity();
        let stats = table.add_groups_partial(
            &mut probe,
            (&entries).into(),
            &[],
            BLOCK_ROWS,
            capacity,
            partial.sampler(),
            None,
        )?;
        if grown {
            grown_rows += stats.rows;
            grown_new_groups += stats.new_groups;
        }
        if partial
            .step(observed(stats, 0), MAX_PARTIAL_TABLE_BYTES, || false)
            .is_some()
        {
            table.take_partial_payload();
            assert!(!table.partial_restarted());
        }
    }

    let PartialState::Grown { capacity } = partial else {
        panic!("expected to grow, got {partial:?}");
    };
    assert!(capacity >= AggregateHashTable::capacity_for_groups(KEYS));
    assert!(grown_rows > 30 * KEYS);
    assert!(grown_new_groups <= KEYS, "{grown_new_groups} new groups");
    Ok(())
}

/// `accepts_arity` is a pruning aid, so it must never reject an argument list
/// that `matches_types` would accept. Both are derived from the same pattern,
/// and this pins the two together for the shapes used by real functions.
#[test]
fn test_argument_pattern_accepts_arity_agrees_with_matches_types() {
    let any = ArgumentPattern::any;
    let boolean = || ArgumentPattern::exact(DataType::Boolean);

    // sum: exactly one numeric-or-interval argument.
    let sum = ArgumentsPattern::one_of(vec![
        ArgumentsPattern::fixed(vec![ArgumentPattern::any_numeric()]),
        ArgumentsPattern::fixed(vec![ArgumentPattern::exact(DataType::Interval)]),
    ]);
    assert!(!sum.accepts_arity(0));
    assert!(sum.accepts_arity(1));
    assert!(!sum.accepts_arity(2));
    assert!(!sum.accepts_arity(3));

    // count: zero or one argument.
    let count = ArgumentsPattern::one_of(vec![
        ArgumentsPattern::fixed(vec![]),
        ArgumentsPattern::fixed(vec![any()]),
    ]);
    assert!(count.accepts_arity(0));
    assert!(count.accepts_arity(1));
    assert!(!count.accepts_arity(2));

    // arg_min: exactly two arguments.
    let arg_min = ArgumentsPattern::fixed(vec![any(), any()]);
    assert!(!arg_min.accepts_arity(1));
    assert!(arg_min.accepts_arity(2));
    assert!(!arg_min.accepts_arity(3));

    // retention: 1..=32 boolean arguments.
    let retention = ArgumentsPattern::variadic(vec![], boolean(), 1, Some(32));
    assert!(!retention.accepts_arity(0));
    assert!(retention.accepts_arity(1));
    assert!(retention.accepts_arity(32));
    assert!(!retention.accepts_arity(33));

    // `_if` wraps a nested pattern and appends a boolean condition.
    let sum_if = ArgumentsPattern::if_condition(sum.clone());
    assert!(!sum_if.accepts_arity(0));
    assert!(!sum_if.accepts_arity(1));
    assert!(sum_if.accepts_arity(2));
    assert!(!sum_if.accepts_arity(3));

    // Cross-check: whenever matches_types accepts a list, so must accepts_arity.
    let types = [
        DataType::Boolean,
        UInt64Type::data_type(),
        DataType::Interval,
        DataType::String,
    ];
    let patterns = [sum, count, arg_min, retention, sum_if];
    for pattern in &patterns {
        for len in 0..=3usize {
            for combo in candidate_lists(&types, len) {
                if pattern.matches_types(&combo) {
                    assert!(
                        pattern.accepts_arity(combo.len()),
                        "accepts_arity rejected an arity that matches_types accepted: \
                         pattern={pattern:?} args={combo:?}"
                    );
                }
            }
        }
    }
}

fn candidate_lists(types: &[DataType], len: usize) -> Vec<Vec<DataType>> {
    if len == 0 {
        return vec![vec![]];
    }
    let mut out = Vec::new();
    for prefix in candidate_lists(types, len - 1) {
        for data_type in types {
            let mut next = prefix.clone();
            next.push(data_type.clone());
            out.push(next);
        }
    }
    out
}

/// The inputs of a final aggregate in `test_staged_groups_match_the_hash_table`: payloads of
/// partial tables, raw rows, and serialized states, over the same groups.
struct StagedInputs {
    group_types: Vec<DataType>,
    /// The group column of each input block.
    blocks: Vec<BlockEntry>,
}

impl StagedInputs {
    /// `blocks` blocks of `rows` keys of `groups` groups each, in another order each time: a
    /// group repeats in a block when `rows` is above `groups`.
    fn int_keys(groups: usize, rows: usize, blocks: usize) -> Vec<Vec<usize>> {
        (0..blocks)
            .map(|r| {
                (0..rows)
                    .map(|i| (i * 7919 + r * 104_729) % groups)
                    .collect()
            })
            .collect()
    }

    fn ints(groups: usize, rows: usize, blocks: usize) -> Self {
        let blocks = Self::int_keys(groups, rows, blocks)
            .into_iter()
            .map(|keys| {
                let keys = keys.into_iter().map(|k| k as i64 * 3 - 1_000_000);
                Int64Type::from_data(keys.collect::<Vec<_>>()).into()
            })
            .collect();
        StagedInputs {
            group_types: vec![Int64Type::data_type()],
            blocks,
        }
    }

    fn nullable_ints(groups: usize, rows: usize, blocks: usize) -> Self {
        let blocks = Self::int_keys(groups, rows, blocks)
            .into_iter()
            .map(|keys| {
                let keys = keys.into_iter().map(|k| k as i32).collect::<Vec<_>>();
                // The values under the NULLs differ, as a column may hold any value there: a
                // NULL is one group whatever it holds.
                let validity = keys.iter().map(|k| k % 11 != 0).collect::<Bitmap>();
                Int32Type::from_data(keys)
                    .wrap_nullable(Some(validity))
                    .into()
            })
            .collect();
        StagedInputs {
            group_types: vec![Int32Type::data_type().wrap_nullable()],
            blocks,
        }
    }

    fn strings(groups: usize, rows: usize, blocks: usize) -> Self {
        let blocks = Self::int_keys(groups, rows, blocks)
            .into_iter()
            .map(|keys| {
                let keys = keys
                    .into_iter()
                    .map(|k| format!("a group key long enough for the arena {k}"))
                    .collect::<Vec<_>>();
                StringType::from_data(keys).into()
            })
            .collect();
        StagedInputs {
            group_types: vec![DataType::String],
            blocks,
        }
    }

    /// Decimal keys of precision 10, held in a 128-bit column as some kernels leave them, rather
    /// than the 64 bits the precision needs; one in 11 NULL with `nullable`.
    fn non_strict_decimals(groups: usize, rows: usize, blocks: usize, nullable: bool) -> Self {
        let size = DecimalSize::new_unchecked(10, 2);
        let blocks = Self::int_keys(groups, rows, blocks)
            .into_iter()
            .map(|keys| {
                let validity = keys.iter().map(|k| k % 11 != 0).collect::<Bitmap>();
                let values = keys.into_iter().map(|k| k as i128 * 7 - 50_000);
                let column = Column::Decimal(DecimalColumn::Decimal128(values.collect(), size));
                match nullable {
                    true => column.wrap_nullable(Some(validity)).into(),
                    false => column.into(),
                }
            })
            .collect();
        let data_type = DataType::Decimal(size);
        StagedInputs {
            group_types: vec![match nullable {
                true => data_type.wrap_nullable(),
                false => data_type,
            }],
            blocks,
        }
    }

    fn table(&self, fixture: &TrackedHeapFixture, config: HashTableConfig) -> AggregateHashTable {
        AggregateHashTable::new(
            self.group_types.clone(),
            fixture.aggrs(),
            config,
            Arc::new(Bump::new()),
        )
    }

    /// Input `i` as `kind` 0 (payloads of a partial table), 1 (raw rows) or 2 (serialized
    /// states), added to `direct` and to `staged`.
    fn add(
        &self,
        fixture: &TrackedHeapFixture,
        i: usize,
        kind: usize,
        direct: &mut AggregateHashTable,
        staged: &mut StagedGroups,
        flush_state: &mut PayloadFlushState,
    ) {
        let groups = vec![self.blocks[i].clone()];
        let rows = groups[0].len();
        let markers = [vec![UInt64Type::from_data(vec![0u64; rows]).into()]];
        let params: Vec<ProjectedBlock> = markers.iter().map(|v| v.into()).collect();
        match kind {
            0 => {
                let mut partial =
                    self.table(fixture, HashTableConfig::default().with_route_partitions(3));
                partial
                    .add_groups(
                        &mut ProbeState::default(),
                        (&groups).into(),
                        &params,
                        (&[]).into(),
                        rows,
                    )
                    .unwrap();
                for payload in partial.into_payloads() {
                    direct.combine_payload(&payload, flush_state).unwrap();
                    // The partial table, its arena with it, is gone before the staged rows are
                    // aggregated: they keep their values.
                    staged.add_payload(payload, flush_state).unwrap();
                }
            }
            1 => {
                direct
                    .add_raw_groups(flush_state, (&groups).into(), &params, rows)
                    .unwrap();
                staged
                    .add_rows(flush_state, (&groups).into(), &params, (&[]).into(), rows)
                    .unwrap();
            }
            _ => {
                let mut partial = self.table(
                    fixture,
                    HashTableConfig::default().with_initial_radix_bits(0),
                );
                partial
                    .add_groups(
                        &mut ProbeState::default(),
                        (&groups).into(),
                        &params,
                        (&[]).into(),
                        rows,
                    )
                    .unwrap();
                let serialized = partial.payload.aggregate_flush_all().unwrap();
                let states = ProjectedBlock::project(&[0], &serialized);
                let keys = ProjectedBlock::project(&[1], &serialized);
                let groups = serialized.num_rows();
                direct
                    .add_serialized_groups(flush_state, keys, states, groups)
                    .unwrap();
                staged
                    .add_rows(flush_state, keys, &[], states, groups)
                    .unwrap();
            }
        }
    }

    /// The inputs added to a hash table and to staged groups of `bits` bits from `start_bit`,
    /// input `i` as kind `kind(i)`, see `add`.
    fn aggregate(
        &self,
        fixture: &TrackedHeapFixture,
        start_bit: u64,
        bits: u64,
        kind: impl Fn(usize) -> usize,
    ) -> (AggregateHashTable, StagedGroups) {
        self.aggregate_with(fixture, HashTableConfig::default(), start_bit, bits, kind)
    }

    /// `aggregate`, with a hash table of `config`.
    fn aggregate_with(
        &self,
        fixture: &TrackedHeapFixture,
        config: HashTableConfig,
        start_bit: u64,
        bits: u64,
        kind: impl Fn(usize) -> usize,
    ) -> (AggregateHashTable, StagedGroups) {
        let mut direct = self.table(fixture, config);
        let mut staged =
            StagedGroups::new(self.group_types.clone(), fixture.aggrs(), start_bit, bits);
        let mut flush_state = PayloadFlushState::default();
        for i in 0..self.blocks.len() {
            self.add(
                fixture,
                i,
                kind(i),
                &mut direct,
                &mut staged,
                &mut flush_state,
            );
        }
        (direct, staged)
    }
}

fn staged_blocks(staged: StagedGroups, serialize: bool) -> Vec<(usize, DataBlock)> {
    let mut output = staged.into_output(serialize);
    let mut flush_state = PayloadFlushState::default();
    let mut blocks = vec![];
    while let Some(block) = output.next_block(&mut flush_state).unwrap() {
        blocks.push(block);
    }
    // The buckets come out in order.
    assert!(blocks.windows(2).all(|w| w[0].0 <= w[1].0));
    blocks
}

/// The staged groups of a final aggregate give the groups of the hash table for the same inputs,
/// and drop every state once: with fixed, nullable and string keys, inputs of every kind or
/// partial aggregate payloads only, aggregated in place, groups repeated within a block, buckets
/// merged into their tables as the input comes and others only at the output, and buckets split
/// for being too big.
#[test]
fn test_staged_groups_match_the_hash_table() {
    for (name, inputs, bits) in [
        ("ints", StagedInputs::ints(60_000, 180_000, 6), 2),
        (
            "ints repeated in a block",
            StagedInputs::ints(3_000, 40_000, 3),
            1,
        ),
        // Too few rows for a bucket to be merged before the output.
        ("ints, few rows", StagedInputs::ints(3_000, 4_000, 3), 0),
        (
            "ints, one bucket",
            StagedInputs::ints(1_000_000, 400_000, 3),
            0,
        ),
        ("strings", StagedInputs::strings(30_000, 30_000, 3), 3),
        (
            "strings repeated",
            StagedInputs::strings(20_000, 60_000, 4),
            1,
        ),
        (
            "nullable ints",
            StagedInputs::nullable_ints(40_000, 120_000, 4),
            2,
        ),
        (
            "non-strict decimals",
            StagedInputs::non_strict_decimals(40_000, 120_000, 4, false),
            2,
        ),
        (
            "nullable non-strict decimals",
            StagedInputs::non_strict_decimals(40_000, 120_000, 4, true),
            2,
        ),
    ] {
        // Inputs of every kind, partial aggregate payloads only, and serialized states only: the
        // payloads and the serialized states are aggregated in place, mixed or not.
        for (kinds, kind) in [
            ("all kinds", (|i| i % 3) as fn(usize) -> usize),
            ("payloads", |_| 0),
            ("serialized", |_| 2),
            ("payloads and serialized", |i| (i % 2) * 2),
        ] {
            let fixture = TrackedHeapFixture::new();
            {
                let (direct, staged) = inputs.aggregate(&fixture, 0, bits, kind);
                let groups = direct.payload.len();
                let expected = fixture.merge_result_block(direct);
                let blocks = staged_blocks(staged, false);
                let staged =
                    DataBlock::concat(&blocks.into_iter().map(|(_, b)| b).collect::<Vec<_>>())
                        .unwrap();
                assert_eq!(staged.num_rows(), groups, "{name}, {kinds}");
                assert_block_value_sort_eq(&expected, &staged);
            }
            fixture.assert_all_states_dropped();
        }
    }
}

/// Partial aggregate payloads that send the same groups again and again, a payload per block, and
/// the serialized states of such payloads from another node, are aggregated in place in their
/// bucket as it grows, and the buckets then move to tables that merge each row as it comes: the
/// buckets hold about two rows per group at most, the result is the hash table's, and every state,
/// merged or kept, is dropped once.
#[test]
fn test_staged_groups_compact_repeated_payloads() {
    for (name, inputs, bits) in [
        ("ints", StagedInputs::ints(40_000, 40_000, 30), 0),
        (
            "ints, 4 buckets",
            StagedInputs::ints(200_000, 200_000, 12),
            2,
        ),
        ("strings", StagedInputs::strings(40_000, 40_000, 20), 0),
        (
            "nullable ints",
            StagedInputs::nullable_ints(50_000, 50_000, 16),
            0,
        ),
    ] {
        // Payloads of this node, and the serialized states another node sends.
        for (input, kind) in [("payloads", 0), ("serialized", 2)] {
            let fixture = TrackedHeapFixture::new();
            {
                let (direct, staged) = inputs.aggregate(&fixture, 0, bits, |_| kind);
                let groups = direct.payload.len();
                // Every block sends every group, a dozen times or more: the buckets moved to tables,
                // which took the rows that came after a batch of 4K rows at a time.
                let batches = (4 * 1024) << bits;
                assert!(
                    staged.staged_rows() < batches.min(staged.len() / 4),
                    "{name}, {input}: {} rows staged for {groups} groups, {} sent",
                    staged.staged_rows(),
                    staged.len(),
                );
                let expected = fixture.merge_result_block(direct);
                let blocks = staged_blocks(staged, false);
                let staged =
                    DataBlock::concat(&blocks.into_iter().map(|(_, b)| b).collect::<Vec<_>>())
                        .unwrap();
                assert_eq!(staged.num_rows(), groups, "{name}, {input}");
                assert_block_value_sort_eq(&expected, &staged);
            }
            fixture.assert_all_states_dropped();
        }
    }
}

/// A bucket whose groups were distinct at first waits long before it is aggregated in place
/// again; once its groups start to repeat, it still grows by at most 512K rows before it is.
#[test]
fn test_staged_groups_compact_bounds_late_repeats() {
    let inputs = StagedInputs::ints(40_000, 40_000, 20);
    let fixture = TrackedHeapFixture::new();
    {
        let mut direct = inputs.table(&fixture, HashTableConfig::default());
        let mut staged = StagedGroups::new(inputs.group_types.clone(), fixture.aggrs(), 0, 0);
        let mut flush_state = PayloadFlushState::default();
        let mut most = 0;
        for i in 0..inputs.blocks.len() {
            inputs.add(&fixture, i, 0, &mut direct, &mut staged, &mut flush_state);
            most = most.max(staged.staged_rows());
        }
        // The first 40K distinct groups would put the next compaction 16 times later, at 640K
        // rows.
        assert!(most <= 512 * 1024 + 40_000, "{most} rows staged");
        let expected = fixture.merge_result_block(direct);
        let blocks = staged_blocks(staged, false);
        let staged =
            DataBlock::concat(&blocks.into_iter().map(|(_, b)| b).collect::<Vec<_>>()).unwrap();
        assert_block_value_sort_eq(&expected, &staged);
    }
    fixture.assert_all_states_dropped();
}

/// Raw rows go to a table of their own while other inputs are staged, and the two meet at the
/// output: the groups of the table merge with the rows of the buckets when they are the more,
/// with buckets moved to tables too, and move to the buckets when they are the fewer; the result
/// is the hash table's, and every state is dropped once.
#[test]
fn test_staged_groups_raw_rows_and_staged_rows() {
    // A name, the inputs, the bits of the buckets, and the kind of each input, see `add`.
    type Case = (&'static str, StagedInputs, u64, fn(usize) -> usize);
    let cases: Vec<Case> = vec![
        // A payload, serialized states, then raw rows: the raw rows hold the most groups.
        (
            "raw groups the more",
            StagedInputs::ints(60_000, 60_000, 6),
            2,
            |i| [0, 2].get(i).copied().unwrap_or(1),
        ),
        // Raw rows first, then payloads of every group: the buckets hold the most rows.
        (
            "staged rows the more",
            StagedInputs::ints(60_000, 60_000, 6),
            2,
            |i| if i == 0 { 1 } else { 0 },
        ),
        // Payloads of every group again and again move the buckets to tables, then raw rows.
        (
            "bucket tables and raw rows",
            StagedInputs::ints(20_000, 20_000, 24),
            0,
            |i| if i < 16 { 0 } else { 1 },
        ),
        (
            "strings, raw groups the more",
            StagedInputs::strings(20_000, 20_000, 4),
            1,
            |i| if i == 0 { 0 } else { 1 },
        ),
    ];
    for (name, inputs, bits, kind) in cases {
        let fixture = TrackedHeapFixture::new();
        {
            let (direct, staged) = inputs.aggregate(&fixture, 0, bits, kind);
            let groups = direct.payload.len();
            let expected = fixture.merge_result_block(direct);
            let blocks = staged_blocks(staged, false);
            let staged =
                DataBlock::concat(&blocks.into_iter().map(|(_, b)| b).collect::<Vec<_>>()).unwrap();
            assert_eq!(staged.num_rows(), groups, "{name}");
            assert_block_value_sort_eq(&expected, &staged);
        }
        fixture.assert_all_states_dropped();
    }
}

/// Constant columns, a group key and an argument, are repeated into each bucket, and give the
/// groups of the hash table.
#[test]
fn test_staged_groups_const_columns() {
    let fixture = TrackedHeapFixture::new();
    {
        let types = vec![Int64Type::data_type(), DataType::String];
        let mut direct = AggregateHashTable::new(
            types.clone(),
            fixture.aggrs(),
            HashTableConfig::default(),
            Arc::new(Bump::new()),
        );
        let mut staged = StagedGroups::new(types, fixture.aggrs(), 0, 2);
        let mut flush_state = PayloadFlushState::default();
        let rows = 50_000;
        for block in 0..4 {
            let keys = (0..rows).map(|i| ((i * 7919 + block * 13) % 30_000) as i64);
            let constant = format!("a constant key long enough for the arena {}", block % 2);
            let groups: Vec<BlockEntry> = vec![
                Int64Type::from_data(keys.collect::<Vec<_>>()).into(),
                BlockEntry::Const(Scalar::String(constant), DataType::String, rows),
            ];
            let markers = [vec![BlockEntry::Const(
                Scalar::Number(NumberScalar::UInt64(0)),
                UInt64Type::data_type(),
                rows,
            )]];
            let params: Vec<ProjectedBlock> = markers.iter().map(|v| v.into()).collect();
            direct
                .add_raw_groups(&mut flush_state, (&groups).into(), &params, rows)
                .unwrap();
            staged
                .add_rows(
                    &mut flush_state,
                    (&groups).into(),
                    &params,
                    (&[]).into(),
                    rows,
                )
                .unwrap();
        }
        let expected = fixture.merge_result_block(direct);
        let blocks = staged_blocks(staged, false);
        let staged =
            DataBlock::concat(&blocks.into_iter().map(|(_, b)| b).collect::<Vec<_>>()).unwrap();
        assert_eq!(staged.num_rows(), 60_000);
        assert_block_value_sort_eq(&expected, &staged);
    }
    fixture.assert_all_states_dropped();
}

/// Decimals held wider than their precision needs, inside a tuple key, an array argument and a
/// constant array argument: a key is one group whatever the width its decimal is held at, and the
/// buckets buffer the values at the width of their precision.
#[test]
fn test_staged_groups_nested_non_strict_decimals() {
    let size = DecimalSize::new_unchecked(10, 2);
    let decimal = DataType::Decimal(size);
    let key_type = DataType::Tuple(vec![decimal.clone(), Int64Type::data_type()]);
    let array_type = DataType::Array(Box::new(decimal.clone()));
    let rows = 20_000;
    // Every key in every block; the decimal of the key is held at 128 bits in every other block.
    let key = |strict: bool, block: usize| -> BlockEntry {
        let keys = (0..rows).map(|i| (i * 7919 + block * 104_729) % 5_000);
        let keys = keys.collect::<Vec<_>>();
        let values = keys.iter().map(|k| *k as i64 * 3 - 7_000);
        let decimals = match strict {
            true => DecimalColumn::Decimal64(values.collect(), size),
            false => DecimalColumn::Decimal128(values.map(i128::from).collect(), size),
        };
        let ints = Int64Type::from_data(keys.iter().map(|k| *k as i64 % 7).collect::<Vec<_>>());
        Column::Tuple(vec![Column::Decimal(decimals), ints]).into()
    };
    let wide = |values: Vec<i128>| Column::Decimal(DecimalColumn::Decimal128(values.into(), size));
    let arrays: BlockEntry = Column::Array(Box::new(ArrayColumn::new(
        wide((0..rows as i128).collect()),
        (0..=rows as u64).collect(),
    )))
    .into();
    let constant = BlockEntry::Const(Scalar::Array(wide(vec![1, 2, 3])), array_type, rows);
    let fixture = TrackedHeapFixture::new();
    {
        let mut direct = AggregateHashTable::new(
            vec![key_type.clone()],
            fixture.aggrs(),
            HashTableConfig::default(),
            Arc::new(Bump::new()),
        );
        let mut staged = StagedGroups::new(vec![key_type], fixture.aggrs(), 0, 2);
        let mut flush_state = PayloadFlushState::default();
        for block in 0..6 {
            let args = [vec![
                UInt64Type::from_data(vec![0u64; rows]).into(),
                arrays.clone(),
                constant.clone(),
            ]];
            let params: Vec<ProjectedBlock> = args.iter().map(|v| v.into()).collect();
            let strict = [key(true, block)];
            direct
                .add_raw_groups(&mut flush_state, (&strict).into(), &params, rows)
                .unwrap();
            let keys = [key(block % 2 == 1, block)];
            staged
                .add_rows(
                    &mut flush_state,
                    (&keys).into(),
                    &params,
                    (&[]).into(),
                    rows,
                )
                .unwrap();
        }
        let expected = fixture.merge_result_block(direct);
        let blocks = staged_blocks(staged, false);
        let staged =
            DataBlock::concat(&blocks.into_iter().map(|(_, b)| b).collect::<Vec<_>>()).unwrap();
        assert_eq!(staged.num_rows(), 5_000);
        assert_block_value_sort_eq(&expected, &staged);
    }
    fixture.assert_all_states_dropped();
}

/// Boolean and binary group keys, alone and in a tuple, as raw rows and as serialized states:
/// the buckets buffer them by their own paths, and give the groups of the hash table.
#[test]
fn test_staged_groups_boolean_and_binary_columns() {
    let rows = 30_000;
    let ints = |block: usize| -> Column {
        Int64Type::from_data(
            (0..rows)
                .map(|i| ((i * 7919 + block) % 5_000) as i64)
                .collect::<Vec<_>>(),
        )
    };
    let bools = |block: usize| -> Column {
        Column::Boolean((0..rows).map(|i| (i + block) % 3 == 0).collect::<Bitmap>())
    };
    let binaries = |block: usize| -> Column {
        let values = (0..rows).map(|i| format!("a binary value {}", (i + block) % 7).into_bytes());
        BinaryType::from_data(values.collect::<Vec<_>>())
    };
    let tuple_type = DataType::Tuple(vec![
        Int64Type::data_type(),
        DataType::Boolean,
        DataType::Binary,
    ]);
    // The group columns of each block.
    type Keys<'a> = Box<dyn Fn(usize) -> Vec<BlockEntry> + 'a>;
    let shapes: Vec<(&str, Vec<DataType>, Keys)> = vec![
        (
            "columns",
            vec![Int64Type::data_type(), DataType::Boolean, DataType::Binary],
            Box::new(|b| vec![ints(b).into(), bools(b).into(), binaries(b).into()]),
        ),
        (
            "tuple",
            vec![tuple_type],
            Box::new(|b| vec![Column::Tuple(vec![ints(b), bools(b), binaries(b)]).into()]),
        ),
    ];
    for (name, types, keys) in shapes {
        for serialized in [false, true] {
            let fixture = TrackedHeapFixture::new();
            {
                let mut direct = AggregateHashTable::new(
                    types.clone(),
                    fixture.aggrs(),
                    HashTableConfig::default(),
                    Arc::new(Bump::new()),
                );
                let mut staged = StagedGroups::new(types.clone(), fixture.aggrs(), 0, 2);
                let mut flush_state = PayloadFlushState::default();
                for block in 0..4 {
                    let groups = keys(block);
                    let markers = [vec![UInt64Type::from_data(vec![0u64; rows]).into()]];
                    let params: Vec<ProjectedBlock> = markers.iter().map(|v| v.into()).collect();
                    if !serialized {
                        direct
                            .add_raw_groups(&mut flush_state, (&groups).into(), &params, rows)
                            .unwrap();
                        staged
                            .add_rows(
                                &mut flush_state,
                                (&groups).into(),
                                &params,
                                (&[]).into(),
                                rows,
                            )
                            .unwrap();
                        continue;
                    }
                    let mut partial = AggregateHashTable::new(
                        types.clone(),
                        fixture.aggrs(),
                        HashTableConfig::default().with_initial_radix_bits(0),
                        Arc::new(Bump::new()),
                    );
                    partial
                        .add_groups(
                            &mut ProbeState::default(),
                            (&groups).into(),
                            &params,
                            (&[]).into(),
                            rows,
                        )
                        .unwrap();
                    let block = partial.payload.aggregate_flush_all().unwrap();
                    let states = ProjectedBlock::project(&[0], &block);
                    let keys = (1..=types.len()).collect::<Vec<_>>();
                    let keys = ProjectedBlock::project(&keys, &block);
                    let n = block.num_rows();
                    direct
                        .add_serialized_groups(&mut flush_state, keys, states, n)
                        .unwrap();
                    staged
                        .add_rows(&mut flush_state, keys, &[], states, n)
                        .unwrap();
                }
                let groups = direct.payload.len();
                let expected = fixture.merge_result_block(direct);
                let blocks = staged_blocks(staged, false);
                let staged =
                    DataBlock::concat(&blocks.into_iter().map(|(_, b)| b).collect::<Vec<_>>())
                        .unwrap();
                assert_eq!(staged.num_rows(), groups, "{name}, serialized {serialized}");
                assert_block_value_sort_eq(&expected, &staged);
            }
            fixture.assert_all_states_dropped();
        }
    }
}

/// A column shorter than the rows of its block is refused, rather than read past its end.
#[test]
#[should_panic(expected = "a column of another length than its rows")]
fn test_staged_groups_reject_short_columns() {
    let fixture = TrackedHeapFixture::new();
    let mut staged = StagedGroups::new(vec![Int64Type::data_type()], fixture.aggrs(), 0, 2);
    let groups: Vec<BlockEntry> = vec![Int64Type::from_data(vec![1i64, 2, 3, 4]).into()];
    let markers = [vec![UInt64Type::from_data(vec![0u64; 2]).into()]];
    let params: Vec<ProjectedBlock> = markers.iter().map(|v| v.into()).collect();
    let _ = staged.add_rows(
        &mut PayloadFlushState::default(),
        (&groups).into(),
        &params,
        (&[]).into(),
        4,
    );
}

/// The groups of a spill bucket, restored from its serialized blocks into a table of the inputs'
/// aggregates.
fn restore_spill(
    inputs: &StagedInputs,
    fixture: &TrackedHeapFixture,
    blocks: &[&DataBlock],
) -> DataBlock {
    let mut flush_state = PayloadFlushState::default();
    let mut restored = inputs.table(fixture, HashTableConfig::default());
    for block in blocks {
        restored
            .add_serialized_groups(
                &mut flush_state,
                ProjectedBlock::project(&[1], block),
                ProjectedBlock::project(&[0], block),
                block.num_rows(),
            )
            .unwrap();
    }
    fixture.merge_result_block(restored)
}

/// The serialized groups of the staged buckets, as a spill writes them, go to the spill bucket a
/// hash table spilling at the same depth writes them to: each spill bucket restores alone to the
/// groups of that table's bucket, also mixed with the blocks that table spilled there.
#[test]
fn test_staged_groups_serialize_for_spill() {
    for inputs in [
        StagedInputs::strings(20_000, 20_000, 3),
        StagedInputs::ints(200_000, 600_000, 3),
        // Every group in each of 12 blocks: the buckets move to tables, and spill from there.
        StagedInputs::ints(20_000, 20_000, 12),
    ] {
        for kind in [(|i| i % 3) as fn(usize) -> usize, |_| 0, |_| 1, |_| 2] {
            let fixture = TrackedHeapFixture::new();
            {
                // Spill depth 1: two bits of the group hash from bit 2, the first two bits of
                // the staged buckets.
                let config = HashTableConfig::default()
                    .with_initial_radix_bits(2)
                    .with_partition_start_bit(2);
                let (table, staged) = inputs.aggregate_with(&fixture, config, 2, 4, kind);
                let mut staged_spill = vec![vec![]; 4];
                for (bucket, block) in staged_blocks(staged, true) {
                    staged_spill[bucket >> 2].push(block);
                }
                let table_spill = table
                    .payload
                    .into_bucket_payloads()
                    .map(|(_, payload)| payload.aggregate_flush_all().unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(table_spill.len(), 4);
                for (bucket, table_block) in table_spill.iter().enumerate() {
                    let staged_blocks = staged_spill[bucket].iter().collect::<Vec<_>>();
                    assert!(table_block.num_rows() > 0, "bucket {bucket}");
                    assert_block_value_sort_eq(
                        &restore_spill(&inputs, &fixture, &[table_block]),
                        &restore_spill(&inputs, &fixture, &staged_blocks),
                    );
                    // The same groups spilled twice, once from each: each group merges once.
                    let mut mixed = staged_blocks.clone();
                    mixed.push(table_block);
                    assert_block_value_sort_eq(
                        &restore_spill(&inputs, &fixture, &[table_block, table_block]),
                        &restore_spill(&inputs, &fixture, &mixed),
                    );
                }
            }
            fixture.assert_all_states_dropped();
        }
    }
}
