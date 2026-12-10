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

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::Domain;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_common_sql::plans::RuntimeFilterOp;

use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::JoinRuntimeFilterPacket;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::RuntimeFilterPacket;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::SerializableDomain;
use crate::pipelines::processors::transforms::hash_join::util::hash_by_method_for_bloom;

struct SingleFilterBuilder {
    id: usize,
    inlist_data_type: DataType,
    hash_method: HashMethodKind,

    min_max_domain: Option<Domain>,
    min_max_overflowed: bool,
    min_max_threshold: usize,

    inlist_builder: Option<ColumnBuilder>,
    inlist_threshold: usize,

    bloom_hashes: Option<Vec<u64>>,
    bloom_threshold: usize,
}

impl SingleFilterBuilder {
    fn new(
        desc: &RuntimeFilterDesc,
        inlist_threshold: usize,
        bloom_threshold: usize,
        min_max_threshold: usize,
    ) -> Result<Self> {
        let data_type = desc.build_key.data_type().clone();
        let bloom_data_type = data_type.remove_nullable();
        let hash_method = DataBlock::choose_hash_method_with_types(&[bloom_data_type.clone()])?;

        Ok(Self {
            id: desc.id,
            inlist_data_type: bloom_data_type,
            hash_method,
            min_max_domain: None,
            min_max_overflowed: !desc.enable_min_max_runtime_filter || min_max_threshold == 0,
            min_max_threshold: if desc.enable_min_max_runtime_filter {
                min_max_threshold
            } else {
                0
            },
            inlist_builder: None,
            inlist_threshold: if desc.enable_inlist_runtime_filter {
                inlist_threshold
            } else {
                0
            },
            bloom_hashes: None,
            bloom_threshold: if desc.enable_bloom_runtime_filter {
                bloom_threshold
            } else {
                0
            },
        })
    }

    fn add_column(&mut self, column: &Column, total_rows: usize) -> Result<()> {
        let new_total = total_rows + column.len();
        self.add_min_max(column, new_total);
        self.add_inlist(column, new_total);
        self.add_bloom(column, new_total)?;
        Ok(())
    }

    fn add_min_max(&mut self, column: &Column, new_total: usize) {
        if self.min_max_overflowed || new_total > self.min_max_threshold {
            self.min_max_overflowed = true;
            self.min_max_domain = None;
            return;
        }
        if let Some(col_domain) = non_null_domain(column) {
            self.min_max_domain = Some(match self.min_max_domain.take() {
                Some(d) => d.merge(&col_domain),
                None => col_domain,
            });
        }
    }

    fn add_inlist(&mut self, column: &Column, new_total: usize) {
        if new_total > self.inlist_threshold {
            self.inlist_builder = None;
            return;
        }
        let column = column.remove_nullable();
        let mut builder = match self.inlist_builder.take() {
            Some(b) => b,
            None => ColumnBuilder::with_capacity(&self.inlist_data_type, column.len()),
        };
        builder.append_column(&column);
        self.inlist_builder = Some(builder);
    }

    fn add_bloom(&mut self, column: &Column, new_total: usize) -> Result<()> {
        if new_total > self.bloom_threshold {
            self.bloom_hashes = None;
            return Ok(());
        }
        let mut hashes = match self.bloom_hashes.take() {
            Some(h) => h,
            None => Vec::with_capacity(column.len()),
        };
        hashes.reserve(column.len());
        let entry = BlockEntry::from(column.remove_nullable());
        hash_by_method_for_bloom(
            &self.hash_method,
            (&[entry]).into(),
            column.len(),
            &mut hashes,
        )?;
        self.bloom_hashes = Some(hashes);
        Ok(())
    }

    fn finish(mut self, func_ctx: &FunctionContext) -> Result<RuntimeFilterPacket> {
        let min_max_all_null = !self.min_max_overflowed && self.min_max_domain.is_none();
        let min_max = self.min_max_domain.take().map(|domain| {
            let (min, max) = domain.to_minmax();
            SerializableDomain { min, max }
        });

        let inlist = if let Some(builder) = self.inlist_builder.take() {
            let column = builder.build();
            if column.len() == 0 {
                None
            } else {
                Some(dedup_column(column, func_ctx, &self.inlist_data_type)?)
            }
        } else {
            None
        };

        let bloom = self.bloom_hashes.take();

        Ok(RuntimeFilterPacket {
            id: self.id,
            min_max,
            min_max_all_null,
            inlist,
            bloom,
        })
    }
}

pub struct RuntimeFilterLocalBuilder {
    func_ctx: FunctionContext,
    builders: Vec<SingleFilterBuilder>,
    total_rows: usize,
    runtime_filters: Vec<RuntimeFilterDesc>,
    /// Set when a range bound fails to evaluate; the join then builds no runtime filter.
    disabled: bool,
}

impl RuntimeFilterLocalBuilder {
    pub fn try_create(
        func_ctx: &FunctionContext,
        descs: Vec<RuntimeFilterDesc>,
        inlist_threshold: usize,
        bloom_threshold: usize,
        min_max_threshold: usize,
    ) -> Result<Option<Self>> {
        if descs.is_empty() {
            return Ok(None);
        }

        let mut builders = Vec::with_capacity(descs.len());
        for desc in descs.iter() {
            builders.push(SingleFilterBuilder::new(
                desc,
                inlist_threshold,
                bloom_threshold,
                min_max_threshold,
            )?);
        }

        Ok(Some(Self {
            func_ctx: func_ctx.clone(),
            builders,
            total_rows: 0,
            runtime_filters: descs,
            disabled: false,
        }))
    }

    pub fn add_block(&mut self, block: &DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        if !self.disabled {
            let evaluator = Evaluator::new(block, &self.func_ctx, &BUILTIN_FUNCTIONS);
            for (builder, desc) in self.builders.iter_mut().zip(self.runtime_filters.iter()) {
                let value = match evaluator.run(&desc.build_key) {
                    Ok(value) => value,
                    // A range bound comes from a non-equi predicate, which the join only
                    // evaluates on matched pairs: a build row it fails on must not fail the
                    // query. An equality key is evaluated by the hash table build anyway.
                    Err(_) if desc.op != RuntimeFilterOp::Eq => {
                        self.disabled = true;
                        break;
                    }
                    Err(e) => return Err(e),
                };
                let column =
                    value.convert_to_full_column(desc.build_key.data_type(), block.num_rows());
                builder.add_column(&column, self.total_rows)?;
            }
        }

        self.total_rows += block.num_rows();
        Ok(())
    }

    pub fn finish(self, spill_happened: bool) -> Result<JoinRuntimeFilterPacket> {
        let total_rows = self.total_rows;

        if spill_happened || self.disabled {
            return Ok(JoinRuntimeFilterPacket::disable_all(total_rows));
        }

        if total_rows == 0 {
            return Ok(JoinRuntimeFilterPacket::complete_without_filters(0));
        }

        let packets: Vec<_> = self
            .builders
            .into_iter()
            .map(|b| {
                let id = b.id;
                b.finish(&self.func_ctx).map(|p| (id, p))
            })
            .collect::<Result<_>>()?;

        Ok(JoinRuntimeFilterPacket::complete(
            packets.into_iter().collect(),
            total_rows,
        ))
    }
}

fn non_null_domain(column: &Column) -> Option<Domain> {
    if column.len() == 0 {
        return None;
    }
    match column {
        Column::Null { .. } => None,
        Column::Nullable(col) => {
            let null_count = col.validity().null_count();
            if null_count == col.len() {
                None
            } else if null_count > 0 {
                Some(col.column().clone().filter(col.validity()).domain())
            } else {
                Some(col.column().domain())
            }
        }
        col => Some(col.domain()),
    }
}

fn dedup_column(
    column: Column,
    func_ctx: &FunctionContext,
    data_type: &DataType,
) -> Result<Column> {
    let array_expr = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Array(column),
        data_type: DataType::Array(Box::new(data_type.clone())),
    });
    let expr = local_fn!("array_distinct").call(vec![array_expr])?;
    let evaluator = Evaluator::new_constant(func_ctx, &BUILTIN_FUNCTIONS);
    let value = evaluator.run(&expr)?;

    Ok(value.into_scalar().unwrap().into_array().unwrap())
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::StringType;

    use super::*;

    #[test]
    fn test_inlist_runtime_filter_removes_nullable_build_key() -> Result<()> {
        let desc = RuntimeFilterDesc {
            id: 0,
            op: databend_common_sql::plans::RuntimeFilterOp::Eq,
            build_key_index: None,
            single_row_build: false,
            build_key: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::Nullable(Box::new(DataType::String)),
                display_name: "build_key".to_string(),
            }),
            probe_targets: vec![],
            build_table_rows: Some(2),
            probe_table_rows: None,
            enable_bloom_runtime_filter: false,
            enable_inlist_runtime_filter: true,
            enable_min_max_runtime_filter: false,
        };

        let mut builder = SingleFilterBuilder::new(&desc, 10, 0, 0)?;
        let column = StringType::from_opt_data(vec![Some("a"), Some("b")]);
        builder.add_column(&column, 0)?;

        let packet = builder.finish(&FunctionContext::default())?;
        let inlist = packet.inlist.unwrap();
        assert_eq!(inlist.data_type(), DataType::String);
        assert_eq!(inlist.len(), 2);
        assert!(!packet.min_max_all_null);
        Ok(())
    }

    fn make_desc(
        op: RuntimeFilterOp,
        data_type: DataType,
        single_row_build: bool,
    ) -> RuntimeFilterDesc {
        RuntimeFilterDesc {
            id: 0,
            op,
            build_key_index: None,
            single_row_build,
            build_key: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: data_type.clone(),
                display_name: "b".to_string(),
            }),
            probe_targets: vec![(
                Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: "p".to_string(),
                    data_type,
                    display_name: "p".to_string(),
                }),
                3,
            )],
            build_table_rows: Some(2),
            probe_table_rows: None,
            enable_bloom_runtime_filter: false,
            enable_inlist_runtime_filter: false,
            enable_min_max_runtime_filter: true,
        }
    }

    #[test]
    fn test_local_builder_nullable_ignores_null_backing_slots() -> Result<()> {
        let desc = make_desc(
            RuntimeFilterOp::Gte,
            DataType::Number(NumberDataType::Int64).wrap_nullable(),
            false,
        );
        let mut builder = SingleFilterBuilder::new(&desc, 0, 0, 10)?;
        // Backing buffer for NULL slots contains 0, which must not pull min down from 50 to 0.
        builder.add_column(&Int64Type::from_opt_data(vec![None, Some(50), Some(80)]), 0)?;
        let packet = builder.finish(&FunctionContext::default())?;
        assert!(!packet.min_max_all_null);
        assert_eq!(
            packet.min_max,
            Some(SerializableDomain {
                min: Scalar::Number(NumberScalar::Int64(50)),
                max: Scalar::Number(NumberScalar::Int64(80)),
            })
        );
        Ok(())
    }

    #[test]
    fn test_local_builder_all_null_marks_flag_without_domain() -> Result<()> {
        let desc = make_desc(
            RuntimeFilterOp::Gte,
            DataType::Number(NumberDataType::Int64).wrap_nullable(),
            false,
        );
        let mut builder = SingleFilterBuilder::new(&desc, 0, 0, 10)?;
        builder.add_column(&Int64Type::from_opt_data(vec![None, None]), 0)?;
        let packet = builder.finish(&FunctionContext::default())?;
        assert!(packet.min_max.is_none());
        assert!(packet.min_max_all_null);
        Ok(())
    }

    #[test]
    fn test_local_builder_threshold_overflow_clears_domain_and_all_null_flag() -> Result<()> {
        let desc = make_desc(
            RuntimeFilterOp::Gte,
            DataType::Number(NumberDataType::Int64).wrap_nullable(),
            false,
        );
        let mut builder = SingleFilterBuilder::new(&desc, 0, 0, 2)?;
        builder.add_column(&Int64Type::from_opt_data(vec![None, None, None]), 0)?;
        let packet = builder.finish(&FunctionContext::default())?;
        assert!(packet.min_max.is_none());
        assert!(!packet.min_max_all_null);
        Ok(())
    }
}
