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

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::Scalar;
use databend_common_expression::SourceSchemaIndex;
use databend_common_expression::type_check::check_cast;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::processors::Transform;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_sql::parse_exprs_to_field_index;
use databend_common_storages_factory::Table;

use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

/// Fills the default values of the columns that the NOT MATCHED clause of a block does not
/// insert, and orders the columns as the target table does. A block of a NOT MATCHED clause
/// carries the clause's `SourceSchemaIndex` as its meta. A block without meta holds the rows a
/// MATCHED clause updated: it already has every non-computed column of the target, in order.
pub struct TransformResortAddOnWithoutSourceSchema {
    expression_transforms: Vec<Option<CompoundBlockOperator>>,
    // data_schemas[i] means the i-th op's result block's schema.
    data_schemas: HashMap<usize, DataSchemaRef>,
    trigger_non_null_errors: Vec<Option<ErrorCode>>,
    output_num_fields: usize,
}

pub fn build_expression_transform(
    input_schema: DataSchemaRef,
    output_schema: DataSchemaRef,
    table: Arc<dyn Table>,
    ctx: Arc<QueryContext>,
) -> Result<CompoundBlockOperator> {
    let mut exprs = Vec::with_capacity(output_schema.fields().len());
    for f in output_schema.fields().iter() {
        let expr = if !input_schema.has_field(f.name()) {
            if let Some(default_expr) = f.default_expr() {
                let expr =
                    parse_exprs_to_field_index(ctx.clone(), table.clone(), default_expr)?.remove(0);
                check_cast(None, false, expr, f.data_type(), &BUILTIN_FUNCTIONS)?
            } else {
                // #issue13932
                // if there is a non-null constraint, we should return an error
                // although we will give a valid default value. for example:
                // 1. (a int not null), we give zero
                // 2. (a int), we give null
                // but for pg or snowflake, if a field is non-null, it will return
                // a non-null error (it means they will give a null as the default value).
                if !f.is_nullable() {
                    // if we have a user-specified default expr, it must satisfy the non-null constraint
                    // in table-create phase. So we just consider default_expr is none.
                    return Err(ErrorCode::BadArguments(format!(
                        "null value in column `{}` of table `{}` violates not-null constraint",
                        f.name(),
                        table.name()
                    )));
                }
                let default_value = Scalar::default_value(f.data_type());
                Constant {
                    span: None,
                    scalar: default_value,
                    data_type: f.data_type().clone(),
                }
                .into()
            }
        } else {
            let field = input_schema.field_with_name(f.name()).unwrap();
            let id = input_schema.index_of(f.name()).unwrap();
            ColumnRef {
                span: None,
                id,
                data_type: field.data_type().clone(),
                display_name: field.name().clone(),
            }
            .into()
        };
        exprs.push(expr);
    }

    let func_ctx = ctx.get_function_context()?;
    Ok(CompoundBlockOperator {
        ctx: func_ctx,
        operators: vec![BlockOperator::Map {
            exprs,
            projections: None,
        }],
    })
}

impl TransformResortAddOnWithoutSourceSchema
where Self: Transform
{
    /// `output_schema` is the non-computed columns of the target table.
    pub fn try_new(
        output_schema: DataSchemaRef,
        data_schemas: HashMap<usize, DataSchemaRef>,
        expression_transforms: Vec<Option<CompoundBlockOperator>>,
        trigger_non_null_errors: Vec<Option<ErrorCode>>,
    ) -> Result<Self> {
        Ok(Self {
            data_schemas,
            expression_transforms,
            trigger_non_null_errors,
            output_num_fields: output_schema.num_fields(),
        })
    }
}

impl Transform for TransformResortAddOnWithoutSourceSchema {
    const NAME: &'static str = "AddOnWithoutSourceSchemaTransform";

    fn transform(&mut self, mut block: DataBlock) -> Result<DataBlock> {
        let Some(meta) = block.get_meta() else {
            if block.num_columns() != self.output_num_fields {
                return Err(ErrorCode::Internal(format!(
                    "merge into: an updated block holds {} columns, expected {}",
                    block.num_columns(),
                    self.output_num_fields
                )));
            }
            return Ok(block);
        };
        let input_schema_idx = *SourceSchemaIndex::downcast_ref_from(meta).ok_or_else(|| {
            ErrorCode::Internal("merge into: an inserted block has no source schema index")
        })?;
        if let Some(error_code) = &self.trigger_non_null_errors[input_schema_idx] {
            return Err(error_code.clone());
        }
        assert!(self.expression_transforms[input_schema_idx].is_some());
        block = self.expression_transforms[input_schema_idx]
            .as_mut()
            .unwrap()
            .transform(block)?;
        let input_schema = self.data_schemas.get(&input_schema_idx).unwrap();
        let columns = block.columns()[input_schema.num_fields()..].to_owned();
        Ok(DataBlock::new(columns, block.num_rows()))
    }
}
