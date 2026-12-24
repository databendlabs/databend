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

//! Range pruning of `contains(<constant array>, x)`, the form of a long `x IN (...)` list.
//!
//! Folding sees the constant array as the range of its elements, so it keeps every block whose
//! range of `x` lies between two of them. A top-level conjunct of this form drops the block
//! instead when none of the elements lies in the range of `x`.

use std::borrow::Cow;
use std::collections::HashMap;

use databend_common_expression::Column;
use databend_common_expression::Constant;
use databend_common_expression::ConstantFolder;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_functions::BUILTIN_FUNCTIONS;

/// Longer lists are only folded.
const MAX_VALUES: usize = 65_536;

/// A conjunct that is true only on rows where `arg` equals one of `values`.
#[derive(Clone)]
pub(super) struct InList {
    arg: Expr<String>,
    /// The elements of a NULL-free constant array, sorted and distinct.
    values: Vec<Scalar>,
}

/// The conjuncts of `expr` under `and` and `and_filters` that are an [`InList`], also below
/// `is_true` and casts between booleans, which are true only where their argument is.
pub(super) fn in_list_conjuncts(expr: &Expr<String>) -> Vec<InList> {
    let mut lists = Vec::new();
    let mut parts = vec![expr];
    while let Some(part) = parts.pop() {
        match part {
            Expr::FunctionCall(call)
                if matches!(call.function.signature.name.as_str(), "and" | "and_filters") =>
            {
                parts.extend(call.args.iter());
            }
            _ => lists.extend(in_list(part)),
        }
    }
    lists
}

fn in_list(expr: &Expr<String>) -> Option<InList> {
    let call = match expr {
        Expr::Cast(cast) if is_boolean(&cast.dest_type) && is_boolean(cast.expr.data_type()) => {
            return in_list(&cast.expr);
        }
        Expr::FunctionCall(call) => call,
        _ => return None,
    };
    match (call.function.signature.name.as_str(), call.args.as_slice()) {
        ("is_true", [arg]) => in_list(arg),
        ("contains", [array, arg]) => {
            let array = constant_array(array)?;
            let data_type = arg.data_type().remove_nullable();
            // Scalars of other types do not compare by value.
            if !matches!(
                data_type,
                DataType::Number(_)
                    | DataType::String
                    | DataType::Date
                    | DataType::Timestamp
                    | DataType::TimestampNtz
            ) || array.data_type().remove_nullable() != data_type
                || array.len() > MAX_VALUES
            {
                return None;
            }
            // `contains([.., NULL], NULL)` is true, so skip exact pruning when the array holds NULL.
            let mut values = Vec::with_capacity(array.len());
            for value in array.iter() {
                if value.is_null() {
                    return None;
                }
                values.push(value.to_owned());
            }
            values.sort();
            values.dedup();
            Some(InList {
                arg: arg.clone(),
                values,
            })
        }
        _ => None,
    }
}

/// The elements of `expr`, a constant array, also below a cast that only makes it nullable,
/// as binding to a nullable column adds.
fn constant_array(expr: &Expr<String>) -> Option<&Column> {
    match expr {
        Expr::Constant(Constant {
            scalar: Scalar::Array(array),
            ..
        }) => Some(array),
        Expr::Cast(cast) if cast.dest_type.remove_nullable() == *cast.expr.data_type() => {
            constant_array(&cast.expr)
        }
        _ => None,
    }
}

fn is_boolean(data_type: &DataType) -> bool {
    data_type.remove_nullable() == DataType::Boolean
}

impl InList {
    /// Whether `arg` may equal one of the values on a row with these input domains. `false`
    /// proves the conjunct is true on no row: its argument is NULL or out of every value.
    pub(super) fn may_match(
        &self,
        input_domains: &HashMap<String, Domain>,
        func_ctx: &FunctionContext,
    ) -> bool {
        let domain = match &self.arg {
            Expr::ColumnRef(column) => input_domains.get(&column.id).map(Cow::Borrowed),
            arg => {
                let (_, domain) = ConstantFolder::fold_with_domain(
                    Cow::Borrowed(arg),
                    input_domains,
                    func_ctx,
                    &BUILTIN_FUNCTIONS,
                );
                domain.map(Cow::Owned)
            }
        };
        let Some(domain) = domain else {
            return true;
        };
        let domain = match domain.as_ref() {
            Domain::Nullable(NullableDomain { value: None, .. }) => return false,
            Domain::Nullable(NullableDomain {
                value: Some(value), ..
            }) => value.as_ref(),
            domain => domain,
        };
        // A NULL max is unknown: the range is open above.
        let (min, max) = domain.to_minmax();
        if min.is_null() {
            return true;
        }
        let first = self.values.partition_point(|value| value < &min);
        self.values
            .get(first)
            .is_some_and(|value| max.is_null() || value <= &max)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_exception::Result;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::type_check::check_cast;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::StringType;
    use databend_storages_common_table_meta::meta::ColumnStatistics;
    use databend_storages_common_table_meta::meta::StatisticsOfColumns;

    use super::*;
    use crate::RangeIndex;

    const ROWS: u64 = 10;

    fn schema() -> Arc<TableSchema> {
        Arc::new(TableSchema::new(vec![
            TableField::new(
                "a",
                TableDataType::Number(NumberDataType::Int32).wrap_nullable(),
            ),
            TableField::new("s", TableDataType::String.wrap_nullable()),
        ]))
    }

    fn column(name: &str, data_type: DataType) -> Expr<String> {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: name.to_string(),
            data_type: data_type.wrap_nullable(),
            display_name: name.to_string(),
        })
    }

    fn array(values: Column) -> Expr<String> {
        Expr::Constant(Constant {
            span: None,
            data_type: DataType::Array(Box::new(values.data_type())),
            scalar: Scalar::Array(values),
        })
    }

    fn call(name: &str, args: Vec<Expr<String>>) -> Expr<String> {
        check_function(None, name, &[], args, &BUILTIN_FUNCTIONS).unwrap()
    }

    fn a_in(values: Vec<i32>) -> Expr<String> {
        let a = column("a", DataType::Number(NumberDataType::Int32));
        call("contains", vec![array(Int32Type::from_data(values)), a])
    }

    fn s_in(values: Vec<&str>) -> Expr<String> {
        let s = column("s", DataType::String);
        call("contains", vec![array(StringType::from_data(values)), s])
    }

    fn int(v: i32) -> Scalar {
        Scalar::Number(NumberScalar::Int32(v))
    }

    fn string(v: &str) -> Scalar {
        Scalar::String(v.to_string())
    }

    /// What range pruning folds `filter` to on a block whose column `id` has these bounds.
    fn fold(filter: &Expr<String>, id: u32, min: Scalar, max: Scalar, nulls: u64) -> Option<bool> {
        let index = RangeIndex::try_create(
            FunctionContext::default(),
            filter,
            schema(),
            StatisticsOfColumns::default(),
        )
        .unwrap();
        let mut stats = StatisticsOfColumns::new();
        stats.insert(id, ColumnStatistics::new(min, max, nulls, 0, None));
        index
            .fold(&stats, Some(ROWS), None, None, |_| false)
            .unwrap()
    }

    #[test]
    fn test_in_list_drops_ranges_between_values() -> Result<()> {
        let filter = a_in(vec![100, 1, 50, 50]);
        // Within the range of the list, without a value of it.
        assert_eq!(fold(&filter, 0, int(2), int(49), 0), Some(false));
        assert_eq!(fold(&filter, 0, int(51), int(99), 3), Some(false));
        assert_eq!(fold(&filter, 0, int(101), int(200), 0), Some(false));
        assert_ne!(fold(&filter, 0, int(40), int(60), 0), Some(false));
        assert_ne!(fold(&filter, 0, int(100), int(100), 0), Some(false));
        // A block holding only the listed value is still not true on every row it may
        // hold: only folding decides that.
        assert_ne!(fold(&filter, 0, int(1), int(1), 0), Some(false));

        let filter = s_in(vec!["x", "b", "x"]);
        assert_eq!(fold(&filter, 1, string("c"), string("w"), 0), Some(false));
        assert_eq!(fold(&filter, 1, string("y"), string("z"), 0), Some(false));
        assert_ne!(fold(&filter, 1, string("a"), string("b"), 0), Some(false));
        // An unknown max leaves the range open above.
        assert_ne!(fold(&filter, 1, string("c"), Scalar::Null, 0), Some(false));
        assert_eq!(fold(&filter, 1, string("y"), Scalar::Null, 0), Some(false));
        // All NULL: `contains` is NULL on every row.
        assert_eq!(
            fold(&filter, 1, Scalar::Null, Scalar::Null, ROWS),
            Some(false)
        );
        // Unknown bounds.
        assert_ne!(fold(&filter, 1, Scalar::Null, Scalar::Null, 1), Some(false));
        Ok(())
    }

    #[test]
    fn test_in_list_only_prunes_top_level_conjuncts() -> Result<()> {
        let a_in = || a_in(vec![1, 50, 100]);
        let a = || column("a", DataType::Number(NumberDataType::Int32));
        let a_gt = |v: i32| {
            call("gt", vec![
                a(),
                Expr::Constant(Constant {
                    span: None,
                    scalar: int(v),
                    data_type: DataType::Number(NumberDataType::Int32),
                }),
            ])
        };
        let (lo, hi) = (int(2), int(49));

        let and = call("and_filters", vec![a_gt(0), a_in()]);
        assert_eq!(fold(&and, 0, lo.clone(), hi.clone(), 0), Some(false));
        // As a filter is bound to the keys of a SECONDARY index.
        let cast = check_cast(None, true, a_in(), &DataType::Boolean, &BUILTIN_FUNCTIONS)?;
        let is_true = call("is_true", vec![cast]);
        assert_eq!(fold(&is_true, 0, lo.clone(), hi.clone(), 0), Some(false));

        // `NOT IN` and `IN ... OR` are only folded.
        let not_in = call("not", vec![a_in()]);
        assert_ne!(fold(&not_in, 0, lo.clone(), hi.clone(), 0), Some(false));
        // The other OR branch can match even though the IN list misses the range.
        let or = call("or", vec![a_in(), a_gt(10)]);
        assert_ne!(fold(&or, 0, lo, hi, 0), Some(false));
        Ok(())
    }

    #[test]
    fn test_in_list_keeps_nullable_array_with_null() -> Result<()> {
        // `contains([1, 2, NULL], NULL)` is true: a block whose non-NULL range misses `[1, 2]`
        // but contains NULLs must not be pruned.
        let a = column("a", DataType::Number(NumberDataType::Int32).wrap_nullable());
        let filter = call("contains", vec![
            array(Int32Type::from_opt_data(vec![Some(1), Some(2), None])),
            a,
        ]);
        assert_ne!(fold(&filter, 0, int(9), int(10), 2), Some(false));
        assert_ne!(
            fold(&filter, 0, Scalar::Null, Scalar::Null, ROWS),
            Some(false)
        );
        Ok(())
    }
}
