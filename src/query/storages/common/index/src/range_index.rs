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

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;

use databend_common_base::base::OrderedFloat;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::ConstantFolder;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::ExprVisitor;
use databend_common_expression::FunctionCall;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::is_internal_column;
use databend_common_expression::is_stream_column;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::Decimal64Type;
use databend_common_expression::types::DecimalColumn;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberDomain;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::TimestampNtzType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::boolean::BooleanDomain;
use databend_common_expression::types::decimal::Decimal128Type;
use databend_common_expression::types::decimal::Decimal256Type;
use databend_common_expression::types::decimal::DecimalDomain;
use databend_common_expression::types::i256;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::types::number::SimpleDomain;
use databend_common_expression::types::string::StringDomain;
use databend_common_expression::visit_expr;
use databend_common_expression::with_number_mapped_type;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::StatisticsOfSpatialColumns;
use databend_storages_common_table_meta::meta::supported_stat_type;
use geo::Point;
use geo::Rect;

use super::eliminate_cast::*;
use crate::Index;
use crate::SpatialPredicate;
use crate::SpatialPredicateOp;
use crate::VirtualColumnStatsOfNames;
use crate::cast_virtual_column_statistics;
use crate::collect_spatial_predicates;
use crate::rect_contains;
use crate::rects_distance_intersect;
use crate::rects_intersect;
use crate::spatial_false_domain;

#[derive(Clone)]
pub struct RangeIndex {
    expr: Expr<String>,
    func_ctx: FunctionContext,

    // Default stats for each column if no stats are available (e.g. for new-add columns)
    default_stats: StatisticsOfColumns,
    predicates: Vec<SpatialPredicate>,
    contains_predicates: Vec<ContainsPredicate>,

    /// Per-column domain sources resolved once from the immutable expression
    /// and schema, so that each `apply` call avoids re-walking the expression
    /// tree and re-scanning the schema for every block.
    column_slots: Vec<ColumnDomainSlot>,
    /// Whether the expression contains any pattern that the cast-elimination
    /// rewrite could apply to. When false, `apply` skips the rewrite pass.
    has_rewrite_candidates: bool,
}

/// The precomputed domain source for one column referenced by the pruning
/// expression.
#[derive(Clone)]
struct ColumnDomainSlot {
    name: String,
    data_type: DataType,
    /// Leaf column ids resolved from the table schema. `None` for
    /// internal/stream columns and virtual columns.
    leaf_column_ids: Option<Vec<ColumnId>>,
    /// Whether a slot without leaf IDs may consume block-local virtual-column
    /// statistics. Internal and stream columns must always use full domains.
    virtual_stats_eligible: bool,
}

impl RangeIndex {
    pub fn try_create(
        func_ctx: FunctionContext,
        expr: &Expr<String>,
        schema: TableSchemaRef,
        default_stats: StatisticsOfColumns,
    ) -> Result<Self> {
        let (expr, predicates) = match collect_spatial_predicates(schema.clone(), expr, None)? {
            Some(result) => (result.expr, result.predicates),
            None => (expr.clone(), Vec::new()),
        };
        Ok(Self::create_from_parts(
            expr,
            func_ctx,
            schema,
            default_stats,
            predicates,
        ))
    }

    fn create_from_parts(
        expr: Expr<String>,
        func_ctx: FunctionContext,
        schema: TableSchemaRef,
        default_stats: StatisticsOfColumns,
        predicates: Vec<SpatialPredicate>,
    ) -> Self {
        // Hoist domain-independent rewrites (e.g. `int_col = '123'` =>
        // `int_col = 123`) out of the per-block path by running the rewrite
        // pass once with full input domains. A rewrite accepted under full
        // domains is valid for every block; rewrites that full domains cannot
        // prove safe (overflow-checked cast elimination) keep their candidate
        // pattern in the expression and are retried per block through
        // `has_rewrite_candidates` below, so pruning results are unchanged.
        let expr = if has_rewrite_candidates(&func_ctx, &expr) {
            let mut full_domains = HashMap::new();
            for (name, ty) in expr.column_refs() {
                full_domains.insert(name, Domain::full(&ty));
            }
            match eliminate_cast(&expr, full_domains, &func_ctx) {
                Some(rewritten) => rewritten,
                None => expr,
            }
        } else {
            expr
        };

        let (expr, contains_predicates) = collect_contains_predicates(&schema, expr);
        let contains_placeholders: HashSet<&str> = contains_predicates
            .iter()
            .map(|p| p.placeholder.as_str())
            .collect();

        let mut needed_columns = HashMap::new();
        for (name, data_type) in expr.column_refs() {
            if !contains_placeholders.contains(name.as_str()) {
                needed_columns.insert(name, data_type);
            }
        }
        for pred in &contains_predicates {
            needed_columns
                .entry(pred.col_name.clone())
                .or_insert_with(|| pred.col_data_type.clone());
        }

        let mut column_slots = Vec::with_capacity(needed_columns.len());
        for (name, data_type) in needed_columns {
            // Internal/stream columns are not stored; virtual columns have no leaf IDs.
            let virtual_stats_eligible = !is_internal_column(&name) && !is_stream_column(&name);
            let leaf_column_ids = if virtual_stats_eligible {
                let column_ids = schema.leaf_columns_of(&name);
                (!column_ids.is_empty()).then_some(column_ids)
            } else {
                None
            };
            column_slots.push(ColumnDomainSlot {
                name,
                data_type,
                leaf_column_ids,
                virtual_stats_eligible,
            });
        }
        let has_rewrite_candidates = has_rewrite_candidates(&func_ctx, &expr);
        Self {
            expr,
            func_ctx,
            default_stats,
            predicates,
            contains_predicates,
            column_slots,
            has_rewrite_candidates,
        }
    }

    pub fn try_apply_const(&self) -> Result<bool> {
        // Only return false, which means to skip this block, when the expression is folded to a constant false.
        Ok(!matches!(
            self.expr,
            Expr::Constant(Constant {
                scalar: Scalar::Boolean(false),
                ..
            })
        ))
    }

    /// Whether a block with these statistics may have a row where the expression is true:
    /// `false` only when it folds to a constant false. See [`Self::fold`] for `row_count`.
    pub fn apply<F>(
        &self,
        stats: &StatisticsOfColumns,
        row_count: Option<u64>,
        spatial_stats: Option<&StatisticsOfSpatialColumns>,
        virtual_col_stats: Option<&VirtualColumnStatsOfNames>,
        column_is_default: F,
    ) -> Result<bool>
    where
        F: Fn(&ColumnId) -> bool,
    {
        let fold = self.fold(
            stats,
            row_count,
            spatial_stats,
            virtual_col_stats,
            column_is_default,
        )?;
        Ok(fold != Some(false))
    }

    /// The constant the expression folds to on a block with these statistics, if it folds to
    /// one: `Some(true)` when it is true for every row of the block, `Some(false)` for none.
    ///
    /// `row_count` is the number of rows `stats` describe. It is what distinguishes a
    /// column without values from one whose bounds are unknown; without it, null bounds
    /// leave the domain of a column unrestricted.
    pub fn fold<F>(
        &self,
        stats: &StatisticsOfColumns,
        row_count: Option<u64>,
        spatial_stats: Option<&StatisticsOfSpatialColumns>,
        virtual_col_stats: Option<&VirtualColumnStatsOfNames>,
        column_is_default: F,
    ) -> Result<Option<bool>>
    where
        F: Fn(&ColumnId) -> bool,
    {
        let mut input_domains: HashMap<String, Domain> =
            HashMap::with_capacity(self.column_slots.len());
        let mut virtual_column_types = HashMap::new();
        let cast_input_columns = cast_input_columns(&self.expr);
        for slot in &self.column_slots {
            let domain = match &slot.leaf_column_ids {
                None => {
                    // The name may refer to a virtual column (e.g. `v['a']`). Use the
                    // block-local virtual column statistics only when their physical
                    // type is compatible with the expression or can be made compatible
                    // by rewriting a direct Cast/TryCast input.
                    let virtual_stat = if slot.virtual_stats_eligible {
                        virtual_col_stats.and_then(|stats| stats.get(&slot.name))
                    } else {
                        None
                    };
                    if let Some(stat) = virtual_stat {
                        let column_stat = stat.to_column_statistics();
                        let data_type = DataType::from(&stat.data_type);
                        if slot.data_type == data_type {
                            statistics_to_domain(vec![&column_stat], &data_type, row_count)
                        } else if let Some(converted_stat) = cast_virtual_column_statistics(
                            &column_stat,
                            &data_type,
                            &slot.data_type,
                        ) {
                            statistics_to_domain(vec![&converted_stat], &slot.data_type, row_count)
                        } else if cast_input_columns.contains(&slot.name) {
                            let domain =
                                statistics_to_domain(vec![&column_stat], &data_type, row_count);
                            virtual_column_types.insert(slot.name.clone(), data_type);
                            domain
                        } else {
                            Domain::full(&slot.data_type)
                        }
                    } else {
                        Domain::full(&slot.data_type)
                    }
                }
                Some(column_ids) => {
                    let mut column_stats = Vec::with_capacity(column_ids.len());
                    // Statistics made up for a column the block does not store and
                    // whose default is NULL, with their position in `column_stats`.
                    // Blocks that store all their columns never fill it.
                    let mut null_defaults = Vec::new();
                    for column_id in column_ids {
                        if let Some(stat) = stats.get(column_id) {
                            column_stats.push(stat);
                        } else if column_is_default(column_id) {
                            match self.default_stats.get(column_id) {
                                Some(stat) if !(stat.min.is_null() && stat.max.is_null()) => {
                                    column_stats.push(stat);
                                }
                                // With a NULL default every row of the block reads as
                                // NULL: the null count is the row count of the block.
                                // Without a row count the column has no statistics.
                                Some(stat) => {
                                    if let Some(row_count) = row_count {
                                        let mut null_default = stat.clone();
                                        null_default.null_count = row_count;
                                        null_defaults.push((column_stats.len(), null_default));
                                        column_stats.push(stat);
                                    }
                                }
                                None => {}
                            }
                        }
                    }
                    for (position, null_default) in &null_defaults {
                        column_stats[*position] = null_default;
                    }
                    statistics_to_domain(column_stats, &slot.data_type, row_count)
                }
            };
            input_domains.insert(slot.name.clone(), domain);
        }

        for (name, domain) in self.spatial_predicate_domains(spatial_stats) {
            input_domains.insert(name, domain);
        }
        if !self.contains_predicates.is_empty() {
            let contains_domains = self.contains_predicate_domains(&input_domains);
            for (name, domain) in contains_domains {
                input_domains.insert(name, domain);
            }
        }

        // Besides ordinary cast-elimination candidates, a typed virtual column
        // whose physical type differs from its logical type needs the visitor to
        // rewrite its direct Cast/TryCast input before domain folding.
        let needs_rewrite = self.has_rewrite_candidates || !virtual_column_types.is_empty();
        let (expr, input_domains) = if needs_rewrite {
            let mut visitor = RewriteVisitor {
                input_domains,
                virtual_column_types: (!virtual_column_types.is_empty())
                    .then_some(&virtual_column_types),
                func_ctx: &self.func_ctx,
                fn_registry: &BUILTIN_FUNCTIONS,
            };

            let expr = match visit_expr(&self.expr, &mut visitor).unwrap() {
                Some(expr) => Cow::Owned(expr),
                None => Cow::Borrowed(&self.expr),
            };
            (expr, visitor.input_domains)
        } else {
            (Cow::Borrowed(&self.expr), input_domains)
        };

        let (new_expr, _) = ConstantFolder::fold_with_domain(
            expr,
            &input_domains,
            &self.func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        Ok(match new_expr.as_ref() {
            Expr::Constant(Constant {
                scalar: Scalar::Boolean(value),
                ..
            }) => Some(*value),
            _ => None,
        })
    }

    pub fn supported_table_type(data_type: &TableDataType) -> bool {
        let data_type = DataType::from(data_type);
        Self::supported_type(&data_type)
    }

    fn spatial_predicate_domains(
        &self,
        spatial_stats: Option<&StatisticsOfSpatialColumns>,
    ) -> HashMap<String, Domain> {
        let mut domains = HashMap::new();
        let Some(spatial_stats) = spatial_stats else {
            return domains;
        };
        for predicate in &self.predicates {
            let Some(stat) = spatial_stats.get(&predicate.column_id) else {
                continue;
            };
            if !stat.is_valid || stat.srid != predicate.query_srid {
                continue;
            }
            let block_rect = Rect::new(
                Point::new(stat.min_x.into_inner(), stat.min_y.into_inner()),
                Point::new(stat.max_x.into_inner(), stat.max_y.into_inner()),
            );
            let maybe_match = match predicate.op {
                // Block spatial stats only store the union bbox of all geometries in the block.
                // A block bbox extending outside the query rect does not rule out individual
                // geometries being within the query rect, so `within` can only use intersect
                // as a necessary condition at this stage.
                SpatialPredicateOp::Intersects | SpatialPredicateOp::Within => {
                    rects_intersect(&block_rect, &predicate.query_rect)
                }
                SpatialPredicateOp::Contains => rect_contains(&block_rect, &predicate.query_rect),
                SpatialPredicateOp::Distance(distance) => {
                    rects_distance_intersect(&block_rect, &predicate.query_rect, distance)
                }
            };

            if !maybe_match {
                domains.insert(
                    predicate.placeholder.clone(),
                    spatial_false_domain(&predicate.return_type, stat.has_null),
                );
            }
        }
        domains
    }

    fn contains_predicate_domains(
        &self,
        input_domains: &HashMap<String, Domain>,
    ) -> Vec<(String, Domain)> {
        self.contains_predicates
            .iter()
            .map(|pred| {
                let domain = match input_domains.get(&pred.col_name) {
                    Some(col_domain) => pred.eval_domain(col_domain),
                    None => Domain::full(&pred.return_type),
                };
                (pred.placeholder.clone(), domain)
            })
            .collect()
    }
}

/// The domain of a column over `row_count` rows, from the statistics of its
/// leaf columns over those rows.
///
/// A null bound is an unknown bound. A null string max leaves the domain open
/// above; any other null bound leaves the domain unrestricted. The rows are
/// taken as all NULL only when the null count of the column equals a known
/// `row_count`, never from null bounds alone.
pub fn statistics_to_domain(
    mut stats: Vec<&ColumnStatistics>,
    data_type: &DataType,
    row_count: Option<u64>,
) -> Domain {
    if stats.len() != data_type.num_leaf_columns() {
        return Domain::full(data_type);
    }
    match data_type {
        DataType::Nullable(deref!(inner_ty)) => {
            // The statistics of a leaf describe the rows of the column only
            // when the column is that leaf. The leaves of a Tuple do not see
            // the nulls of the tuple itself, and the leaves of an Array or a
            // Map describe elements.
            let row_level = stats.len() == 1
                && !matches!(
                    inner_ty,
                    DataType::Array(_) | DataType::Map(_) | DataType::Tuple(_)
                );
            if row_level && row_count.is_some_and(|row_count| stats[0].is_all_null(row_count)) {
                return Domain::Nullable(NullableDomain {
                    has_null: true,
                    value: None,
                });
            }
            let has_null = !row_level || stats[0].null_count > 0;
            let domain = statistics_to_domain(stats, inner_ty, row_count);
            Domain::Nullable(NullableDomain {
                has_null,
                value: Some(Box::new(domain)),
            })
        }
        DataType::Tuple(inner_tys) => {
            let inner_domains = inner_tys
                .iter()
                .map(|inner_ty| {
                    let n = inner_ty.num_leaf_columns();
                    let stats = stats.drain(..n).collect();
                    statistics_to_domain(stats, inner_ty, row_count)
                })
                .collect::<Vec<_>>();
            Domain::Tuple(inner_domains)
        }
        // The leaves below an Array or a Map describe elements, whose number
        // is unknown.
        DataType::Array(deref!(inner_ty)) => {
            let n = inner_ty.num_leaf_columns();
            let stats = stats.drain(..n).collect();
            let inner_domain = statistics_to_domain(stats, inner_ty, None);
            Domain::Array(Some(Box::new(inner_domain)))
        }
        DataType::Map(deref!(inner_ty)) => {
            let n = inner_ty.num_leaf_columns();
            let stats = stats.drain(..n).collect();
            let inner_domain = statistics_to_domain(stats, inner_ty, None);
            Domain::Map(Some(Box::new(inner_domain)))
        }
        DataType::Vector(_) => Domain::full(data_type),
        _ => {
            let stat = stats[0];
            let min = stat.min();
            let max = stat.max();
            // Only a string domain can leave one side open.
            if !matches!(data_type, DataType::String) && (min.is_null() || max.is_null()) {
                return Domain::full(data_type);
            }

            with_number_mapped_type!(|NUM_TYPE| match data_type {
                DataType::Number(NumberDataType::NUM_TYPE) => {
                    NumberType::<NUM_TYPE>::upcast_domain(SimpleDomain {
                        min: NumberType::<NUM_TYPE>::try_downcast_scalar(&min.as_ref()).unwrap(),
                        max: NumberType::<NUM_TYPE>::try_downcast_scalar(&max.as_ref()).unwrap(),
                    })
                }
                DataType::String => match min {
                    Scalar::String(min) => Domain::String(StringDomain {
                        min: min.clone(),
                        max: max.as_string().cloned(),
                    }),
                    _ => Domain::full(data_type),
                },
                DataType::Timestamp => TimestampType::upcast_domain(SimpleDomain {
                    min: TimestampType::try_downcast_scalar(&min.as_ref()).unwrap(),
                    max: TimestampType::try_downcast_scalar(&max.as_ref()).unwrap(),
                }),
                DataType::TimestampNtz => TimestampNtzType::upcast_domain(SimpleDomain {
                    min: TimestampNtzType::try_downcast_scalar(&min.as_ref()).unwrap(),
                    max: TimestampNtzType::try_downcast_scalar(&max.as_ref()).unwrap(),
                }),
                DataType::Date => DateType::upcast_domain(SimpleDomain {
                    min: DateType::try_downcast_scalar(&min.as_ref()).unwrap(),
                    max: DateType::try_downcast_scalar(&max.as_ref()).unwrap(),
                }),
                DataType::Decimal(size) => {
                    debug_assert_eq!(*size, min.as_decimal().unwrap().size());
                    debug_assert_eq!(*size, max.as_decimal().unwrap().size());

                    let domain = match min.as_decimal().unwrap() {
                        DecimalScalar::Decimal64(_, _) => {
                            let domain = SimpleDomain {
                                min: Decimal64Type::try_downcast_scalar(&min.as_ref()).unwrap(),
                                max: Decimal64Type::try_downcast_scalar(&max.as_ref()).unwrap(),
                            };
                            DecimalDomain::Decimal64(domain, *size)
                        }
                        DecimalScalar::Decimal128(_, _) => {
                            let domain = SimpleDomain {
                                min: Decimal128Type::try_downcast_scalar(&min.as_ref()).unwrap(),
                                max: Decimal128Type::try_downcast_scalar(&max.as_ref()).unwrap(),
                            };
                            DecimalDomain::Decimal128(domain, *size)
                        }
                        DecimalScalar::Decimal256(_, _) => {
                            let domain = SimpleDomain {
                                min: Decimal256Type::try_downcast_scalar(&min.as_ref()).unwrap(),
                                max: Decimal256Type::try_downcast_scalar(&max.as_ref()).unwrap(),
                            };
                            DecimalDomain::Decimal256(domain, *size)
                        }
                    };
                    Domain::Decimal(domain)
                }

                // Unsupported data type
                _ => Domain::full(data_type),
            })
        }
    }
}

impl Index for RangeIndex {
    fn supported_type(data_type: &DataType) -> bool {
        supported_stat_type(data_type)
    }
}

const MAX_RANGE_CONTAINS_ELEMENTS: usize = 4096;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ContainsOverlap {
    None,
    AllTrue,
    Some,
}

#[derive(Clone)]
struct ContainsPredicate {
    col_name: String,
    col_data_type: DataType,
    placeholder: String,
    return_type: DataType,
    values: SortedContainsValues,
}

impl ContainsPredicate {
    fn eval_domain(&self, col_domain: &Domain) -> Domain {
        let (has_null, value_domain) = match col_domain {
            Domain::Nullable(NullableDomain { has_null, value }) => (*has_null, value.as_deref()),
            other => (false, Some(other)),
        };

        let Some(value_domain) = value_domain else {
            // Every row in this block is NULL; since the constant array contains no NULLs,
            // a nullable return is all-NULL and a non-nullable return is all-false.
            return if self.return_type.is_nullable() {
                Domain::Nullable(NullableDomain {
                    has_null: true,
                    value: None,
                })
            } else {
                Domain::Boolean(BooleanDomain {
                    has_false: true,
                    has_true: false,
                })
            };
        };

        let bool_domain = match self.values.check_overlap(value_domain) {
            ContainsOverlap::None => BooleanDomain {
                has_false: true,
                has_true: false,
            },
            ContainsOverlap::AllTrue => BooleanDomain {
                has_false: false,
                has_true: true,
            },
            ContainsOverlap::Some => BooleanDomain {
                has_false: true,
                has_true: true,
            },
        };

        if self.return_type.is_nullable() {
            Domain::Nullable(NullableDomain {
                has_null,
                value: Some(Box::new(Domain::Boolean(bool_domain))),
            })
        } else {
            Domain::Boolean(bool_domain)
        }
    }
}

#[derive(Clone)]
enum SortedContainsValues {
    Empty,
    Int8(Vec<i8>),
    Int16(Vec<i16>),
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    UInt8(Vec<u8>),
    UInt16(Vec<u16>),
    UInt32(Vec<u32>),
    UInt64(Vec<u64>),
    Float32(Vec<OrderedFloat<f32>>),
    Float64(Vec<OrderedFloat<f64>>),
    Decimal64(Vec<i64>),
    Decimal128(Vec<i128>),
    Decimal256(Vec<i256>),
    String(Vec<String>),
    Date(Vec<i32>),
    Timestamp(Vec<i64>),
    TimestampNtz(Vec<i64>),
}

fn check_slice_overlap<T: Ord>(sorted: &[T], min: &T, max: &T) -> ContainsOverlap {
    if min > max || sorted.is_empty() {
        return ContainsOverlap::None;
    }
    let idx = sorted.partition_point(|v| v < min);
    if idx < sorted.len() && &sorted[idx] <= max {
        if min == max && &sorted[idx] == min {
            ContainsOverlap::AllTrue
        } else {
            ContainsOverlap::Some
        }
    } else {
        ContainsOverlap::None
    }
}

fn check_string_overlap(sorted: &[String], min: &str, max: Option<&str>) -> ContainsOverlap {
    if sorted.is_empty() {
        return ContainsOverlap::None;
    }
    let idx = sorted.partition_point(|v| v.as_str() < min);
    if idx >= sorted.len() {
        return ContainsOverlap::None;
    }
    match max {
        None => ContainsOverlap::Some,
        Some(max) => {
            if min > max {
                return ContainsOverlap::None;
            }
            if sorted[idx].as_str() <= max {
                if min == max && sorted[idx].as_str() == min {
                    ContainsOverlap::AllTrue
                } else {
                    ContainsOverlap::Some
                }
            } else {
                ContainsOverlap::None
            }
        }
    }
}

impl SortedContainsValues {
    fn from_column(array_col: &Column, col_inner_ty: &DataType) -> Option<Self> {
        if array_col.len() > MAX_RANGE_CONTAINS_ELEMENTS {
            return None;
        }
        let unwrapped = match array_col {
            Column::Nullable(nullable) => {
                if nullable.validity().null_count() > 0 {
                    return None;
                }
                nullable.column()
            }
            other => other,
        };
        let decoded = match unwrapped {
            Column::Encoded(enc) => Some(enc.decode()),
            _ => None,
        };
        let col = decoded.as_ref().unwrap_or(unwrapped);

        if col.len() == 0 {
            return Some(Self::Empty);
        }

        fn sort_dedup<T: Ord>(mut v: Vec<T>) -> Vec<T> {
            v.sort_unstable();
            v.dedup();
            v
        }

        match (col, col_inner_ty) {
            (Column::Number(NumberColumn::Int8(b)), DataType::Number(NumberDataType::Int8)) => {
                Some(Self::Int8(sort_dedup(b.to_vec())))
            }
            (Column::Number(NumberColumn::Int16(b)), DataType::Number(NumberDataType::Int16)) => {
                Some(Self::Int16(sort_dedup(b.to_vec())))
            }
            (Column::Number(NumberColumn::Int32(b)), DataType::Number(NumberDataType::Int32)) => {
                Some(Self::Int32(sort_dedup(b.to_vec())))
            }
            (Column::Number(NumberColumn::Int64(b)), DataType::Number(NumberDataType::Int64)) => {
                Some(Self::Int64(sort_dedup(b.to_vec())))
            }
            (Column::Number(NumberColumn::UInt8(b)), DataType::Number(NumberDataType::UInt8)) => {
                Some(Self::UInt8(sort_dedup(b.to_vec())))
            }
            (Column::Number(NumberColumn::UInt16(b)), DataType::Number(NumberDataType::UInt16)) => {
                Some(Self::UInt16(sort_dedup(b.to_vec())))
            }
            (Column::Number(NumberColumn::UInt32(b)), DataType::Number(NumberDataType::UInt32)) => {
                Some(Self::UInt32(sort_dedup(b.to_vec())))
            }
            (Column::Number(NumberColumn::UInt64(b)), DataType::Number(NumberDataType::UInt64)) => {
                Some(Self::UInt64(sort_dedup(b.to_vec())))
            }
            (
                Column::Number(NumberColumn::Float32(b)),
                DataType::Number(NumberDataType::Float32),
            ) => {
                if b.iter().any(|v| v.is_nan() || v.0 == 0.0) {
                    return None;
                }
                Some(Self::Float32(sort_dedup(b.to_vec())))
            }
            (
                Column::Number(NumberColumn::Float64(b)),
                DataType::Number(NumberDataType::Float64),
            ) => {
                if b.iter().any(|v| v.is_nan() || v.0 == 0.0) {
                    return None;
                }
                Some(Self::Float64(sort_dedup(b.to_vec())))
            }
            (Column::Decimal(DecimalColumn::Decimal64(b, s1)), DataType::Decimal(s2))
                if s1 == s2 =>
            {
                Some(Self::Decimal64(sort_dedup(b.to_vec())))
            }
            (Column::Decimal(DecimalColumn::Decimal128(b, s1)), DataType::Decimal(s2))
                if s1 == s2 =>
            {
                Some(Self::Decimal128(sort_dedup(b.to_vec())))
            }
            (Column::Decimal(DecimalColumn::Decimal256(b, s1)), DataType::Decimal(s2))
                if s1 == s2 =>
            {
                Some(Self::Decimal256(sort_dedup(b.to_vec())))
            }
            (Column::String(s), DataType::String) => Some(Self::String(sort_dedup(
                s.iter().map(ToOwned::to_owned).collect(),
            ))),
            (Column::Date(b), DataType::Date) => Some(Self::Date(sort_dedup(b.to_vec()))),
            (Column::Timestamp(b), DataType::Timestamp) => {
                Some(Self::Timestamp(sort_dedup(b.to_vec())))
            }
            (Column::TimestampNtz(b), DataType::TimestampNtz) => {
                Some(Self::TimestampNtz(sort_dedup(b.to_vec())))
            }
            _ => None,
        }
    }

    fn check_overlap(&self, domain: &Domain) -> ContainsOverlap {
        match (self, domain) {
            (Self::Empty, _) => ContainsOverlap::None,
            (Self::Int8(vals), Domain::Number(NumberDomain::Int8(d))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::Int16(vals), Domain::Number(NumberDomain::Int16(d))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::Int32(vals), Domain::Number(NumberDomain::Int32(d))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::Int64(vals), Domain::Number(NumberDomain::Int64(d))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::UInt8(vals), Domain::Number(NumberDomain::UInt8(d))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::UInt16(vals), Domain::Number(NumberDomain::UInt16(d))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::UInt32(vals), Domain::Number(NumberDomain::UInt32(d))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::UInt64(vals), Domain::Number(NumberDomain::UInt64(d))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::Float32(vals), Domain::Number(NumberDomain::Float32(d))) => {
                if d.min.is_nan() || d.max.is_nan() {
                    ContainsOverlap::Some
                } else {
                    check_slice_overlap(vals, &d.min, &d.max)
                }
            }
            (Self::Float64(vals), Domain::Number(NumberDomain::Float64(d))) => {
                if d.min.is_nan() || d.max.is_nan() {
                    ContainsOverlap::Some
                } else {
                    check_slice_overlap(vals, &d.min, &d.max)
                }
            }
            (Self::Decimal64(vals), Domain::Decimal(DecimalDomain::Decimal64(d, _))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::Decimal128(vals), Domain::Decimal(DecimalDomain::Decimal128(d, _))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::Decimal256(vals), Domain::Decimal(DecimalDomain::Decimal256(d, _))) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::String(vals), Domain::String(d)) => {
                check_string_overlap(vals, &d.min, d.max.as_deref())
            }
            (Self::Date(vals), Domain::Date(d)) => check_slice_overlap(vals, &d.min, &d.max),
            (Self::Timestamp(vals), Domain::Timestamp(d)) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            (Self::TimestampNtz(vals), Domain::TimestampNtz(d)) => {
                check_slice_overlap(vals, &d.min, &d.max)
            }
            _ => ContainsOverlap::Some,
        }
    }
}

struct ContainsPredicateVisitor<'a> {
    schema: &'a TableSchemaRef,
    used_names: HashSet<String>,
    next_placeholder: usize,
    predicates: Vec<ContainsPredicate>,
}

impl<'a> ContainsPredicateVisitor<'a> {
    fn next_placeholder_name(&mut self) -> String {
        loop {
            let candidate = format!("__range_contains_{}", self.next_placeholder);
            self.next_placeholder += 1;
            if !self.schema.has_field(&candidate) && !self.used_names.contains(&candidate) {
                self.used_names.insert(candidate.clone());
                return candidate;
            }
        }
    }
}

impl ExprVisitor<String> for ContainsPredicateVisitor<'_> {
    fn enter_function_call(
        &mut self,
        call: &FunctionCall<String>,
    ) -> std::result::Result<Option<Expr<String>>, !> {
        if call.id.name() == "contains"
            && let [
                Expr::Constant(Constant {
                    scalar: Scalar::Array(array_col),
                    data_type: array_ty,
                    ..
                }),
                Expr::ColumnRef(ColumnRef {
                    id: col_name,
                    data_type: col_ty,
                    ..
                }),
            ] = call.args.as_slice()
            && let DataType::Array(elem_ty) = array_ty.remove_nullable()
            && elem_ty.remove_nullable() == col_ty.remove_nullable()
            && let Some(values) =
                SortedContainsValues::from_column(array_col, &col_ty.remove_nullable())
        {
            let placeholder = self.next_placeholder_name();
            self.predicates.push(ContainsPredicate {
                col_name: col_name.clone(),
                col_data_type: col_ty.clone(),
                placeholder: placeholder.clone(),
                return_type: call.return_type.clone(),
                values,
            });
            return Ok(Some(Expr::ColumnRef(ColumnRef {
                span: call.span,
                id: placeholder.clone(),
                data_type: call.return_type.clone(),
                display_name: placeholder,
            })));
        }
        Self::visit_function_call(call, self)
    }
}

fn collect_contains_predicates(
    schema: &TableSchemaRef,
    expr: Expr<String>,
) -> (Expr<String>, Vec<ContainsPredicate>) {
    let used_names = expr.column_refs().into_keys().collect();
    let mut visitor = ContainsPredicateVisitor {
        schema,
        used_names,
        next_placeholder: 0,
        predicates: Vec::new(),
    };
    let new_expr = match visit_expr(&expr, &mut visitor).unwrap() {
        Some(rewritten) => rewritten,
        None => expr,
    };
    (new_expr, visitor.predicates)
}
