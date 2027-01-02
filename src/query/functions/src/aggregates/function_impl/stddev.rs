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

use std::alloc::Layout;

use borsh::BorshDeserialize;
use borsh::BorshSerialize;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrStateType;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::DecimalF64View;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::compute_view::NumberConvertView;
use databend_common_expression::types::i256;
use databend_common_expression::types::number::F64;
use databend_common_expression::with_decimal_mapped_type;
use databend_common_expression::with_number_mapped_type;

use super::AggregateRegistration;
use super::adaptors::*;

pub const STD_POP: u8 = 0;
pub const STD_SAMP: u8 = 1;
pub const VAR_POP: u8 = 2;
pub const VAR_SAMP: u8 = 3;

struct StddevBuilder;

impl StddevBuilder {
    fn register(registry: &mut AggregateRegistry) {
        Self::route::<STD_POP>().register(registry);
        Self::route::<STD_SAMP>().register(registry);
        Self::route::<VAR_POP>().register(registry);
        Self::route::<VAR_SAMP>().register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: StddevBuilder::register,
    }
}

impl StddevBuilder {
    fn route<const TYPE: u8>() -> NameRoute {
        let (names, metadata) = match TYPE {
            STD_POP => (&["stddev_pop", "std"][..], Self::STDDEV_POP_METADATA),
            STD_SAMP => (&["stddev_samp", "stddev"][..], Self::STDDEV_SAMP_METADATA),
            VAR_POP => (&["var_pop", "variance_pop"][..], Self::VAR_POP_METADATA),
            VAR_SAMP => (
                &["var_samp", "variance_samp", "variance"][..],
                Self::VAR_SAMP_METADATA,
            ),
            _ => unreachable!(),
        };
        NameRoute::new(names, Self::stddev_arguments(), metadata, NullInput::Filter)
            .then(MergeRoute::unary(false, Self::create_for_type::<TYPE>))
            .then(MergeRoute::unary(true, Self::create_for_type::<TYPE>))
            .then(PlainRoute::unary(Self::create_for_type::<TYPE>))
            .then(IfRoute::unary(Self::create_for_type::<TYPE>))
            .then(StateRoute::unary(Self::create_for_type::<TYPE>))
            .then(DistinctRoute::<true>::unary(Self::create_for_type::<TYPE>))
    }

    fn stddev_arguments() -> ArgumentsPattern {
        ArgumentsPattern::fixed(vec![ArgumentPattern::any_numeric()])
    }

    const STDDEV_POP_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates population standard deviation",
            definition: "stddev_pop(expr)",
            example: "select stddev_pop(number) from numbers(10)",
        },
    };

    const STDDEV_SAMP_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates sample standard deviation",
            definition: "stddev_samp(expr)",
            example: "select stddev_samp(number) from numbers(10)",
        },
    };

    const VAR_POP_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates population variance",
            definition: "var_pop(expr)",
            example: "select var_pop(number) from numbers(10)",
        },
    };

    const VAR_SAMP_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates sample variance",
            definition: "var_samp(expr)",
            example: "select var_samp(number) from numbers(10)",
        },
    };
}

#[derive(BorshSerialize, BorshDeserialize, Default)]
pub struct AggregateStddevState<const TYPE: u8> {
    count: u64,
    mean: f64,
    dsquared: f64,
}

impl<const TYPE: u8> AggregateStddevState<TYPE> {
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::Binary(Some(24)),
        ])
    }

    fn add_value(&mut self, value: f64) {
        let prev_count = self.count;
        self.count += 1;
        let total = self.count as f64;
        let delta = value - self.mean;
        if delta.is_finite() || prev_count == 0 || !value.is_finite() || !self.mean.is_finite() {
            let new_mean = self.mean + delta / total;
            let dsquared_increment = (value - new_mean) * delta;
            self.mean = new_mean;
            self.dsquared += dsquared_increment;
        } else {
            let prev_f = prev_count as f64;
            let half_delta = 0.5 * value - 0.5 * self.mean;
            let factor = prev_f / total;
            self.mean = factor * self.mean + (1.0 / total) * value;
            self.dsquared += ((half_delta * (2.0 * factor)) * half_delta) * 2.0;
        }
    }

    fn merge_state(&mut self, rhs: &Self) {
        if rhs.count == 0 {
            return;
        }
        if self.count == 0 {
            self.count = rhs.count;
            self.mean = rhs.mean;
            self.dsquared = rhs.dsquared;
            return;
        }

        let count = self.count + rhs.count;
        let total = count as f64;
        let delta = rhs.mean - self.mean;
        // Scale `delta` by `factor` before squaring so `delta * delta` cannot
        // prematurely overflow when `delta^2 * factor` is finite (e.g. `[-7e153, 7e153]`).
        let factor = (self.count as f64 / total) * rhs.count as f64;
        self.dsquared += rhs.dsquared + (delta * factor) * delta;

        self.mean = if delta.is_finite() {
            if self.count >= rhs.count {
                self.mean + delta * (rhs.count as f64 / total)
            } else {
                rhs.mean - delta * (self.count as f64 / total)
            }
        } else {
            (self.count as f64 / total) * self.mean + (rhs.count as f64 / total) * rhs.mean
        };
        self.count = count;
    }

    fn merge_result_state(
        &mut self,
        mut builder: <NullableType<Float64Type> as ValueType>::ColumnBuilderMut<'_>,
    ) -> Result<()> {
        match self.result() {
            Some(value) => builder.push_item(Some(F64::from(value))),
            None => builder.push_item(None),
        }
        Ok(())
    }

    fn serialize_state(&self, builder: &mut ColumnBuilder) -> Result<()> {
        let binary_builder = builder.as_binary_mut().unwrap();
        BorshSerialize::serialize(self, &mut binary_builder.data)?;
        binary_builder.commit_row();
        Ok(())
    }

    fn merge_serialized_state(&mut self, value: ScalarRef<'_>) -> Result<()> {
        let ScalarRef::Binary(mut data) = value else {
            unreachable!()
        };
        let rhs = Self::deserialize_reader(&mut data)?;
        self.merge_state(&rhs);
        Ok(())
    }

    fn result(&self) -> Option<f64> {
        // No effective samples has the same result whether NULLs were filtered
        // by the unary evaluator or by DISTINCT before replay.
        if self.count == 0 || (self.count == 1 && (TYPE == VAR_SAMP || TYPE == STD_SAMP)) {
            return None;
        }

        Some(match TYPE {
            STD_POP => (self.dsquared / self.count as f64).sqrt(),
            STD_SAMP => (self.dsquared / (self.count - 1) as f64).sqrt(),
            VAR_POP => self.dsquared / self.count as f64,
            VAR_SAMP => self.dsquared / (self.count - 1) as f64,
            _ => unreachable!(),
        })
    }
}

impl<T, const TYPE: u8> UnaryState<T, NullableType<Float64Type>> for AggregateStddevState<TYPE>
where
    T: AccessType,
    T::Scalar: Into<f64>,
{
    type FunctionInfo = ();

    fn init(_function_info: &Self::FunctionInfo) -> Self {
        Self::default()
    }

    fn add(&mut self, value: T::ScalarRef<'_>, _function_info: &Self::FunctionInfo) -> Result<()> {
        self.add_value(T::to_owned_scalar(value).into());
        Ok(())
    }

    fn merge(&mut self, rhs: &Self) -> Result<()> {
        self.merge_state(rhs);
        Ok(())
    }

    fn merge_result(
        &mut self,
        builder: <NullableType<Float64Type> as ValueType>::ColumnBuilderMut<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        self.merge_result_state(builder)
    }

    fn serialize(
        &self,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        self.serialize_state(builder)
    }

    fn merge_serialized(
        &mut self,
        value: ScalarRef<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        self.merge_serialized_state(value)
    }
}

impl StddevBuilder {
    fn create_for_type<const TYPE: u8>(
        build: UnaryBuildContext<'_, impl Combinator>,
    ) -> Result<AggregateCallRef> {
        let display_name = build.name();
        let data_type = build.arg_type().clone();

        with_number_mapped_type!(|NUM| match &data_type {
            DataType::Number(NumberDataType::NUM) => {
                type Input = NumberConvertView<NUM, F64>;
                Self::create::<TYPE, Input>(build)
            }
            DataType::Decimal(size) => {
                with_decimal_mapped_type!(|DECIMAL| match size.data_kind() {
                    DecimalDataKind::DECIMAL => {
                        type Input = DecimalF64View<DECIMAL>;
                        Self::create::<TYPE, Input>(build)
                    }
                })
            }
            _ => Err(ErrorCode::BadDataValueType(format!(
                "{} does not support type '{:?}'",
                display_name, data_type
            ))),
        })
    }

    fn create<const TYPE: u8, I>(
        build: UnaryBuildContext<'_, impl Combinator>,
    ) -> Result<AggregateCallRef>
    where
        AggregateStddevState<TYPE>: UnaryState<I, NullableType<Float64Type>, FunctionInfo = ()>,
        I: AccessType,
    {
        build.create_unary::<AggregateStddevState<TYPE>, I, NullableType<Float64Type>>(
            Float64Type::data_type().wrap_nullable(),
            AggregateStddevState::<TYPE>::state_description(),
            (),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_state_avoids_premature_delta_square_overflow() {
        let mut lhs = AggregateStddevState::<VAR_POP>::default();
        lhs.add_value(-7e153);
        let mut rhs = AggregateStddevState::<VAR_POP>::default();
        rhs.add_value(7e153);

        lhs.merge_state(&rhs);
        assert_eq!(lhs.count, 2);
        assert_eq!(lhs.mean, 0.0);
        let var = lhs.result().unwrap();
        assert!(var.is_finite());
        assert!((var - 4.9e307).abs() / 4.9e307 < 1e-12);

        let mut std_lhs = AggregateStddevState::<STD_POP>::default();
        std_lhs.add_value(-7e153);
        let mut std_rhs = AggregateStddevState::<STD_POP>::default();
        std_rhs.add_value(7e153);
        std_lhs.merge_state(&std_rhs);
        let std = std_lhs.result().unwrap();
        assert!(std.is_finite());
        assert!((std - 7e153).abs() / 7e153 < 1e-12);
    }

    #[test]
    fn add_value_finite_delta_overflow_keeps_positive_infinity_not_nan() {
        let mut std_pop = AggregateStddevState::<STD_POP>::default();
        std_pop.add_value(-1e308);
        std_pop.add_value(1e308);
        assert_eq!(std_pop.mean, 0.0);
        assert_eq!(std_pop.result(), Some(f64::INFINITY));

        let mut with_inf = AggregateStddevState::<STD_POP>::default();
        with_inf.add_value(0.0);
        with_inf.add_value(f64::INFINITY);
        assert!(with_inf.result().unwrap().is_nan());
    }
}
