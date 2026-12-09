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
use std::fmt::Display;
use std::fmt::Write;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrStateType;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::display::scalar_ref_to_string;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::BuilderMut;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Number;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::ValueType;
use databend_common_expression::with_number_mapped_type;

use super::AggregateRegistration;
use super::adaptors::*;

struct StringAggBuilder;

impl StringAggBuilder {
    fn register(registry: &mut AggregateRegistry) {
        Self::route().register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: StringAggBuilder::register,
    }
}

impl StringAggBuilder {
    fn string_agg_arguments() -> ArgumentsPattern {
        ArgumentsPattern::fixed(vec![ArgumentPattern::any()])
    }

    const STRING_AGG_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Optional,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "concatenates input values into a string",
            definition: "string_agg(expr[, delimiter])",
            example: "select string_agg(name) from t",
        },
    };
}

#[derive(Default)]
pub struct AggregateStringAggState {
    values: String,
}

impl AggregateStringAggState {
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::DataType(StringType::data_type()),
        ])
        .with_manual_drop(true)
    }
}

impl<T> UnaryState<T, StringType> for AggregateStringAggState
where T: ToStringType
{
    type FunctionInfo = String;

    fn init(_function_info: &Self::FunctionInfo) -> Self {
        Self::default()
    }

    fn add(&mut self, value: T::ScalarRef<'_>, delimiter: &String) -> Result<()> {
        write!(self.values, "{}{delimiter}", T::format(&value)).unwrap();
        Ok(())
    }

    fn merge(&mut self, rhs: &Self) -> Result<()> {
        self.values.push_str(&rhs.values);
        Ok(())
    }

    fn merge_owned(&mut self, rhs: &mut Self) -> Result<()> {
        self.values.push_str(&rhs.values);
        rhs.values.clear();
        Ok(())
    }

    fn merge_result(
        &mut self,
        mut builder: BuilderMut<'_, StringType>,
        delimiter: &String,
    ) -> Result<()> {
        if self.values.is_empty() {
            builder.put_and_commit("");
        } else {
            let len = self.values.len() - delimiter.len();
            builder.put_and_commit(&self.values[..len]);
        }
        Ok(())
    }

    fn serialize(
        &self,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let mut builder = StringType::downcast_builder(builder);
        builder.put_and_commit(&self.values);
        Ok(())
    }

    fn serialize_batch(
        states: AggregateStateSet<'_>,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let mut builder = StringType::downcast_builder(builder);
        states.for_each_state::<Self>(None, |state| {
            builder.put_and_commit(&state.values);
        })
    }

    fn merge_serialized(
        &mut self,
        value: ScalarRef<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let ScalarRef::String(value) = value else {
            unreachable!()
        };
        self.values.push_str(value);
        Ok(())
    }

    fn merge_serialized_batch(
        input: MergeSerializedInput<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        merge_serialized_field::<Self, StringType>(input, |state, value| {
            state.values.push_str(value);
        })
    }
}

trait ToStringType: AccessType {
    fn format(v: &Self::ScalarRef<'_>) -> impl Display;
}

impl ToStringType for BooleanType {
    fn format(v: &Self::ScalarRef<'_>) -> impl Display {
        v
    }
}

impl ToStringType for StringType {
    fn format(v: &Self::ScalarRef<'_>) -> impl Display {
        v
    }
}

impl<T: Number + Display> ToStringType for NumberType<T> {
    fn format(v: &Self::ScalarRef<'_>) -> impl Display {
        v
    }
}

impl ToStringType for AnyType {
    fn format(v: &Self::ScalarRef<'_>) -> impl Display {
        scalar_ref_to_string(v)
    }
}

impl StringAggBuilder {
    fn route() -> NameRoute {
        let arguments = Self::string_agg_arguments();
        let metadata = Self::STRING_AGG_METADATA;
        NameRoute::new(
            &["string_agg", "listagg", "group_concat"],
            arguments,
            metadata,
            NullInput::Filter,
        )
        .then(MergeRoute::new(false, StringAggBuilder::create))
        .then(MergeRoute::new(true, StringAggBuilder::create))
        .then(PlainRoute::new(StringAggBuilder::create))
        .then(IfRoute::direct(StringAggBuilder::create))
        .then(StateRoute::direct(StringAggBuilder::create))
        .then(DistinctRoute::<true>::direct(StringAggBuilder::create))
    }

    fn create(build: DirectBuildContext<'_, impl Combinator>) -> Result<AggregateCallRef> {
        let value_type = build.args_type()[0].remove_nullable();
        let delimiter = if build.params().len() == 1 {
            build.params()[0].as_string().unwrap().clone()
        } else {
            String::new()
        };

        match_template::match_template! {
            T = [
                Boolean => BooleanType,
                String => StringType,
            ],
            match value_type {
                DataType::T => Self::create_instance::<T>(build, delimiter),
                DataType::Number(num_type) => {
                    with_number_mapped_type!(|NUM| match num_type {
                        NumberDataType::NUM => Self::create_instance::<NumberType<NUM>>(
                            build,
                            delimiter,
                        )
                    })
                }
                DataType::Decimal(_)
                | DataType::Timestamp
                | DataType::Date
                | DataType::Variant
                | DataType::Interval => Self::create_instance::<AnyType>(
                    build,
                    delimiter,
                ),
                _ => Err(ErrorCode::BadDataValueType(format!(
                    "{} does not support type '{:?}'",
                    build.name(), value_type
                ))),
            }
        }
    }

    fn create_instance<T>(
        build: DirectBuildContext<'_, impl Combinator>,
        delimiter: String,
    ) -> Result<AggregateCallRef>
    where
        T: ToStringType + ValueType,
    {
        let state = AggregateStringAggState::state_description();
        let return_type = StringType::data_type();

        let nested =
            UnaryStateEval::<AggregateStringAggState, T, StringType, false>::new(delimiter.into());
        let eval = UnaryEvalAdapter::new(UnaryOrNull::new(nested));
        build.create_ordered(return_type.wrap_nullable(), state.with_null_flag(), eval)
    }
}
