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
use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use smallvec::SmallVec;

use crate::AutoCastRules;
use crate::ColumnIndex;
use crate::DynamicCastRule;
use crate::Expr;
use crate::Function;
use crate::FunctionCall;
use crate::FunctionFactory;
use crate::FunctionID;
use crate::FunctionRegistry;
use crate::Scalar;
use crate::cast_scalar;
use crate::type_check::ArgCast;
use crate::type_check::CheckedSignature;
use crate::type_check::cast_args;
use crate::type_check::no_matching_overload;
use crate::type_check::try_check_function;
use crate::types::DataType;

type Overload = (FunctionID, Arc<Function>);
type Candidates<'a> = SmallVec<[Cow<'a, Overload>; 1]>;

/// A borrowed view of a registered family, shared by named and cached calls.
pub struct FunctionFamily<'a> {
    registry: &'a FunctionRegistry,
    name: &'a str,
    builtins: &'a [Overload],
    factories: Option<(&'a str, &'a [(FunctionFactory, usize)])>,
    auto_cast: AutoCastRules<'a>,
    dynamic_cast: &'a [DynamicCastRule],
    preserve_column: bool,
}

pub struct ResolvedFunction {
    pub id: FunctionID,
    pub function: Arc<Function>,
    pub signature: CheckedSignature,
}

impl FunctionRegistry {
    /// For competing binary overloads, prefer not casting the sole column-dependent
    /// operand. This is a property of the family, not of an individual overload.
    pub fn register_preserve_column(&mut self, name: &str) {
        self.preserve_column.insert(name.to_owned());
    }

    pub fn family<'a>(&'a self, mut name: &'a str) -> FunctionFamily<'a> {
        while let Some(original) = self.aliases.get(name) {
            name = original;
        }
        let key = name.to_lowercase();
        let builtins = self.funcs.get(&key).map_or(&[][..], Vec::as_slice);
        let factories = self.factories.get_key_value(&key);
        FunctionFamily {
            registry: self,
            name,
            builtins,
            factories: factories.map(|(key, entries)| (key.as_str(), entries.as_slice())),
            auto_cast: self.get_auto_cast_rules(name),
            dynamic_cast: self.get_dynamic_cast_rules(name),
            preserve_column: self.preserve_column.contains(name),
        }
    }
}

impl<'a> FunctionFamily<'a> {
    pub fn name(&self) -> &'a str {
        self.name
    }

    fn builtins(&self, arity: usize) -> impl Iterator<Item = &'a Overload> {
        self.builtins
            .iter()
            .filter(move |(_, f)| f.signature.args_type.len() == arity)
    }

    /// For registries validated by `check_ambiguity`, an exact concrete builtin
    /// cannot be shadowed by an earlier concrete builtin. A factory or generic
    /// overload can shadow it, so stop at the first of either kind.
    pub fn exact_builtin<'t>(
        &self,
        types: impl ExactSizeIterator<Item = &'t DataType> + Clone,
    ) -> Option<&'a Overload> {
        let first_factory = self
            .factories
            .and_then(|(_, fs)| fs.first())
            .map_or(usize::MAX, |(_, id)| *id);
        for candidate in self.builtins(types.len()) {
            let (id, function) = candidate;
            let expected = &function.signature.args_type;
            if id.id() >= first_factory || expected.iter().any(DataType::has_generic) {
                break;
            }
            if types.clone().eq(expected) {
                return Some(candidate);
            }
        }
        None
    }

    pub fn candidates<'t>(
        &self,
        params: &[Scalar],
        types: impl ExactSizeIterator<Item = &'t DataType>,
    ) -> Candidates<'a> {
        let mut candidates: Candidates = self.builtins(types.len()).map(Cow::Borrowed).collect();
        if let Some((name, factories)) = self.factories {
            let types = types.cloned().collect::<Vec<_>>();
            let builtins = candidates.len();
            candidates.extend(factories.iter().filter_map(|(factory, id)| {
                FunctionRegistry::create_by_factory(factory, name, *id, params, &types)
                    .map(Cow::Owned)
            }));
            // Each list is already in registration order. Only mixed families need sorting.
            if builtins != 0 && candidates.len() != builtins {
                candidates.sort_unstable_by_key(|c| c.0.id());
            }
        }
        candidates
    }

    /// Resolve by types alone, in registration order. This is also the rule
    /// for all-column calls, including those of the exceptional families.
    pub fn resolve<'t>(
        &self,
        span: Span,
        params: &[Scalar],
        types: impl ExactSizeIterator<Item = &'t DataType> + Clone,
    ) -> Result<ResolvedFunction> {
        self.resolve_among(span, params, types, None)
    }

    pub fn check<I: ColumnIndex>(
        &self,
        span: Span,
        params: &[Scalar],
        args: Vec<Expr<I>>,
    ) -> Result<Expr<I>> {
        let preserve = if self.preserve_column {
            column_to_preserve(&args)
        } else {
            None
        };
        let resolved =
            self.resolve_among(span, params, args.iter().map(Expr::data_type), preserve)?;
        Ok(FunctionCall {
            span,
            id: Box::new(resolved.id),
            function: resolved.function,
            generics: resolved.signature.generics,
            args: cast_args(args, resolved.signature.arg_casts).collect(),
            return_type: resolved.signature.return_type,
        }
        .into())
    }

    fn resolve_among<'t>(
        &self,
        span: Span,
        params: &[Scalar],
        types: impl ExactSizeIterator<Item = &'t DataType> + Clone,
        preserve: Option<usize>,
    ) -> Result<ResolvedFunction> {
        let candidates = self.candidates(params, types.clone());
        if candidates.is_empty() && !self.registry.contains(self.name) {
            return Err(ErrorCode::UnknownFunction(format!(
                "function `{}` does not exist",
                self.name
            ))
            .set_span(span));
        }
        let mut matches = candidates
            .iter()
            .map(|c| c.as_ref())
            .filter_map(|(id, function)| {
                // Grouping is a placeholder until the aggregate rewrite.
                let signature = if self.name == "grouping" {
                    CheckedSignature {
                        arg_casts: types
                            .clone()
                            .map(|_| ArgCast {
                                is_try: false,
                                dest_type: None,
                            })
                            .collect(),
                        generics: vec![],
                        return_type: function.signature.return_type.clone(),
                    }
                } else {
                    try_check_function(
                        types.clone(),
                        &function.signature,
                        self.auto_cast,
                        self.dynamic_cast,
                        self.registry,
                    )?
                };
                Some((id, function, signature))
            });
        let Some(first) = matches.next() else {
            return Err(no_matching_overload(
                span,
                self.name,
                params,
                types,
                &candidates,
            ));
        };
        let (id, function, signature) = match preserve {
            Some(i) if first.2.arg_casts[i].dest_type.is_some() => matches
                .find(|(_, _, sig)| sig.arg_casts[i].dest_type.is_none())
                .unwrap_or(first),
            _ => first,
        };
        Ok(ResolvedFunction {
            id: id.clone(),
            function: function.clone(),
            signature,
        })
    }
}

fn column_to_preserve<I: ColumnIndex>(args: &[Expr<I>]) -> Option<usize> {
    let [left, right] = args else { return None };
    // An existing top-level cast costs the same for every overload, but
    // does not make the operand column-free.
    match (left.contains_column_ref(), right.contains_column_ref()) {
        (true, false) if !left.is_cast() => Some(0),
        (false, true) if !right.is_cast() => Some(1),
        _ => None,
    }
}

/// Only raw calls normalize literals. Do not repeat this when checking an
/// already typed call whose operands may have been folded.
pub(crate) fn normalize_literals<I: ColumnIndex>(
    name: &str,
    args: &mut [Expr<I>],
    registry: &FunctionRegistry,
) {
    if name != "eq" {
        return;
    }
    // Keep e.g. Int16 c = 12456 usable by the bloom filter on c (#11541).
    let (operand, literal) = match args {
        [operand, Expr::Constant(literal)] | [Expr::Constant(literal), operand] => {
            (operand, literal)
        }
        _ => return,
    };
    let operand_type = operand.data_type().remove_nullable();
    if !operand_type.is_integer() || !literal.data_type.remove_nullable().is_integer() {
        return;
    }
    if let Ok(scalar) = cast_scalar(
        literal.span,
        literal.scalar.clone(),
        &operand_type,
        registry,
    ) {
        let data_type = scalar.as_ref().infer_data_type();
        literal.data_type = if literal.data_type.is_nullable() {
            data_type.wrap_nullable()
        } else {
            data_type
        };
        literal.scalar = scalar;
    }
}
