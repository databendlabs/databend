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
use crate::type_check::ArgCast;
use crate::type_check::CheckedSignature;
use crate::type_check::MAX_LISTED_CANDIDATES;
use crate::type_check::cast_args;
use crate::type_check::no_matching_overload;
use crate::type_check::try_check_function;
use crate::types::DataType;

type Overload = (FunctionID, Arc<Function>);

/// A borrowed view of a registered family, shared by named and cached calls.
pub struct FunctionFamily<'a> {
    pub(crate) registry: &'a FunctionRegistry,
    name: &'a str,
    builtins: &'a [Overload],
    factories: &'a [(FunctionFactory, usize)],
    auto_cast: AutoCastRules<'a>,
    dynamic_cast: &'a [DynamicCastRule],
    preserve_column: bool,
}

/// Shape after lowering, including dummy columns and excluding identity casts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArgumentShape {
    ColumnFree,
    ColumnDependent,
    CastOfColumn,
}

impl ArgumentShape {
    pub fn of<I: ColumnIndex>(arg: &Expr<I>) -> Self {
        if !arg.contains_column_ref() {
            Self::ColumnFree
        } else if arg.is_cast() {
            Self::CastOfColumn
        } else {
            Self::ColumnDependent
        }
    }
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
        assert!(
            (self.funcs.contains_key(name) || self.factories.contains_key(name))
                && !self.aliases.contains_key(name),
            "`{name}` is not a canonical function name"
        );
        self.preserve_column.insert(name.to_owned());
    }

    /// The spelling used in the plan, preserving aliases such as `substr`.
    pub fn registered_name(&self, name: &str) -> Option<&str> {
        let key = normalized_name(name);
        let key = key.as_ref();
        self.funcs
            .get_key_value(key)
            .map(|(name, _)| name.as_str())
            .or_else(|| {
                self.factories
                    .get_key_value(key)
                    .map(|(name, _)| name.as_str())
            })
            .or_else(|| {
                self.aliases
                    .get_key_value(key)
                    .map(|(name, _)| name.as_str())
            })
    }

    pub fn family<'a>(&'a self, name: &'a str) -> FunctionFamily<'a> {
        let normalized = normalized_name(name);
        let mut key = normalized.as_ref();
        while let Some(original) = self.aliases.get(key) {
            key = original;
        }
        let builtins = self.funcs.get_key_value(key);
        let factories = self.factories.get_key_value(key);
        // Borrow the canonical name from the registry, retaining the caller's
        // spelling only for unknown-function diagnostics.
        let name = builtins
            .map(|(k, _)| k.as_str())
            .or_else(|| factories.map(|(k, _)| k.as_str()))
            .unwrap_or(name);
        FunctionFamily {
            registry: self,
            name,
            builtins: builtins.map_or(&[], |(_, entries)| entries.as_slice()),
            factories: factories.map_or(&[], |(_, entries)| entries.as_slice()),
            auto_cast: self.get_auto_cast_rules(name),
            dynamic_cast: self.get_dynamic_cast_rules(name),
            preserve_column: self.preserve_column.contains(name),
        }
    }
}

fn normalized_name(name: &str) -> Cow<'_, str> {
    if name.is_ascii() && !name.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Borrowed(name)
    } else {
        Cow::Owned(name.to_lowercase())
    }
}

impl<'a> FunctionFamily<'a> {
    pub fn name(&self) -> &'a str {
        self.name
    }

    pub fn is_empty(&self) -> bool {
        self.builtins.is_empty() && self.factories.is_empty()
    }

    /// Merge registrations before invoking factories. Peeking at a later
    /// factory must not instantiate it or even materialize its argument types.
    fn iter_candidates<'t>(
        &self,
        params: &[Scalar],
        types: impl ExactSizeIterator<Item = &'t DataType>,
    ) -> impl Iterator<Item = Cow<'a, Overload>> {
        let arity = types.len();
        let mut builtins = self
            .builtins
            .iter()
            .filter(move |(_, f)| f.signature.args_type.len() == arity)
            .peekable();
        let mut factories = self.factories.iter().peekable();
        let mut args_type = None;
        let mut types = types;
        std::iter::from_fn(move || {
            loop {
                let Some((_, id)) = factories.peek() else {
                    return builtins.next().map(Cow::Borrowed);
                };
                if builtins
                    .peek()
                    .is_some_and(|(builtin, _)| builtin.id() < *id)
                {
                    return builtins.next().map(Cow::Borrowed);
                }
                let (factory, id) = factories.next()?;
                let args =
                    args_type.get_or_insert_with(|| types.by_ref().cloned().collect::<Vec<_>>());
                if let Some(candidate) =
                    FunctionRegistry::create_by_factory(factory, self.name, *id, params, args)
                {
                    return Some(Cow::Owned(candidate));
                }
            }
        })
    }

    pub fn candidates<'t>(
        &self,
        params: &[Scalar],
        types: impl ExactSizeIterator<Item = &'t DataType>,
    ) -> SmallVec<[Cow<'a, Overload>; 1]> {
        self.iter_candidates(params, types).collect()
    }

    /// Resolve by types alone, in registration order. This is also the rule
    /// for all-column calls, including those of the exceptional families.
    pub fn resolve<'t>(
        &self,
        span: Span,
        params: &[Scalar],
        types: impl ExactSizeIterator<Item = &'t DataType> + Clone,
    ) -> Result<ResolvedFunction> {
        self.resolve_with_shapes(span, params, types, |_| Ok(ArgumentShape::ColumnDependent))
    }

    pub fn check<I: ColumnIndex>(
        &self,
        span: Span,
        params: &[Scalar],
        args: Vec<Expr<I>>,
    ) -> Result<Expr<I>> {
        self.check_with_shapes(span, params, args, |_, arg| Ok(ArgumentShape::of(arg)))
    }

    pub(crate) fn check_with_shapes<I: ColumnIndex>(
        &self,
        span: Span,
        params: &[Scalar],
        args: Vec<Expr<I>>,
        shape: impl Fn(usize, &Expr<I>) -> Result<ArgumentShape>,
    ) -> Result<Expr<I>> {
        // Only the first registration can bypass resolution without assuming
        // that the registry has been checked for shadowed signatures.
        if let Some((id, function)) = self.builtins.first()
            && id.id() == 0
            && args
                .iter()
                .map(Expr::data_type)
                .eq(&function.signature.args_type)
            && !function
                .signature
                .args_type
                .iter()
                .any(DataType::has_generic)
            && !function.signature.return_type.has_generic()
        {
            return Ok(FunctionCall {
                span,
                id: Box::new(id.clone()),
                function: function.clone(),
                generics: vec![],
                args,
                return_type: function.signature.return_type.clone(),
            }
            .into());
        }
        let resolved =
            self.resolve_with_shapes(span, params, args.iter().map(Expr::data_type), |i| {
                shape(i, &args[i])
            })?;
        let signature = resolved.signature;
        Ok(FunctionCall {
            span,
            id: Box::new(resolved.id),
            function: resolved.function,
            generics: signature.generics,
            args: cast_args(args, signature.arg_casts).collect(),
            return_type: signature.return_type,
        }
        .into())
    }

    /// Query shape only when a competing overload could avoid casting a column.
    pub fn resolve_with_shapes<'t>(
        &self,
        span: Span,
        params: &[Scalar],
        types: impl ExactSizeIterator<Item = &'t DataType> + Clone,
        shape: impl Fn(usize) -> Result<ArgumentShape>,
    ) -> Result<ResolvedFunction> {
        if self.is_empty() {
            return Err(ErrorCode::UnknownFunction(format!(
                "function `{}` does not exist",
                self.name
            ))
            .set_span(span));
        }
        // Keep only the signatures needed for a failed lookup. Never rerun a factory.
        let mut rejected = SmallVec::<[Cow<'a, Overload>; MAX_LISTED_CANDIDATES]>::new();
        let mut count = 0;
        let mut candidates = self.iter_candidates(params, types.clone());
        let check = |function: &Function| {
            let sig = &function.signature;
            // Grouping is a placeholder until the aggregate rewrite.
            if self.name == "grouping" {
                return Some(CheckedSignature {
                    arg_casts: types
                        .clone()
                        .map(|_| ArgCast {
                            is_try: false,
                            dest_type: None,
                        })
                        .collect(),
                    generics: vec![],
                    return_type: sig.return_type.clone(),
                });
            }
            try_check_function(
                types.clone(),
                sig,
                self.auto_cast,
                self.dynamic_cast,
                self.registry,
            )
        };
        let Some((first, signature)) = candidates.find_map(|candidate| {
            if let Some(signature) = check(&candidate.1) {
                return Some((candidate, signature));
            }
            count += 1;
            if count <= MAX_LISTED_CANDIDATES {
                rejected.push(candidate);
            }
            None
        }) else {
            return Err(no_matching_overload(
                span, self.name, params, types, &rejected, count,
            ));
        };
        let mut chosen = first;
        let mut checked = signature;
        if self.preserve_column
            && types.len() == 2
            && chosen.0.id() + 1 < self.builtins.len() + self.factories.len()
            && checked
                .arg_casts
                .iter()
                .any(|cast| cast.dest_type.is_some())
            && let Some(i) = column_to_preserve(shape(0)?, shape(1)?)
            && checked.arg_casts[i].dest_type.is_some()
        {
            for candidate in candidates {
                if let Some(signature) = check(&candidate.1)
                    && signature.arg_casts[i].dest_type.is_none()
                {
                    chosen = candidate;
                    checked = signature;
                    break;
                }
            }
        }
        let (id, function) = chosen.into_owned();
        Ok(ResolvedFunction {
            id,
            function,
            signature: checked,
        })
    }

    /// Which operands of a bound binary call need explicit casts so later
    /// constant or cast substitutions cannot switch it to another overload.
    pub fn preserve_column_casts(
        &self,
        params: &[Scalar],
        chosen: &FunctionID,
        types: [&DataType; 2],
    ) -> [bool; 2] {
        if !self.preserve_column {
            return [false, false];
        }
        let mut matches = self
            .iter_candidates(params, types.into_iter())
            .filter_map(|c| {
                let sig = try_check_function(
                    types.into_iter(),
                    &c.1.signature,
                    self.auto_cast,
                    self.dynamic_cast,
                    self.registry,
                )?;
                Some((c.0 == *chosen, sig.arg_casts))
            });
        let Some((is_first, casts)) = matches.next() else {
            return [false, false];
        };
        if !is_first {
            return [true, true];
        }
        if casts.iter().all(|cast| cast.dest_type.is_none()) {
            return [false, false];
        }
        let mut pin = [false, false];
        for (_, other) in matches {
            for i in 0..2 {
                pin[i] |= casts[i].dest_type.is_some() && other[i].dest_type.is_none();
            }
        }
        pin
    }
}

fn column_to_preserve(left: ArgumentShape, right: ArgumentShape) -> Option<usize> {
    use ArgumentShape::*;
    // An existing top-level cast costs the same for every overload, but
    // does not make the operand column-free.
    match (left, right) {
        (ColumnDependent, ColumnFree) => Some(0),
        (ColumnFree, ColumnDependent) => Some(1),
        _ => None,
    }
}
