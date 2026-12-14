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

//! `write!` / `writeln!` for an AST `SqlWriter`.
//!
//! The format string is split at compile time: a literal piece becomes
//! `writer.write_str(..)` and an argument becomes `writer.write_node(&arg)`, so an
//! argument is written by its `SqlFormat` with the writer's options instead of by
//! `Display`. Only interpolation is supported: `{}`, `{0}`, `{name}` (a named
//! argument or a captured variable), `{{` and `}}`. A format spec such as `{:#}` or
//! `{:?}` is an error: wrap the argument instead.

use std::collections::BTreeMap;

use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;
use syn::Error;
use syn::Expr;
use syn::Ident;
use syn::LitStr;
use syn::Token;
use syn::parse::Parse;
use syn::parse::ParseStream;

struct WriteInput {
    writer: Expr,
    format: Option<LitStr>,
    positional: Vec<Expr>,
    named: Vec<(Ident, Expr)>,
}

impl Parse for WriteInput {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let writer: Expr = input.parse()?;
        let mut format = None;
        let mut positional = Vec::new();
        let mut named: Vec<(Ident, Expr)> = Vec::new();
        if input.parse::<Option<Token![,]>>()?.is_some() && !input.is_empty() {
            format = Some(input.parse::<LitStr>()?);
            while input.parse::<Option<Token![,]>>()?.is_some() {
                if input.is_empty() {
                    break;
                }
                if input.peek(Ident) && input.peek2(Token![=]) && !input.peek2(Token![==]) {
                    let name: Ident = input.parse()?;
                    input.parse::<Token![=]>()?;
                    let expr: Expr = input.parse()?;
                    if named.iter().any(|(n, _)| *n == name) {
                        return Err(Error::new(name.span(), "duplicate named argument"));
                    }
                    named.push((name, expr));
                } else {
                    if !named.is_empty() {
                        return Err(Error::new(
                            input.span(),
                            "positional arguments must come before named arguments",
                        ));
                    }
                    positional.push(input.parse()?);
                }
            }
        }
        if !input.is_empty() {
            return Err(input.error("expected `,`"));
        }
        Ok(WriteInput {
            writer,
            format,
            positional,
            named,
        })
    }
}

enum Piece {
    Str(String),
    Next,
    Index(usize),
    Name(Ident),
}

fn parse_format(format: &str, span: Span) -> syn::Result<Vec<Piece>> {
    let mut pieces = Vec::new();
    let mut literal = String::new();
    let mut chars = format.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '{' if chars.peek() == Some(&'{') => {
                chars.next();
                literal.push('{');
            }
            '}' if chars.peek() == Some(&'}') => {
                chars.next();
                literal.push('}');
            }
            '{' => {
                let mut arg = String::new();
                loop {
                    match chars.next() {
                        Some('}') => break,
                        Some(c) => arg.push(c),
                        None => return Err(Error::new(span, "unterminated `{` in format string")),
                    }
                }
                if !literal.is_empty() {
                    pieces.push(Piece::Str(std::mem::take(&mut literal)));
                }
                let arg = arg.trim();
                if arg.contains(':') {
                    return Err(Error::new(
                        span,
                        format!(
                            "format spec in `{{{arg}}}` is not supported by the SQL `write!`: wrap the argument instead, e.g. `Alternate(..)` or `AsDebug(..)`"
                        ),
                    ));
                }
                if arg.is_empty() {
                    pieces.push(Piece::Next);
                } else if let Ok(index) = arg.parse::<usize>() {
                    pieces.push(Piece::Index(index));
                } else if let Ok(mut name) = syn::parse_str::<Ident>(arg) {
                    name.set_span(span);
                    pieces.push(Piece::Name(name));
                } else {
                    return Err(Error::new(span, format!("invalid argument `{{{arg}}}`")));
                }
            }
            '}' => return Err(Error::new(span, "unmatched `}` in format string")),
            c => literal.push(c),
        }
    }
    if !literal.is_empty() {
        pieces.push(Piece::Str(literal));
    }
    Ok(pieces)
}

pub(crate) fn expand(input: TokenStream, newline: bool) -> syn::Result<TokenStream> {
    let WriteInput {
        writer,
        format,
        positional,
        named,
    } = syn::parse2(input)?;
    let (format_value, span) = match &format {
        Some(format) => (format.value(), format.span()),
        None => (String::new(), Span::call_site()),
    };
    let mut pieces = parse_format(&format_value, span)?;
    if newline {
        pieces.push(Piece::Str("\n".to_string()));
    }

    // Every argument is evaluated once, in order: positional, named, then captured.
    let mut args: Vec<TokenStream> = positional.iter().map(|e| quote!(#e)).collect();
    let mut used = vec![false; positional.len() + named.len()];
    let mut names: BTreeMap<String, usize> = BTreeMap::new();
    for (i, (name, expr)) in named.iter().enumerate() {
        names.insert(name.to_string(), positional.len() + i);
        args.push(quote!(#expr));
    }

    let mut next = 0;
    let mut writes = Vec::new();
    for piece in &pieces {
        let index = match piece {
            Piece::Str(s) => {
                writes.push(quote!(__sql_writer.write_str(#s)));
                continue;
            }
            Piece::Next => {
                next += 1;
                next - 1
            }
            Piece::Index(index) => *index,
            Piece::Name(name) => match names.get(&name.to_string()) {
                Some(index) => *index,
                None => {
                    let index = args.len();
                    names.insert(name.to_string(), index);
                    args.push(quote!(#name));
                    used.push(false);
                    index
                }
            },
        };
        if matches!(piece, Piece::Next | Piece::Index(_)) && index >= positional.len() {
            return Err(Error::new(
                span,
                format!(
                    "format string refers to positional argument {index}, but {} given",
                    positional.len()
                ),
            ));
        }
        used[index] = true;
        let arg = format_ident!("__sql_arg{}", index);
        writes.push(quote!(__sql_writer.write_node(#arg)));
    }
    if let Some(index) = used.iter().position(|used| !used) {
        let span = if index < positional.len() {
            syn::spanned::Spanned::span(&positional[index])
        } else {
            named[index - positional.len()].0.span()
        };
        return Err(Error::new(span, "argument never used"));
    }

    if writes.is_empty() {
        // `write!(f, "")` still has the type of a write.
        writes.push(quote!(__sql_writer.write_str("")));
    }

    let pats = (0..args.len()).map(|i| format_ident!("__sql_arg{}", i));
    Ok(quote! {
        '__sql_write: {
            match (#(&(#args),)*) {
                (#(#pats,)*) => {
                    let __sql_writer = &mut *(#writer);
                    #(
                        if let ::std::result::Result::Err(__sql_error) = #writes {
                            break '__sql_write ::std::result::Result::Err(__sql_error);
                        }
                    )*
                    ::std::result::Result::Ok(())
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::expand;

    #[test]
    fn test_captured_raw_identifier() {
        let tokens = expand(quote!(f, "{r#type}"), false).unwrap();
        assert!(tokens.to_string().contains("r#type"), "{tokens}");
    }
}
