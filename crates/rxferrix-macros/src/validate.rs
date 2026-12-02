//! `#[validate(..)]` on a function's arguments: rules checked (or applied, for `trim`) after the arguments are
//! decoded, before the function runs. See docs/CONTRACT.md §1.3 and `rxferrix::__private::validate`.

use proc_macro2::{Span, TokenStream};
use quote::{quote, quote_spanned};

use crate::util::Errors;

const RULES: &str = "`trim`, `non_empty`, `length(min..=max)`, `range(min..=max)` or `pattern = \"..\"`";

enum Check {
    Trim,
    NonEmpty,
    Length(syn::ExprRange),
    Range(syn::ExprRange),
    Pattern(syn::LitStr),
}

/// One `#[validate(..)]` attribute: its rules in written order, and the error they give.
pub struct Validation {
    checks: Vec<(Check, Span)>,
    code: Option<syn::LitStr>,
    message: Option<syn::LitStr>,
}

pub fn is_validate_attr(a: &syn::Attribute) -> bool {
    a.path().is_ident("validate")
}

/// The `#[validate(..)]` attributes of a parameter, in order. Errors go to `errors`.
pub fn parse(attrs: &[syn::Attribute], errors: &mut Errors) -> Vec<Validation> {
    attrs.iter().filter(|a| is_validate_attr(a)).filter_map(|a| parse_one(a, errors)).collect()
}

fn parse_one(attr: &syn::Attribute, errors: &mut Errors) -> Option<Validation> {
    let list = match attr.meta.require_list() {
        Ok(list) => list,
        Err(_) => {
            errors.error(attr, format_args!("write the rules in parentheses: `#[validate(..)]` with {RULES}"));
            return None;
        }
    };
    let mut v = Validation { checks: Vec::new(), code: None, message: None };
    let result = list.parse_nested_meta(|meta| {
        let path = &meta.path;
        let span = syn::spanned::Spanned::span(path);
        let name = path.get_ident().map(|i| i.to_string()).unwrap_or_default();
        let no_value = |meta: &syn::meta::ParseNestedMeta| {
            if meta.input.is_empty() || meta.input.peek(syn::Token![,]) {
                Ok(())
            } else {
                Err(meta.error(format_args!("`{name}` takes no value")))
            }
        };
        match name.as_str() {
            "trim" => {
                no_value(&meta)?;
                v.checks.push((Check::Trim, span));
            }
            "non_empty" => {
                no_value(&meta)?;
                v.checks.push((Check::NonEmpty, span));
            }
            "length" | "range" => {
                let content;
                syn::parenthesized!(content in meta.input);
                let example = format!("`{name}(1..=32)`, `{name}(..=32)` or `{name}(1..)`");
                let expr: syn::Expr = content
                    .parse()
                    .map_err(|e| syn::Error::new(e.span(), format_args!("`{name}` takes a range: {example}")))?;
                let syn::Expr::Range(range) = expr else {
                    return Err(syn::Error::new_spanned(expr, format_args!("`{name}` takes a range: {example}")));
                };
                if !content.is_empty() {
                    return Err(content.error(format_args!("`{name}` takes one range: {example}")));
                }
                check_range(&range, &name)?;
                v.checks.push((if name == "length" { Check::Length(range) } else { Check::Range(range) }, span));
            }
            "pattern" => {
                let lit: syn::LitStr = meta.value()?.parse()?;
                if let Err(e) = whole_value_regex(&lit.value()) {
                    return Err(syn::Error::new(lit.span(), format_args!("not a valid regular expression: {e}")));
                }
                v.checks.push((Check::Pattern(lit), span));
            }
            "code" | "message" => {
                let lit: syn::LitStr = meta.value()?.parse()?;
                let slot = if name == "code" { &mut v.code } else { &mut v.message };
                if slot.replace(lit).is_some() {
                    return Err(meta.error(format_args!("`{name}` given twice")));
                }
            }
            _ => return Err(meta.error(format_args!("unknown rule; the rules are {RULES}, with `code` / `message`"))),
        }
        Ok(())
    });
    if let Err(e) = result {
        errors.push(e);
        return None;
    }
    if v.checks.is_empty() {
        errors.error(attr, format_args!("#[validate] needs a rule: {RULES}"));
        return None;
    }
    Some(v)
}

/// As `rxferrix::__private::validate::whole_value_regex` compiles a pattern at run time (keep the two the same): the
/// parsed expression anchored at both ends, so the size limit and any error are the same.
fn whole_value_regex(source: &str) -> Result<(), String> {
    use regex_syntax::hir::{Hir, Look};
    let hir = regex_syntax::Parser::new().parse(source).map_err(|e| e.to_string())?;
    let anchored = Hir::concat(vec![Hir::look(Look::Start), hir, Hir::look(Look::End)]);
    regex_automata::meta::Regex::builder().build_from_hir(&anchored).map(drop).map_err(|e| {
        // "error building NFA", then the reason ("exceeded size limit").
        let mut message = e.to_string();
        let mut source = std::error::Error::source(&e);
        while let Some(cause) = source {
            message = format!("{message}: {cause}");
            source = cause.source();
        }
        message
    })
}

/// A number literal, possibly negative (`3`, `-5`, `1.5`).
#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Num {
    Int(i128),
    Float(f64),
}

fn num(expr: &syn::Expr) -> Option<Num> {
    match expr {
        syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Int(i), .. }) => i.base10_parse().ok().map(Num::Int),
        syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Float(f), .. }) => f.base10_parse().ok().map(Num::Float),
        syn::Expr::Unary(syn::ExprUnary { op: syn::UnOp::Neg(_), expr, .. }) => match num(expr)? {
            Num::Int(i) => Some(Num::Int(-i)),
            Num::Float(f) => Some(Num::Float(-f)),
        },
        syn::Expr::Paren(p) => num(&p.expr),
        syn::Expr::Group(g) => num(&g.expr),
        _ => None,
    }
}

/// A range with at least one bound, and not empty when its bounds are literals: `5..=1`, `3..3`, `-1..=-5`, and for
/// `length` (a count, from 0) `..0`.
fn check_range(range: &syn::ExprRange, name: &str) -> syn::Result<()> {
    if range.start.is_none() && range.end.is_none() {
        return Err(syn::Error::new_spanned(range, format_args!("`{name}(..)` checks nothing: give a bound")));
    }
    let closed = matches!(range.limits, syn::RangeLimits::Closed(_));
    let lo = match range.start.as_deref() {
        Some(e) => num(e),
        None if name == "length" => Some(Num::Int(0)),
        None => None,
    };
    let hi = range.end.as_deref().and_then(num);
    let empty = match (lo, hi) {
        (Some(Num::Int(lo)), Some(Num::Int(hi))) => lo > hi || (lo == hi && !closed),
        (Some(lo), Some(hi)) => {
            let as_f64 = |n| match n {
                Num::Int(i) => i as f64,
                Num::Float(f) => f,
            };
            let (lo, hi) = (as_f64(lo), as_f64(hi));
            lo > hi || (lo == hi && !closed)
        }
        _ => false,
    };
    let negative_length = name == "length" && [lo, hi].iter().any(|n| matches!(n, Some(Num::Int(i)) if *i < 0));
    if empty || negative_length {
        return Err(syn::Error::new_spanned(range, format_args!("`{name}` is given an empty range")));
    }
    Ok(())
}

/// The statements that check (and `trim`) the argument `field` of the decoded args in `decoded`. `argument` is its
/// name as the client sends it.
pub fn expand(validations: &[Validation], decoded: &syn::Ident, field: &syn::Ident, argument: &str) -> TokenStream {
    let private = quote!(::rxferrix::__private::validate);
    let mut out = TokenStream::new();
    for v in validations {
        let code = match &v.code {
            Some(c) => quote!(::core::option::Option::Some(#c)),
            None => quote!(::core::option::Option::None),
        };
        let message = match &v.message {
            Some(m) => quote!(::core::option::Option::Some(#m)),
            None => quote!(::core::option::Option::None),
        };
        let rule = quote!(&#private::Rule { argument: #argument, code: #code, message: #message });
        for (check, span) in &v.checks {
            let span = *span;
            // The value at the rule, so a type error ("`trim` doesn't apply to `u32`") points there.
            let (mut decoded, mut field) = (decoded.clone(), field.clone());
            decoded.set_span(decoded.span().located_at(span));
            field.set_span(field.span().located_at(span));
            out.extend(match check {
                Check::Trim => quote_spanned!(span=> #private::trim(&mut #decoded.#field);),
                Check::NonEmpty => quote_spanned!(span=> #private::non_empty(&#decoded.#field, #rule)?;),
                Check::Length(range) => quote_spanned!(span=> #private::length(&#decoded.#field, #range, #rule)?;),
                Check::Range(range) => quote_spanned!(span=> #private::range(&#decoded.#field, #range, #rule)?;),
                Check::Pattern(lit) => quote_spanned! {span=>
                    {
                        static __RXFERRIX_PATTERN: #private::Pattern = #private::Pattern::new(#lit);
                        #private::pattern(&#decoded.#field, &__RXFERRIX_PATTERN, #rule)?;
                    }
                },
            });
        }
    }
    out
}

/// Whether any rule changes the value (so the decoded args are `mut`).
pub fn transforms(validations: &[Validation]) -> bool {
    validations.iter().any(|v| v.checks.iter().any(|(c, _)| matches!(c, Check::Trim)))
}
