//! `#[query]`, `#[mutation]`, `#[action]`, the `internal_*` variants (CONTRACT.md §3.2), and `#[workflow]`.

use std::collections::HashMap;

use proc_macro2::{Span, TokenStream, TokenTree};
use quote::{ToTokens, format_ident, quote, quote_spanned};
use syn::ext::IdentExt;
use syn::spanned::Spanned;

use crate::fields;
use crate::util::{Errors, camel_case, check_owned_type, is_cfg};
use crate::validate::{self, Validation, is_validate_attr};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FnKind {
    Query,
    Mutation,
    Action,
    Workflow,
}

impl FnKind {
    fn ctx_name(self) -> &'static str {
        match self {
            FnKind::Query => "QueryCtx",
            FnKind::Mutation => "MutationCtx",
            FnKind::Action => "ActionCtx",
            FnKind::Workflow => "WorkflowCtx",
        }
    }

    fn macro_name(self, internal: bool) -> String {
        let base = match self {
            FnKind::Query => "query",
            FnKind::Mutation => "mutation",
            FnKind::Action => "action",
            FnKind::Workflow => "workflow",
        };
        if internal { format!("internal_{base}") } else { base.to_owned() }
    }

    fn handler_variant(self) -> syn::Ident {
        let s = match self {
            FnKind::Query => "Query",
            FnKind::Mutation => "Mutation",
            FnKind::Action => "Action",
            FnKind::Workflow => "Workflow",
        };
        syn::Ident::new(s, Span::call_site())
    }

    fn trait_name(self) -> syn::Ident {
        let s = match self {
            FnKind::Query => "QueryFunction",
            FnKind::Mutation => "MutationFunction",
            FnKind::Action => "ActionFunction",
            FnKind::Workflow => "WorkflowFunction",
        };
        syn::Ident::new(s, Span::call_site())
    }
}

/// A non-context parameter, which becomes a field of the args struct.
struct Arg {
    ident: syn::Ident,
    ty: syn::Type,
    /// `#[serde(..)]` / `#[ts(..)]` / doc attributes moved from the parameter to the args struct field.
    field_attrs: Vec<syn::Attribute>,
    /// `#[validate(..)]` rules, checked after decoding.
    validations: Vec<Validation>,
    /// The name the client sends (`displayName`).
    json: String,
}

/// Is `ty` written as `Option<T>` (or `std::option::Option<T>`, ...)?
fn is_option(ty: &syn::Type) -> bool {
    match ty {
        syn::Type::Path(p) if p.qself.is_none() => p.path.segments.last().is_some_and(|seg| {
            let one_arg = matches!(&seg.arguments, syn::PathArguments::AngleBracketed(a) if a.args.len() == 1);
            seg.ident == "Option" && one_arg
        }),
        _ => false,
    }
}

pub(crate) fn output_type(ty: &syn::Type) -> Option<&syn::Type> {
    let syn::Type::Path(tp) = ty else { return None };
    if tp.qself.is_some() {
        return None;
    }
    let last = tp.path.segments.last()?;
    if last.ident != "Result" {
        return None;
    }
    let syn::PathArguments::AngleBracketed(ab) = &last.arguments else {
        return None;
    };
    match ab.args.first()? {
        syn::GenericArgument::Type(t) => Some(t),
        _ => None,
    }
}

/// The last path segment of a context type such as `rxferrix::QueryCtx`.
fn ctx_type_name(ty: &syn::Type) -> Option<&syn::Ident> {
    match ty {
        syn::Type::Path(tp) if tp.qself.is_none() => {
            let last = tp.path.segments.last()?;
            last.arguments.is_none().then_some(&last.ident)
        }
        syn::Type::Paren(p) => ctx_type_name(&p.elem),
        syn::Type::Group(g) => ctx_type_name(&g.elem),
        _ => None,
    }
}

/// Whether a parameter is filled from the context (`rxferrix::__private::FromCtx`) rather than the client's
/// arguments: the type `SignedIn` written bare, or `rxferrix::auth::SignedIn`, with no generics. Any other path
/// (`models::SignedIn`, `crate::auth::SignedIn`) is an app type, so an ordinary argument.
fn is_injected_type(ty: &syn::Type) -> bool {
    match ty {
        // A type forwarded by a `macro_rules!` `$ty:ty` arrives wrapped in an invisible group.
        syn::Type::Group(g) => is_injected_type(&g.elem),
        syn::Type::Paren(p) => is_injected_type(&p.elem),
        syn::Type::Path(tp) if tp.qself.is_none() => {
            let segments: Vec<_> = tp.path.segments.iter().collect();
            let no_args = segments.iter().all(|seg| seg.arguments.is_none());
            match segments.as_slice() {
                [only] => tp.path.leading_colon.is_none() && no_args && only.ident == "SignedIn",
                [krate, auth, last] => {
                    no_args && krate.ident == "rxferrix" && auth.ident == "auth" && last.ident == "SignedIn"
                }
                _ => false,
            }
        }
        _ => false,
    }
}

/// A type written with `SignedIn` as its last segment that [`is_injected_type`] doesn't take (`auth::SignedIn`): an
/// argument, checked with a hint about the spellings in case it is rxferrix's own.
fn is_other_signed_in(ty: &syn::Type) -> bool {
    match ty {
        syn::Type::Group(g) => is_other_signed_in(&g.elem),
        syn::Type::Paren(p) => is_other_signed_in(&p.elem),
        syn::Type::Path(tp) => tp.path.segments.last().is_some_and(|seg| seg.ident == "SignedIn"),
        _ => false,
    }
}

/// Lint attributes, which a `SignedIn` parameter keeps (`#[allow(unused_variables)]`).
fn is_lint_attr(a: &syn::Attribute) -> bool {
    ["allow", "expect", "warn", "deny"].iter().any(|lint| a.path().is_ident(lint))
}

/// Whether a parameter's pattern binds nothing that `func` uses, in its body or its attributes
/// (`#[instrument(skip(_user))]`): `_`, `_user` that isn't mentioned again, or `SignedIn(..)` around those.
fn is_unread(pat: &syn::Pat, func: &syn::ItemFn) -> bool {
    match pat {
        syn::Pat::Wild(_) | syn::Pat::Rest(_) => true,
        syn::Pat::Ident(pi) => {
            let name = pi.ident.unraw().to_string();
            // Only names that say so: an unused `user` should still get rustc's warning.
            name.starts_with('_')
                && pi.by_ref.is_none()
                && pi.subpat.is_none()
                && !may_mention(func.block.to_token_stream(), &name)
                && !func
                    .attrs
                    .iter()
                    .filter(|attr| !attr.path().is_ident("doc"))
                    .any(|attr| may_mention(attr.to_token_stream(), &name))
        }
        syn::Pat::TupleStruct(ts) => ts.elems.iter().all(|p| is_unread(p, func)),
        _ => false,
    }
}

/// Whether `tokens` contain the identifier `name`, or anything that could turn into it: a string (`"{_user}"` in a
/// `format!`), `[<..>]` (macros that paste identifiers together) or `include!`.
fn may_mention(tokens: TokenStream, name: &str) -> bool {
    tokens.into_iter().any(|token| match token {
        TokenTree::Ident(ident) => ident == "include" || ident.unraw() == name,
        TokenTree::Literal(lit) => lit.to_string().contains(name),
        TokenTree::Group(group) => {
            let pastes = matches!(group.stream().into_iter().next(), Some(TokenTree::Punct(p)) if p.as_char() == '<');
            pastes || may_mention(group.stream(), name)
        }
        TokenTree::Punct(_) => false,
    })
}

/// Makes the statements `ctx.auth.require_user()?;` that `body` starts with only check that a user is signed in: their
/// result is dropped, so the query doesn't depend on which user it is. Only the leading ones, where `ctx` can't be
/// anything but the parameter yet.
fn weaken_user_checks(body: &mut syn::Block, ctx: &syn::Ident) {
    for stmt in &mut body.stmts {
        let syn::Stmt::Expr(syn::Expr::Try(attempt), Some(_)) = stmt else { return };
        let syn::Expr::MethodCall(call) = &*attempt.expr else { return };
        let syn::Expr::Field(field) = &*call.receiver else { return };
        let is_auth = matches!(&field.member, syn::Member::Named(name) if name == "auth")
            && matches!(&*field.base, syn::Expr::Path(p) if p.attrs.is_empty() && p.path.is_ident(ctx));
        let plain = attempt.attrs.is_empty() && call.attrs.is_empty() && field.attrs.is_empty();
        if !is_auth || !plain || call.method != "require_user" || call.turbofish.is_some() || !call.args.is_empty() {
            return;
        }
        let auth = &call.receiver;
        *attempt.expr = syn::parse_quote_spanned!(call.method.span()=> ::rxferrix::__private::check_signed_in(&#auth));
    }
}

/// One parameter after the context, in signature order.
enum Param {
    /// From the client's arguments: the args struct field of this name.
    Arg(syn::Ident),
    /// Filled from the context with `FromCtx`.
    Injected {
        ty: Box<syn::Type>,
        /// The function can't see its value ([`is_unread`]).
        unread: bool,
    },
}

/// The name given by `#[serde(rename = "..")]` or `#[serde(rename(deserialize = ".."))]`, if any.
fn serde_rename(attrs: &[syn::Attribute]) -> Option<String> {
    fn skip_value(meta: &syn::meta::ParseNestedMeta) -> syn::Result<()> {
        if meta.input.peek(syn::Token![=]) {
            meta.value()?.parse::<syn::Expr>()?;
        } else if meta.input.peek(syn::token::Paren) {
            let content;
            syn::parenthesized!(content in meta.input);
            content.parse::<TokenStream>()?;
        }
        Ok(())
    }
    let mut name = None;
    for attr in attrs.iter().filter(|a| a.path().is_ident("serde")) {
        let _ = attr.parse_nested_meta(|meta| {
            if !meta.path.is_ident("rename") {
                return skip_value(&meta);
            }
            if meta.input.peek(syn::Token![=]) {
                name = Some(meta.value()?.parse::<syn::LitStr>()?.value());
                return Ok(());
            }
            meta.parse_nested_meta(|inner| {
                if inner.path.is_ident("deserialize") {
                    name = Some(inner.value()?.parse::<syn::LitStr>()?.value());
                    Ok(())
                } else {
                    skip_value(&inner)
                }
            })
        });
    }
    name
}

/// Parameter attributes that are moved to the args struct field (and stripped from the impl fn).
fn is_moved_param_attr(a: &syn::Attribute) -> bool {
    a.path().is_ident("serde") || a.path().is_ident("ts") || a.path().is_ident("doc")
}

/// Checks that the first parameter's type is `&<Kind>Ctx` (matching on the last path segment).
pub(crate) fn check_ctx_type(ty: &syn::Type, kind: FnKind, macro_name: &str, no_generics: bool, errors: &mut Errors) {
    let ctx_name = kind.ctx_name();
    match ty {
        syn::Type::Reference(r) if r.mutability.is_none() => match ctx_type_name(&r.elem) {
            Some(id) if id == ctx_name => {
                // `&'a` is already reported as a generics error; `&'static` cannot work with `&ctx`.
                if r.lifetime.is_some() && no_generics {
                    errors.error(ty, "the context reference cannot have an explicit lifetime");
                }
            }
            Some(id) if ["QueryCtx", "MutationCtx", "ActionCtx", "WorkflowCtx"].iter().any(|c| id == c) => errors
                .error(
                    ty,
                    format_args!(
                        "#[{macro_name}] functions take `&{ctx_name}` as their first parameter, found `&{id}`"
                    ),
                ),
            _ => errors.error(
                ty,
                format_args!("#[{macro_name}] functions take the context as their first parameter: `ctx: &{ctx_name}`"),
            ),
        },
        _ => match ctx_type_name(ty) {
            Some(id) if id == ctx_name => errors.error(
                ty,
                format_args!("#[{macro_name}] functions take the context by shared reference: `ctx: &{ctx_name}`"),
            ),
            _ => errors.error(
                ty,
                format_args!("#[{macro_name}] functions take the context as their first parameter: `ctx: &{ctx_name}`"),
            ),
        },
    }
}

pub fn expand_function(kind: FnKind, internal: bool, attr: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let macro_name = kind.macro_name(internal);
    let mut errors = Errors::default();
    let mut dev_only = false;
    let mut org = false;
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("dev_only") && kind != FnKind::Workflow {
            if dev_only {
                return Err(meta.error("duplicate `dev_only`"));
            }
            if !meta.input.is_empty() && !meta.input.peek(syn::Token![,]) {
                return Err(meta.error(format_args!("`dev_only` takes no value: write `#[{macro_name}(dev_only)]`")));
            }
            dev_only = true;
            Ok(())
        } else if meta.path.is_ident("org") && kind != FnKind::Workflow {
            if org {
                return Err(meta.error("duplicate `org`"));
            }
            if !meta.input.is_empty() && !meta.input.peek(syn::Token![,]) {
                return Err(meta.error(format_args!("`org` takes no value: write `#[{macro_name}(org)]`")));
            }
            org = true;
            Ok(())
        } else if kind == FnKind::Workflow {
            Err(meta.error("#[workflow] takes no arguments"))
        } else {
            Err(meta.error(format_args!(
                "unknown #[{macro_name}] argument; there are `dev_only` (refused unless the server runs with --dev) and `org` (runs in \
                 an org's database)"
            )))
        }
    });
    if let Err(e) = syn::parse::Parser::parse2(parser, attr) {
        errors.push(e);
    }
    let mut func: syn::ItemFn = match syn::parse2(item) {
        Ok(f) => f,
        Err(e) => {
            errors.push(syn::Error::new(e.span(), format_args!("#[{macro_name}] can only be used on an `async fn`")));
            return Err(errors.finish().unwrap_err());
        }
    };
    let ctx_name = kind.ctx_name();
    let sig = &func.sig;
    let name = sig.ident.clone();

    if sig.asyncness.is_none() {
        errors.error_at(sig.fn_token.span, format_args!("#[{macro_name}] functions must be `async fn`"));
    }
    if let Some(c) = &sig.constness {
        errors.error(c, format_args!("#[{macro_name}] functions cannot be `const`"));
    }
    if let syn::Safety::Unsafe(u) = &sig.safety {
        errors.error(u, format_args!("#[{macro_name}] functions cannot be `unsafe`"));
    }
    if let Some(abi) = &sig.abi {
        errors.error(abi, format_args!("#[{macro_name}] functions cannot have an ABI"));
    }
    if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
        errors.error(
            &sig.generics,
            format_args!("#[{macro_name}] functions cannot be generic (no type, const or lifetime parameters)"),
        );
    }
    if let Some(v) = &sig.variadic {
        errors.error(v, format_args!("#[{macro_name}] functions cannot be variadic"));
    }

    // --- return type
    let output = match &sig.output {
        syn::ReturnType::Default => {
            errors.error_at(
                sig.paren_token.span.close(),
                format_args!(
                    "#[{macro_name}] functions must declare a return type `Result<T>`; use `Result<()>` for no value"
                ),
            );
            None
        }
        syn::ReturnType::Type(_, ty) => match output_type(ty) {
            Some(t) => {
                check_owned_type(t, "return", &mut errors);
                Some(t.clone())
            }
            None => {
                errors.error(ty, "the return type must be `Result<T>` (`rxferrix::Result<T>` or `anyhow::Result<T>`)");
                None
            }
        },
    };

    // --- parameters
    let mut typed = Vec::new();
    for input in &sig.inputs {
        match input {
            syn::FnArg::Receiver(r) => errors.error(r, format_args!("#[{macro_name}] functions cannot take `self`")),
            syn::FnArg::Typed(pt) => typed.push(pt),
        }
    }
    let mut inputs = typed.into_iter();
    // The context's type without the `&` (`MutationCtx`), for `FromCtx<..>`.
    let mut sig_ctx_ty: Option<syn::Type> = None;
    match inputs.next() {
        None => errors.error_at(
            sig.paren_token.span.join(),
            format_args!("#[{macro_name}] functions take the context as their first parameter: `ctx: &{ctx_name}`"),
        ),
        Some(pt) => {
            match &*pt.pat {
                syn::Pat::Ident(pi) if pi.by_ref.is_none() && pi.subpat.is_none() => {}
                syn::Pat::Wild(_) => {}
                other => errors.error(other, "parameter patterns must be plain identifiers"),
            }
            check_ctx_type(&pt.ty, kind, &macro_name, sig.generics.params.is_empty(), &mut errors);
            if let syn::Type::Reference(r) = &*pt.ty {
                sig_ctx_ty = Some((*r.elem).clone());
            }
        }
    }

    let mut args: Vec<Arg> = Vec::new();
    let mut params: Vec<Param> = Vec::new();
    let mut seen_json: HashMap<String, syn::Ident> = HashMap::new();
    for pt in inputs {
        if is_injected_type(&pt.ty) {
            // Not an argument: any pattern (`SignedIn(user)`), and no attributes to move to an args field.
            for a in pt.attrs.iter().filter(|a| !is_lint_attr(a)) {
                errors.error(a, "a `SignedIn` parameter is not a client argument and takes no attributes except lints");
            }
            // Which user it is decides who shares a query's result, so a query that leaves it unused says so.
            let unread = kind == FnKind::Query && is_unread(&pt.pat, &func);
            params.push(Param::Injected { ty: pt.ty.clone(), unread });
            continue;
        }
        let ident = match &*pt.pat {
            syn::Pat::Ident(pi) if pi.by_ref.is_none() && pi.subpat.is_none() => pi.ident.clone(),
            other => {
                errors.error(other, "parameter patterns must be plain identifiers (they become the argument names)");
                continue;
            }
        };
        check_owned_type(&pt.ty, "argument", &mut errors);
        let field_attrs: Vec<_> = pt.attrs.iter().filter(|a| is_moved_param_attr(a)).cloned().collect();
        for a in pt.attrs.iter().filter(|a| is_cfg(a) || a.path().is_ident("cfg_attr")) {
            errors.error(a, "`#[cfg]` is not supported on function parameters");
        }
        let json = camel_case(&ident.unraw().to_string());
        if let Some(prev) = seen_json.insert(json.clone(), ident.clone()) {
            errors.error(
                &ident,
                format_args!("parameters `{}` and `{}` both serialize as `{json}`", prev.unraw(), ident.unraw()),
            );
        }
        let validations = validate::parse(&pt.attrs, &mut errors);
        if kind == FnKind::Workflow
            && let Some(a) = pt.attrs.iter().find(|a| is_validate_attr(a))
        {
            // A workflow's arguments are decoded when it first runs, after the start has committed: the caller
            // couldn't see the error.
            errors.error(
                a,
                "#[validate] isn't available on a workflow's arguments (they are only read once the workflow runs): check them in the function that starts it",
            );
        }
        // The name a client sends, for validation errors: a `#[serde(rename)]` of the parameter wins.
        let json = serde_rename(&field_attrs).unwrap_or(json);
        params.push(Param::Arg(ident.clone()));
        args.push(Arg { ident, ty: (*pt.ty).clone(), field_attrs, validations, json });
    }

    errors.finish()?;
    let output = output.expect("checked above");

    // The user's fn is emitted unchanged, except that parameter-level `#[serde]` / `#[ts]` / doc attributes (which
    // rustc would reject on a fn parameter) are moved to the args struct fields, and `#[validate]` goes to the handler;
    // and in a query, for what `is_unread` and `weaken_user_checks` say.
    for input in func.sig.inputs.iter_mut().skip(1) {
        if let syn::FnArg::Typed(pt) = input {
            pt.attrs.retain(|a| !is_moved_param_attr(a) && !is_validate_attr(a));
        }
    }
    for (input, param) in func.sig.inputs.iter_mut().skip(1).zip(&params) {
        if let (syn::FnArg::Typed(pt), Param::Injected { unread: true, .. }) = (input, param) {
            // Should the body have a way to the name after all, it is a compile error: it never reads a user that the
            // query's result isn't kept apart by.
            *pt.pat = syn::parse_quote_spanned!(pt.pat.span()=> _);
        }
    }
    if kind == FnKind::Query
        && let Some(syn::FnArg::Typed(pt)) = func.sig.inputs.first()
        && let syn::Pat::Ident(ctx) = &*pt.pat
    {
        weaken_user_checks(&mut func.block, &ctx.ident);
    }

    // --- names
    // A hint, at each argument and the output type, for types that lack the derives (`#[rxferrix::object]`).
    let wire_checks: Vec<TokenStream> = args
        .iter()
        .map(|a| {
            let ty = &a.ty;
            if is_other_signed_in(ty) {
                quote_spanned!(ty.span()=> ::rxferrix::__private::assert_wire_arg_named_signed_in::<#ty>();)
            } else {
                quote_spanned!(ty.span()=> ::rxferrix::__private::assert_wire_arg::<#ty>();)
            }
        })
        .chain(std::iter::once({
            let ty = &output;
            quote_spanned!(ty.span()=> ::rxferrix::__private::assert_wire_output::<#ty>();)
        }))
        .collect();
    // The fn's doc comment (one line per `#[doc]`), for the JSDoc of its entry in the generated `api`.
    let docs = func
        .attrs
        .iter()
        .filter_map(|a| match &a.meta {
            syn::Meta::NameValue(nv) if nv.path.is_ident("doc") => match &nv.value {
                syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }) => Some(s.value()),
                _ => None,
            },
            _ => None,
        })
        .map(|line| line.strip_prefix(' ').map(str::to_string).unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n");
    let name_str = name.unraw().to_string();
    let args_ident = format_ident!("__rxferrix_args_{}", name, span = name.span());
    let static_ident = format_ident!("__RXFERRIX_FN_{}", name, span = name.span());
    let vis = func.vis.clone();
    // `#[cfg]` goes on every generated item.
    let cfgs: Vec<_> = func.attrs.iter().filter(|a| is_cfg(a)).cloned().collect();
    let ref_doc = format!(" Function reference for [`{name_str}`](fn@{name}).");

    // --- args struct
    let arg_types: Vec<_> = args.iter().map(|a| &a.ty).collect();
    // One parameter: the value itself converts too (`t.mutation::<add>("hi".to_string())`, not only `(x,)`). It can't
    // overlap the tuple impl: `A` and `(A,)` are different types.
    let single_from = match args.as_slice() {
        [only] => {
            let (ty, ident) = (&only.ty, &only.ident);
            quote! {
                #(#cfgs)*
                impl ::core::convert::From<#ty> for #args_ident {
                    fn from(#ident: #ty) -> Self {
                        Self { #ident }
                    }
                }
            }
        }
        _ => quote!(),
    };
    let tuple_var = syn::Ident::new("__rxferrix_tuple", Span::mixed_site());
    let from_param = if args.is_empty() { quote!(_) } else { quote!(#tuple_var) };
    let from_fields = args.iter().enumerate().map(|(i, a)| {
        let ident = &a.ident;
        let index = syn::Index::from(i);
        quote!(#ident: #tuple_var.#index)
    });

    // --- handler
    let ctx_var = syn::Ident::new("__rxferrix_ctx", Span::mixed_site());
    let args_var = syn::Ident::new("__rxferrix_args", Span::mixed_site());
    let decoded_var = syn::Ident::new("__rxferrix_decoded", Span::mixed_site());
    let out_var = syn::Ident::new("__rxferrix_out", Span::mixed_site());
    let ctx_ty = sig_ctx_ty.as_ref().expect("checked above");
    // Injected parameters are resolved first, in order, before the arguments are decoded: a signed-out caller gets
    // `unauthenticated`, not a complaint about the arguments.
    let injected_vars: Vec<syn::Ident> =
        (0..params.len()).map(|i| syn::Ident::new(&format!("__rxferrix_injected_{i}"), Span::mixed_site())).collect();
    let injections = params.iter().zip(&injected_vars).filter_map(|(param, var)| match param {
        Param::Injected { ty, unread } => {
            let from_ctx = if *unread { quote!(unread) } else { quote!(from_ctx) };
            Some(quote_spanned! {ty.span()=>
                let #var = <#ty as ::rxferrix::__private::FromCtx<#ctx_ty>>::#from_ctx(&#ctx_var)?;
            })
        }
        Param::Arg(_) => None,
    });
    let injections: Vec<TokenStream> = injections.collect();
    let call_args = params.iter().zip(&injected_vars).map(|(param, var)| match param {
        Param::Arg(ident) => quote!(#decoded_var.#ident),
        Param::Injected { .. } => quote!(#var),
    });
    // `#[validate]` rules, in parameter order, after decoding (nothing for a function without any).
    let validations: TokenStream =
        args.iter().map(|a| validate::expand(&a.validations, &decoded_var, &a.ident, &a.json)).collect();
    let decoded_mut = args.iter().any(|a| validate::transforms(&a.validations)).then(|| quote!(mut));
    let variant = kind.handler_variant();
    let trait_ident = kind.trait_name();
    // Mutations and actions can be scheduled (`ctx.scheduler.run_after::<f>(..)`, crons); queries can't.
    let schedulable = match kind {
        FnKind::Query | FnKind::Workflow => quote!(),
        FnKind::Mutation | FnKind::Action => quote! {
            #(#cfgs)*
            impl ::rxferrix::SchedulableFunction for #name {}
        },
    };
    let visibility = if internal { quote!(Internal) } else { quote!(Public) };
    // Spanned on the fn name so that e.g. "future cannot be sent between threads safely" points at the function.
    let body = quote_spanned! {name.span()=>
        |#ctx_var, #args_var| ::std::boxed::Box::pin(async move {
            #(#injections)*
            let #decoded_mut #decoded_var: #args_ident = ::rxferrix::__private::decode_args(#name_str, #args_var)?;
            #validations
            // Value namespace: the user's fn (the reference struct is type-namespace only).
            let #out_var = #name(&#ctx_var, #(#call_args),*).await?;
            ::rxferrix::__private::encode_output(#out_var)
        })
    };
    // The args struct only derives `Deserialize` if a parameter has an attribute that needs it (see `fields`), and `TS`
    // if one has an attribute.
    let plain = args
        .iter()
        .map(|a| fields::Field::read(&a.ident, &a.ty, &a.field_attrs, a.json.clone()))
        .collect::<Option<Vec<_>>>();
    let args_deserialize = plain.as_ref().and_then(|fields| fields::deserialize_impl(&cfgs, &args_ident, fields));
    let derive_deserialize = args_deserialize.is_none().then(|| quote!(::rxferrix::__private::serde::Deserialize));
    // Doc comments become JSDoc.
    let (derive_ts, args_ts) = if args.len() <= fields::MAX_FIELDS && args.iter().all(|a| a.field_attrs.is_empty()) {
        let names = args.iter().map(|a| &a.json);
        (None, quote!(::rxferrix::__private::ts_fields::<(#(#arg_types,)*)>(&[#(#names),*])))
    } else {
        let derive = quote! {
            #[derive(::rxferrix::__private::ts_rs::TS)]
            #[ts(crate = "::rxferrix::__private::ts_rs", rename_all = "camelCase", optional_fields = nullable)]
        };
        (Some(derive), quote!(::rxferrix::__private::ts_inline::<#args_ident>()))
    };
    let args_serialize = plain.filter(|_| args_deserialize.is_some() && derive_ts.is_none()).map(|mut fields| {
        for field in &mut fields {
            field.skip_if = is_option(field.ty).then(|| syn::parse_quote!(::core::option::Option::is_none));
        }
        fields::serialize_impl(&cfgs, &args_ident, &fields)
    });
    let derive_serde = args_serialize.is_none().then(|| {
        quote! {
            #[derive(::rxferrix::__private::serde::Serialize, #derive_deserialize)]
            #[serde(crate = "::rxferrix::__private::serde", rename_all = "camelCase")]
        }
    });
    let derived = args_serialize.is_none();
    let field_defs = args.iter().map(|a| {
        let Arg { ident, ty, field_attrs, .. } = a;
        // `None` is left out rather than sent as `null` (reading treats a missing `Option` as `None` anyway), so a
        // typed call (`ctx.run_query`, the scheduler) sends the same args as a client that omits the field, and both
        // share one subscription and query cache entry, which compare args as JSON.
        let own_skip = field_attrs.iter().any(|attr| attr.to_token_stream().to_string().contains("skip_serializing"));
        let skip_none = (derived && is_option(ty) && !own_skip)
            .then(|| quote!(#[serde(skip_serializing_if = "::core::option::Option::is_none")]));
        // Spanned on the type so that trait errors from the derives (e.g. a missing `Serialize`) point at it.
        quote_spanned! {ty.span()=> #skip_none #(#field_attrs)* pub #ident: #ty }
    });
    let ts = quote! {
        || (
            #args_ts,
            ::rxferrix::__private::ts_output::<#output>(),
        )
    };
    // Workflows have a registry of their own (they are started by functions, not called by clients).
    let registration = if kind == FnKind::Workflow {
        quote! {
            #(#cfgs)*
            #[::rxferrix::__private::linkme::distributed_slice(::rxferrix::__private::WORKFLOWS)]
            #[linkme(crate = ::rxferrix::__private::linkme)]
            #[allow(non_upper_case_globals)]
            static #static_ident: ::rxferrix::__private::WorkflowDef = ::rxferrix::__private::WorkflowDef {
                module_path: ::core::module_path!(),
                name: #name_str,
                handler: #body,
            };
        }
    } else {
        quote! {
            #(#cfgs)*
            #[::rxferrix::__private::linkme::distributed_slice(::rxferrix::__private::FUNCTIONS)]
            #[linkme(crate = ::rxferrix::__private::linkme)]
            #[allow(non_upper_case_globals)]
            static #static_ident: ::rxferrix::__private::FunctionDef = ::rxferrix::__private::FunctionDef {
                module_path: ::core::module_path!(),
                name: #name_str,
                visibility: ::rxferrix::__private::Visibility::#visibility,
                dev_only: #dev_only,
                org: #org,
                docs: #docs,
                handler: ::rxferrix::__private::Handler::#variant(#body),
                ts: #ts,
            };
        }
    };
    let trait_path = match kind {
        FnKind::Workflow => quote!(::rxferrix::workflow::#trait_ident),
        _ => quote!(::rxferrix::#trait_ident),
    };

    Ok(quote! {
        #func

        #(#cfgs)*
        #[doc(hidden)]
        #[allow(non_camel_case_types)]
        #derive_serde
        #derive_ts
        pub struct #args_ident { #(#field_defs),* }

        #args_serialize

        #args_deserialize

        #(#cfgs)*
        impl ::core::convert::From<(#(#arg_types,)*)> for #args_ident {
            fn from(#from_param: (#(#arg_types,)*)) -> Self {
                Self { #(#from_fields),* }
            }
        }

        #single_from

        #(#cfgs)*
        const _: () = {
            #(#wire_checks)*
        };

        #[doc = #ref_doc]
        #(#cfgs)*
        #[allow(non_camel_case_types, dead_code)]
        #vis struct #name {}

        #(#cfgs)*
        impl ::rxferrix::FunctionRef for #name {
            type Args = #args_ident;
            type Output = #output;
            fn path() -> ::std::string::String {
                ::rxferrix::__private::function_path(::core::module_path!(), #name_str)
            }
        }

        #(#cfgs)*
        impl #trait_path for #name {}
        #schedulable

        #registration
    })
}
