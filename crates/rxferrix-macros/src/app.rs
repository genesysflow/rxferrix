//! `#[rxferrix::app]` (registers the app's configuration function) and `#[rxferrix::test]` (a test that takes a
//! `TestApp` built from it). See `docs/CONTRACT.md` §3.6.

use proc_macro2::TokenStream;
use quote::{format_ident, quote, quote_spanned};
use syn::ext::IdentExt;
use syn::spanned::Spanned;
use syn::{FnArg, ItemFn, ReturnType};

fn no_args(attr: TokenStream, what: &str) -> syn::Result<()> {
    if attr.is_empty() { Ok(()) } else { Err(syn::Error::new(attr.span(), format!("#[{what}] takes no arguments"))) }
}

/// `#[rxferrix::app] pub fn configure() -> RxFerrix { .. }`: the fn is kept, and registered for `#[rxferrix::test]`.
pub fn expand_app(attr: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    no_args(attr, "rxferrix::app")?;
    let func: ItemFn = syn::parse2(item)?;
    let sig = &func.sig;
    let shape = "#[rxferrix::app] goes on the app's configuration function: `pub fn configure() -> RxFerrix`";
    if let Some(token) = &sig.asyncness {
        return Err(syn::Error::new(token.span(), format!("{shape}, not an async fn")));
    }
    if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
        return Err(syn::Error::new(sig.generics.span(), format!("{shape}, with no generics")));
    }
    if !sig.inputs.is_empty() {
        return Err(syn::Error::new(sig.inputs.span(), format!("{shape}, with no parameters")));
    }
    let name = &sig.ident;
    let name_str = name.unraw().to_string();
    let static_ident = format_ident!("__RXFERRIX_APP_{}", name_str.to_uppercase());
    let cfgs = func.attrs.iter().filter(|a| a.path().is_ident("cfg"));
    // The registration names the fn as a `fn() -> RxFerrix`: another return type is a type error there.
    let configure = quote_spanned! {sig.output.span()=> #name};
    Ok(quote! {
        #func

        #(#cfgs)*
        #[::rxferrix::__private::linkme::distributed_slice(::rxferrix::__private::APPS)]
        #[linkme(crate = ::rxferrix::__private::linkme)]
        #[allow(non_upper_case_globals)]
        static #static_ident: ::rxferrix::__private::AppDef = ::rxferrix::__private::AppDef {
            module_path: ::core::module_path!(),
            name: #name_str,
            configure: #configure,
        };
    })
}

/// `#[rxferrix::test] async fn name(t: TestApp) { .. }`: a `#[test]` running the body on its own runtime, with a test
/// app built from the `#[rxferrix::app]` function.
pub fn expand_test(attr: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    no_args(attr, "rxferrix::test")?;
    let ItemFn { attrs, vis, sig, block } = syn::parse2(item)?;
    let shape = "#[rxferrix::test] goes on `async fn name(t: TestApp)`";
    if sig.asyncness.is_none() {
        return Err(syn::Error::new(sig.fn_token.span(), format!("{shape}: add `async`")));
    }
    if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
        return Err(syn::Error::new(sig.generics.span(), format!("{shape}, with no generics")));
    }
    let param = match sig.inputs.iter().collect::<Vec<_>>()[..] {
        [FnArg::Typed(param)] => param,
        [FnArg::Receiver(receiver)] => return Err(syn::Error::new(receiver.span(), format!("{shape}, not a method"))),
        _ => {
            let span = if sig.inputs.is_empty() { sig.paren_token.span.join() } else { sig.inputs.span() };
            return Err(syn::Error::new(span, format!("{shape}: one parameter, the test app")));
        }
    };
    let name = &sig.ident;
    let (pat, ty) = (&param.pat, &param.ty);
    let output = match &sig.output {
        ReturnType::Default => quote!(),
        ReturnType::Type(arrow, ty) => quote!(#arrow #ty),
    };
    let param_attrs = &param.attrs;
    // The body in an inner `async fn` with the declared return type, so `?` and `return` work as written; a parameter
    // type other than `TestApp` is a type error at `run_test`.
    let body = format_ident!("__rxferrix_test_body");
    // With `#[should_panic]`, a failed setup (no app, a panicking `configure`) must not pass for the expected panic.
    let expects_panic = attrs.iter().any(|a| a.path().is_ident("should_panic"));
    Ok(quote! {
        #(#attrs)*
        #[::core::prelude::v1::test]
        #vis fn #name() #output {
            async fn #body(#(#param_attrs)* #pat: #ty) #output #block
            ::rxferrix::__private::run_test(#expects_panic, #body)
        }
    })
}
