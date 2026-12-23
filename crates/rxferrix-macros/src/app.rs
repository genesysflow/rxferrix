//! `#[rxferrix::app]` (registers the app's configuration function) and `#[rxferrix::test]` (a test that takes a
//! `TestApp` built from it). See `docs/CONTRACT.md` §3.5.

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
    // `#[rxferrix::test(olap)]`: the app runs the analytics copy.
    let olap = match syn::parse2::<Option<syn::Ident>>(attr.clone()) {
        Ok(None) => false,
        Ok(Some(i)) if i == "olap" => true,
        _ => return Err(syn::Error::new(attr.span(), "#[rxferrix::test] takes no arguments, or `olap`")),
    };
    let ItemFn { attrs, vis, modifiers, sig, block } = syn::parse2(item)?;
    modifiers.require_empty()?;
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
    // `#[should_panic]` is checked around the body only (`run_test`), not left to the harness: a failed setup (no app, a
    // panicking `configure`) fails the test instead of passing for the expected panic.
    let mut expected_panic = None;
    let mut kept = Vec::new();
    for attr in attrs {
        if attr.path().is_ident("should_panic") {
            if expected_panic.is_some() {
                return Err(syn::Error::new(attr.span(), "#[should_panic] given twice"));
            }
            expected_panic = Some(should_panic_expected(&attr)?);
        } else if attr.path().is_ident("cfg_attr") && names_should_panic(&attr) {
            return Err(syn::Error::new(
                attr.span(),
                "#[rxferrix::test] checks #[should_panic] itself, so it can't be inside a `cfg_attr`: write it directly",
            ));
        } else {
            kept.push(attr);
        }
    }
    let returns_unit = match &sig.output {
        ReturnType::Default => true,
        ReturnType::Type(_, ty) => matches!(&**ty, syn::Type::Tuple(t) if t.elems.is_empty()),
    };
    if expected_panic.is_some() && !returns_unit {
        return Err(syn::Error::new(sig.output.span(), "a #[should_panic] test returns `()`"));
    }
    // The body in an inner `async fn` with the declared return type, so `?` and `return` work as written; a parameter
    // type other than `TestApp` is a type error at `run_test`.
    let body = format_ident!("__rxferrix_test_body");
    let expected = match &expected_panic {
        Some(None) => quote!(::core::option::Option::None),
        Some(Some(expected)) => quote!(::core::option::Option::Some(#expected)),
        None => quote!(),
    };
    let run = match (&expected_panic, olap) {
        (None, false) => quote!(::rxferrix::__private::run_test(#body)),
        (Some(_), false) => quote!(::rxferrix::__private::run_test_should_panic(#expected, #body)),
        (None, true) => {
            quote!(::rxferrix::__private::run_test_with(::rxferrix::__private::TestSetup { olap: true }, #body))
        }
        (Some(_), true) => quote!(::rxferrix::__private::run_test_should_panic_with(
            ::rxferrix::__private::TestSetup { olap: true },
            #expected,
            #body
        )),
    };
    Ok(quote! {
        #(#kept)*
        #[::core::prelude::v1::test]
        #vis fn #name() #output {
            async fn #body(#(#param_attrs)* #pat: #ty) #output #block
            #run
        }
    })
}

/// The `expected` text of `#[should_panic]`, `#[should_panic = ".."]` or `#[should_panic(expected = "..")]`.
fn should_panic_expected(attr: &syn::Attribute) -> syn::Result<Option<syn::LitStr>> {
    let bad = || syn::Error::new(attr.span(), "expected `#[should_panic]` or `#[should_panic(expected = \"..\")]`");
    match &attr.meta {
        syn::Meta::Path(_) => Ok(None),
        syn::Meta::NameValue(nv) => match &nv.value {
            syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }) => Ok(Some(s.clone())),
            _ => Err(bad()),
        },
        syn::Meta::List(list) => {
            let nv: syn::MetaNameValue = list.parse_args().map_err(|_| bad())?;
            match (&nv.value, nv.path.is_ident("expected")) {
                (syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }), true) => Ok(Some(s.clone())),
                _ => Err(bad()),
            }
        }
    }
}

/// Whether a `cfg_attr` holds `should_panic` (nested ones too).
fn names_should_panic(attr: &syn::Attribute) -> bool {
    fn walk(tokens: TokenStream) -> bool {
        tokens.into_iter().any(|t| match t {
            proc_macro2::TokenTree::Ident(i) => i == "should_panic",
            proc_macro2::TokenTree::Group(g) => walk(g.stream()),
            _ => false,
        })
    }
    attr.meta.require_list().is_ok_and(|list| walk(list.tokens.clone()))
}
