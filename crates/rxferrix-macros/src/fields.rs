//! `Deserialize` impls that only name a struct's fields and leave the decoding to `__private::deserialize_fields`,
//! instead of `#[derive(Deserialize)]`: the derive's output is most of the code of an args struct, and what it takes
//! rustc to compile adds up to gigabytes in an app with hundreds of functions.

use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::ext::IdentExt;

use crate::util::{camel_case, is_cfg};

/// The most fields `__private::Fields` is implemented for.
pub const MAX_FIELDS: usize = 16;

/// Whether an attribute can change how a field or struct is decoded or declared in TypeScript, in a way that only the
/// derives implement.
pub fn needs_derive(attr: &syn::Attribute) -> bool {
    ["serde", "ts", "cfg_attr"].iter().any(|name| attr.path().is_ident(name)) || is_cfg(attr)
}

/// The `Deserialize` impl of the struct `ident` with these fields, named `names` in JSON.
pub fn deserialize_impl(
    cfgs: &[syn::Attribute],
    ident: &syn::Ident,
    names: &[String],
    fields: &[(&syn::Ident, &syn::Type)],
) -> TokenStream {
    let name = ident.unraw().to_string();
    let types = fields.iter().map(|(_, ty)| ty);
    let tuple = syn::Ident::new(if fields.is_empty() { "_" } else { "fields" }, Span::mixed_site());
    let inits = fields.iter().enumerate().map(|(i, (ident, _))| {
        let index = syn::Index::from(i);
        quote!(#ident: #tuple.#index)
    });
    quote! {
        #(#cfgs)*
        impl ::rxferrix::__private::Named for #ident {
            const NAME: &'static ::core::primitive::str = #name;
            const FIELDS: &'static [&'static ::core::primitive::str] = &[#(#names),*];
        }

        #(#cfgs)*
        #[automatically_derived]
        #[allow(deprecated)]
        impl<'de> ::rxferrix::__private::serde::Deserialize<'de> for #ident {
            fn deserialize<__D: ::rxferrix::__private::serde::Deserializer<'de>>(
                deserializer: __D,
            ) -> ::core::result::Result<Self, __D::Error> {
                ::rxferrix::__private::deserialize_fields::<Self, (#(#types,)*), __D>(deserializer)
                    .map(|#tuple| Self { #(#inits),* })
            }
        }
    }
}

/// [`deserialize_impl`] for a struct decoded with camelCase names, or `None` when it needs the derive.
pub fn plain_struct(strukt: &syn::ItemStruct) -> Option<TokenStream> {
    let syn::Fields::Named(named) = &strukt.fields else { return None };
    let attrs = strukt.attrs.iter().chain(named.named.iter().flat_map(|f| &f.attrs));
    // `#[cfg]` on the struct itself goes on the impl too.
    let container_cfgs: Vec<_> = strukt.attrs.iter().filter(|a| is_cfg(a)).cloned().collect();
    let needs = attrs.filter(|a| needs_derive(a)).count() > container_cfgs.len();
    let generic = !strukt.generics.params.is_empty() || strukt.generics.where_clause.is_some();
    if needs || generic || named.named.len() > MAX_FIELDS {
        return None;
    }
    let fields: Vec<_> = named.named.iter().map(|f| (f.ident.as_ref().expect("a named field"), &f.ty)).collect();
    let names: Vec<_> = fields.iter().map(|(ident, _)| camel_case(&ident.unraw().to_string())).collect();
    Some(deserialize_impl(&container_cfgs, &strukt.ident, &names, &fields))
}
