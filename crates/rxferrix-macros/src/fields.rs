//! `Deserialize` impls that only name a type's fields or variants and leave the decoding to
//! `__private::deserialize_fields` and `deserialize_unit_enum`, instead of `#[derive(Deserialize)]`: the derive's output
//! is most of the code of such a type, and what it takes rustc to compile adds up to gigabytes in an app with hundreds
//! of them.

use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::ext::IdentExt;

use crate::shape::RenameAll;
use crate::util::{attr_items, is_cfg};

/// The most fields `__private::Fields` and `TsFields` are implemented for.
pub const MAX_FIELDS: usize = 32;

/// How a struct's field is decoded.
pub struct Field<'a> {
    pub ident: &'a syn::Ident,
    pub ty: &'a syn::Type,
    pub json: String,
    /// `#[serde(default)]`.
    pub default: bool,
}

impl<'a> Field<'a> {
    /// `None` when an attribute changes how the field is decoded in a way that only the derive implements.
    pub fn read(ident: &'a syn::Ident, ty: &'a syn::Type, attrs: &[syn::Attribute], json: String) -> Option<Field<'a>> {
        let mut field = Field { ident, ty, json, default: false };
        for attr in attrs {
            if is_cfg(attr) || attr.path().is_ident("cfg_attr") {
                return None;
            }
            if !attr.path().is_ident("serde") {
                continue;
            }
            for item in attr_items(attr)? {
                match item.key()?.to_string().as_str() {
                    "default" if item.is_flag() => field.default = true,
                    // Another name for reading than for writing isn't a string here.
                    "rename" => field.json = item.str_value()?.value(),
                    "skip_serializing_if" => {}
                    _ => return None,
                }
            }
        }
        Some(field)
    }
}

/// The `Deserialize` impl of the struct `ident` with these fields, or `None` when there are too many.
pub fn deserialize_impl(cfgs: &[syn::Attribute], ident: &syn::Ident, fields: &[Field]) -> Option<TokenStream> {
    if fields.len() > MAX_FIELDS {
        return None;
    }
    let name = ident.unraw().to_string();
    let names = fields.iter().map(|f| &f.json);
    let types = fields.iter().map(|Field { ty, default, .. }| match default {
        true => quote!(::rxferrix::__private::OrDefault<#ty>),
        false => quote!(#ty),
    });
    let tuple = syn::Ident::new(if fields.is_empty() { "_" } else { "fields" }, Span::mixed_site());
    let inits = fields.iter().enumerate().map(|(i, Field { ident, default, .. })| {
        let index = syn::Index::from(i);
        let inner = default.then(|| quote!(.0));
        quote!(#ident: #tuple.#index #inner)
    });
    Some(quote! {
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
    })
}

/// The `#[cfg]`s and the `rename_all` rule of a type (camelCase without one), or `None` when it has generics or an
/// attribute that only the derive implements.
fn container(attrs: &[syn::Attribute], generics: &syn::Generics) -> Option<(Vec<syn::Attribute>, RenameAll)> {
    if !generics.params.is_empty() || generics.where_clause.is_some() {
        return None;
    }
    let mut rule = RenameAll::Camel;
    for attr in attrs {
        if attr.path().is_ident("cfg_attr") {
            return None;
        }
        if attr.path().is_ident("serde") {
            for item in attr_items(attr)? {
                match item.key()?.to_string().as_str() {
                    "rename_all" => rule = RenameAll::parse(&item.str_value()?.value())?,
                    _ => return None,
                }
            }
        }
    }
    // `#[cfg]` on the type itself goes on the impl too.
    Some((attrs.iter().filter(|a| is_cfg(a)).cloned().collect(), rule))
}

/// The impl for a struct with named fields, or `None` when it needs the derive.
pub fn plain_struct(strukt: &syn::ItemStruct) -> Option<TokenStream> {
    let syn::Fields::Named(named) = &strukt.fields else { return None };
    let (cfgs, rule) = container(&strukt.attrs, &strukt.generics)?;
    let fields = named.named.iter().map(|f| {
        let ident = f.ident.as_ref().expect("a named field");
        Field::read(ident, &f.ty, &f.attrs, rule.field(&ident.unraw().to_string()))
    });
    deserialize_impl(&cfgs, &strukt.ident, &fields.collect::<Option<Vec<_>>>()?)
}

/// The impl for an enum whose variants are all units, or `None` when it needs the derive.
pub fn unit_enum(item: &syn::ItemEnum) -> Option<TokenStream> {
    let (cfgs, rule) = container(&item.attrs, &item.generics)?;
    let mut names = Vec::new();
    for variant in &item.variants {
        let syn::Fields::Unit = variant.fields else { return None };
        let mut name = rule.variant(&variant.ident.unraw().to_string());
        for attr in &variant.attrs {
            if is_cfg(attr) || attr.path().is_ident("cfg_attr") {
                return None;
            }
            if attr.path().is_ident("serde") {
                for item in attr_items(attr)? {
                    match item.key()?.to_string().as_str() {
                        "rename" => name = item.str_value()?.value(),
                        _ => return None,
                    }
                }
            }
        }
        names.push(name);
    }
    let (last, others) = item.variants.len().checked_sub(1).map(|last| (&item.variants[last], last))?;
    let arms = item.variants.iter().take(others).enumerate().map(|(i, variant)| {
        let ident = &variant.ident;
        quote!(#i => Self::#ident,)
    });
    let (ident, last, name) = (&item.ident, &last.ident, item.ident.unraw().to_string());
    Some(quote! {
        #(#cfgs)*
        #[automatically_derived]
        #[allow(deprecated)]
        impl<'de> ::rxferrix::__private::serde::Deserialize<'de> for #ident {
            fn deserialize<__D: ::rxferrix::__private::serde::Deserializer<'de>>(
                deserializer: __D,
            ) -> ::core::result::Result<Self, __D::Error> {
                ::rxferrix::__private::deserialize_unit_enum(#name, &[#(#names),*], deserializer).map(|variant| {
                    match variant {
                        #(#arms)*
                        _ => Self::#last,
                    }
                })
            }
        }
    })
}
