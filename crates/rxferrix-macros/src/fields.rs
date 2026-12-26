//! `Serialize`, `Deserialize` and `TS` impls that only name a type's fields or variants and leave the decoding to
//! `__private::deserialize_fields` and `deserialize_unit_enum`, instead of `#[derive(Deserialize)]`: the derive's output
//! is most of the code of such a type, and what it takes rustc to compile adds up to gigabytes in an app with hundreds
//! of them.

use proc_macro2::{Span, TokenStream};
use quote::{ToTokens, quote, quote_spanned};
use syn::Token;
use syn::ext::IdentExt;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;

use crate::shape::RenameAll;
use crate::util::{AttrItem, attr_items, is_cfg};

/// The most fields `__private::Fields` and `TsFields` are implemented for.
pub const MAX_FIELDS: usize = 64;

/// What a field is when the JSON leaves it out.
pub enum DefaultTo {
    /// Its type decides: `None` for an `Option`, an error for others.
    Nothing,
    /// `#[serde(default)]`.
    Default,
    /// `#[serde(default = "..")]`.
    Call(syn::ExprPath),
    /// The field of the struct's own default: `#[serde(default)]` on the struct.
    OfStruct,
}

/// How a struct's field is decoded.
pub struct Field<'a> {
    pub ident: &'a syn::Ident,
    pub ty: &'a syn::Type,
    pub json: String,
    pub default: DefaultTo,
    /// `#[serde(skip_serializing_if = "..")]`.
    pub skip_if: Option<syn::ExprPath>,
    /// The doc comment's lines and whether the field may be missing in TypeScript, or `None` when a `#[ts]` attribute
    /// changes more than that.
    pub ts: Option<(Vec<syn::Expr>, bool)>,
}

impl<'a> Field<'a> {
    /// `None` when an attribute changes how the field is decoded in a way that only the derive implements.
    pub fn read(ident: &'a syn::Ident, ty: &'a syn::Type, attrs: &[syn::Attribute], json: String) -> Option<Field<'a>> {
        let mut field = Field { ident, ty, json, default: DefaultTo::Nothing, skip_if: None, ts: None };
        let mut seen = Vec::new();
        for attr in attrs {
            if is_cfg(attr) || attr.path().is_ident("cfg_attr") {
                return None;
            }
            if !attr.path().is_ident("serde") {
                continue;
            }
            for item in attr_items(attr)? {
                if is_repeated(&item, &mut seen)? {
                    return None;
                }
                match item.key()?.to_string().as_str() {
                    "default" if item.is_flag() => field.default = DefaultTo::Default,
                    "default" => field.default = DefaultTo::Call(item.str_value()?.parse().ok()?),
                    // Another name for reading than for writing isn't a string here.
                    "rename" => field.json = item.str_value()?.value(),
                    "skip_serializing_if" => field.skip_if = Some(item.str_value()?.parse().ok()?),
                    _ => return None,
                }
            }
        }
        let has_default = !matches!(field.default, DefaultTo::Nothing);
        // ts-rs makes a field optional that serde may leave out and can do without.
        field.ts =
            ts_optional(attrs).map(|optional| (docs(attrs), optional || (field.skip_if.is_some() && has_default)));
        Some(field)
    }
}

/// Whether `#[ts(optional = nullable)]` is among a field's attributes, or `None` if there is another `#[ts]` one.
fn ts_optional(attrs: &[syn::Attribute]) -> Option<bool> {
    let mut optional = false;
    for attr in attrs.iter().filter(|a| a.path().is_ident("ts")) {
        for item in attr_items(attr)? {
            if item.tokens.to_string() != "optional = nullable" {
                return None;
            }
            optional = true;
        }
    }
    Some(optional)
}

/// Whether a type, field or variant has this `#[serde]` setting twice, which is an error of the derive's.
fn is_repeated(item: &AttrItem, seen: &mut Vec<String>) -> Option<bool> {
    let key = item.key()?.to_string();
    let repeated = seen.contains(&key);
    seen.push(key);
    Some(repeated)
}

/// The lines of a doc comment.
fn docs(attrs: &[syn::Attribute]) -> Vec<syn::Expr> {
    let docs = attrs.iter().filter(|a| a.path().is_ident("doc"));
    docs.filter_map(|a| a.meta.require_name_value().ok().map(|doc| doc.value.clone())).collect()
}

/// The impls written instead of the derives of a type.
#[derive(Default)]
pub struct Impls {
    pub serialize: Option<TokenStream>,
    pub deserialize: Option<TokenStream>,
    pub ts: Option<TokenStream>,
}

impl Impls {
    /// The derives still needed, for `#[derive(..)]`, and the `#[ts]` attribute with `rename_all` if `TS` is one.
    pub fn derives(&self, rename_all: TokenStream) -> (TokenStream, TokenStream) {
        let serialize = self.serialize.is_none().then(|| quote!(::rxferrix::__private::serde::Serialize,));
        let deserialize = self.deserialize.is_none().then(|| quote!(::rxferrix::__private::serde::Deserialize,));
        let ts = self.ts.is_none().then(|| quote!(::rxferrix::__private::ts_rs::TS,));
        let ts_attr = ts.is_some().then(|| quote!(#[ts(crate = "::rxferrix::__private::ts_rs" #rename_all)]));
        (quote!(#serialize #deserialize #ts), quote!(#ts_attr))
    }

    /// Removes the attributes that no derive declares anymore.
    pub fn strip_attrs(&self, item: &mut syn::Item) {
        let strip = |attrs: &mut Vec<syn::Attribute>| {
            attrs.retain(|a| {
                !(self.ts.is_some() && a.path().is_ident("ts")
                    || self.serialize.is_some() && a.path().is_ident("serde"))
            })
        };
        match item {
            syn::Item::Struct(s) => {
                strip(&mut s.attrs);
                s.fields.iter_mut().for_each(|f| strip(&mut f.attrs));
            }
            syn::Item::Enum(e) => {
                strip(&mut e.attrs);
                e.variants.iter_mut().for_each(|v| strip(&mut v.attrs));
            }
            _ => {}
        }
    }
}

/// The `TS` impl of the type `ident`, as `#[derive(TS)]` writes it for a type without generics.
fn ts_impl(
    Container { cfgs, docs, .. }: &Container,
    ident: &syn::Ident,
    is_enum: bool,
    inline: TokenStream,
    visit_dependencies: Option<TokenStream>,
) -> TokenStream {
    let name = ident.unraw().to_string();
    let docs = (!docs.is_empty()).then(|| {
        quote! {
            fn docs() -> ::core::option::Option<::std::string::String> {
                ::rxferrix::__private::ts_docs(&[#(#docs),*])
            }
        }
    });
    let flattened = match is_enum {
        true => quote!(::std::format!("({})", <Self as ::rxferrix::__private::ts_rs::TS>::inline(cfg))),
        false => quote!(<Self as ::rxferrix::__private::ts_rs::TS>::inline(cfg)),
    };
    let decl = quote!(::rxferrix::__private::ts_decl(#name, <Self as ::rxferrix::__private::ts_rs::TS>::inline(cfg)));
    quote! {
        #(#cfgs)*
        #[automatically_derived]
        #[allow(deprecated)]
        impl ::rxferrix::__private::ts_rs::TS for #ident {
            type WithoutGenerics = Self;
            type OptionInnerType = Self;
            const IS_ENUM: ::core::primitive::bool = #is_enum;
            #docs
            fn name(_: &::rxferrix::__private::ts_rs::Config) -> ::std::string::String {
                ::std::string::String::from(#name)
            }
            fn decl(cfg: &::rxferrix::__private::ts_rs::Config) -> ::std::string::String {
                #decl
            }
            fn decl_concrete(cfg: &::rxferrix::__private::ts_rs::Config) -> ::std::string::String {
                #decl
            }
            fn inline(cfg: &::rxferrix::__private::ts_rs::Config) -> ::std::string::String {
                #inline
            }
            fn inline_flattened(cfg: &::rxferrix::__private::ts_rs::Config) -> ::std::string::String {
                #flattened
            }
            #visit_dependencies
            fn output_path() -> ::core::option::Option<::std::path::PathBuf> {
                ::rxferrix::__private::ts_path(#name)
            }
        }
    }
}

/// The `TS` impl of a struct with these fields, or `None` when it needs the derive.
fn struct_ts(container: &Container, ident: &syn::Ident, fields: &[Field]) -> Option<TokenStream> {
    if !container.ts || fields.is_empty() {
        return None;
    }
    let types = fields.iter().map(|f| f.ty);
    let types = quote!((#(#types,)*));
    let rows = fields.iter().map(|Field { json, ts, .. }| {
        let (docs, optional) = ts.as_ref()?;
        Some(quote!((#json, #optional, &[#(#docs),*])))
    });
    let rows = rows.collect::<Option<Vec<_>>>()?;
    let inline = quote!(::rxferrix::__private::ts_struct::<#types>(cfg, &[#(#rows),*]));
    let visit = quote! {
        fn visit_dependencies(visitor: &mut impl ::rxferrix::__private::ts_rs::TypeVisitor) {
            <#types as ::rxferrix::__private::TsTypes>::visit(visitor)
        }
    };
    Some(ts_impl(container, ident, false, inline, Some(visit)))
}

/// The `Serialize` impl of the struct `ident` with these fields, which has a `Named` impl.
pub fn serialize_impl(cfgs: &[syn::Attribute], ident: &syn::Ident, fields: &[Field]) -> TokenStream {
    let values = fields.iter().map(|Field { ident, ty, skip_if, .. }| {
        // Located at the type, so that a missing `Serialize` is reported there.
        let span = Span::call_site().located_at(ty.span());
        match skip_if {
            None => quote_spanned!(span=> &self.#ident),
            Some(skip) => quote_spanned!(span=> ::rxferrix::__private::Unless(&self.#ident, #skip(&self.#ident))),
        }
    });
    // Hygienic: a `skip_serializing_if` function may have the same name.
    let serializer = syn::Ident::new("serializer", Span::mixed_site());
    quote! {
        #(#cfgs)*
        #[automatically_derived]
        #[allow(deprecated)]
        impl ::rxferrix::__private::serde::Serialize for #ident {
            fn serialize<__S: ::rxferrix::__private::serde::Serializer>(
                &self,
                #serializer: __S,
            ) -> ::core::result::Result<__S::Ok, __S::Error> {
                ::rxferrix::__private::serialize_fields(self, #serializer, (#(#values,)*))
            }
        }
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
        DefaultTo::Nothing => quote!(#ty),
        DefaultTo::Default => quote!(::rxferrix::__private::OrDefault<#ty>),
        DefaultTo::Call(_) | DefaultTo::OfStruct => quote!(::rxferrix::__private::OrElse<#ty>),
    });
    let tuple = syn::Ident::new(if fields.is_empty() { "_" } else { "fields" }, Span::mixed_site());
    let default_var = syn::Ident::new("default", Span::mixed_site());
    let inits = fields.iter().enumerate().map(|(i, Field { ident, default, .. })| {
        let index = syn::Index::from(i);
        match default {
            DefaultTo::Nothing => quote!(#ident: #tuple.#index),
            DefaultTo::Default => quote!(#ident: #tuple.#index.0),
            DefaultTo::Call(path) => quote!(#ident: #tuple.#index.0.unwrap_or_else(#path)),
            DefaultTo::OfStruct => quote!(#ident: #tuple.#index.0.unwrap_or(#default_var.#ident)),
        }
    });
    let body = if fields.iter().any(|f| matches!(f.default, DefaultTo::OfStruct)) {
        // Only once the fields are read, as the derive does: it may have side effects.
        quote!({
            let #default_var = <Self as ::core::default::Default>::default();
            Self { #(#inits),* }
        })
    } else {
        quote!(Self { #(#inits),* })
    };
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
                    .map(|#tuple| #body)
            }
        }
    })
}

/// What the attributes of a type say.
struct Container {
    /// `#[cfg]` on the type itself goes on the impls too.
    cfgs: Vec<syn::Attribute>,
    docs: Vec<syn::Expr>,
    rule: RenameAll,
    /// `#[serde(default)]`.
    default: bool,
    /// There is no `#[ts]` attribute that only the derive implements.
    ts: bool,
    /// Every other derive is one of the standard library's: none reads `#[serde]` attributes.
    std_derives: bool,
}

/// Whether the compiler knows the attribute. Another one is a macro that runs after ours and may expect the derives and
/// the `#[serde]` attributes, as `#[serde_as]` does.
fn is_built_in(attr: &syn::Attribute) -> bool {
    const KNOWN: &[&str] = &[
        "allow",
        "cfg",
        "cold",
        "deny",
        "deprecated",
        "derive",
        "doc",
        "expect",
        "forbid",
        "must_use",
        "non_exhaustive",
        "repr",
        "serde",
        "ts",
        "warn",
    ];
    const TOOLS: &[&str] = &["clippy", "diagnostic", "rustfmt"];
    let path = attr.path();
    match path.get_ident() {
        Some(ident) => KNOWN.iter().any(|k| ident == k),
        None => path.segments.first().is_some_and(|s| TOOLS.iter().any(|t| s.ident == t)),
    }
}

fn std_derives(attrs: &[syn::Attribute]) -> bool {
    const STD: &[&str] = &["Clone", "Copy", "Debug", "Default", "Eq", "Hash", "Ord", "PartialEq", "PartialOrd"];
    attrs.iter().filter(|a| a.path().is_ident("derive")).all(|a| {
        a.parse_args_with(Punctuated::<syn::Path, Token![,]>::parse_terminated).is_ok_and(|paths| {
            paths.iter().all(|p| p.segments.last().is_some_and(|s| STD.iter().any(|d| s.ident == d)))
        })
    })
}

impl Container {
    /// Whether nothing is left that needs serde's attributes, which its derives declare. ts-rs reads them too.
    fn keeps_no_derive(&self, ts: &Option<TokenStream>) -> bool {
        ts.is_some() && self.std_derives
    }
}

/// `None` when a type has generics or an attribute that only the derives implement. The rule is camelCase without a
/// `rename_all`.
fn container(attrs: &[syn::Attribute], generics: &syn::Generics) -> Option<Container> {
    if !generics.params.is_empty() || generics.where_clause.is_some() {
        return None;
    }
    let (mut rule, mut ts_rule) = (None, None);
    let mut ts = true;
    let mut default = false;
    let mut seen = Vec::new();
    for attr in attrs {
        // The derive copies the fields of a packed struct, which can't be borrowed.
        let packed = attr.path().is_ident("repr") && attr.to_token_stream().to_string().contains("packed");
        if packed || !is_built_in(attr) {
            return None;
        }
        let rename_all = |item: &AttrItem| match item.key()?.to_string().as_str() {
            "rename_all" => RenameAll::parse(&item.str_value()?.value()),
            _ => None,
        };
        if attr.path().is_ident("serde") {
            for item in attr_items(attr)? {
                if is_repeated(&item, &mut seen)? {
                    return None;
                }
                match item.key()?.to_string().as_str() {
                    "default" if item.is_flag() => default = true,
                    _ => rule = Some(rename_all(&item)?),
                }
            }
        } else if attr.path().is_ident("ts") {
            for item in attr_items(attr)? {
                ts_rule = rename_all(&item);
                ts &= ts_rule.is_some();
            }
        }
    }
    let rule = rule.unwrap_or(RenameAll::Camel);
    let cfgs = attrs.iter().filter(|a| is_cfg(a)).cloned().collect();
    Some(Container {
        cfgs,
        docs: docs(attrs),
        rule,
        default,
        ts: ts && ts_rule.is_none_or(|r| r == rule),
        std_derives: std_derives(attrs),
    })
}

/// The impls for a type; the default if it needs the derives.
pub fn impls(item: &syn::Item) -> Impls {
    match item {
        syn::Item::Struct(s) => struct_impls(s),
        syn::Item::Enum(e) => unit_enum_impls(e),
        _ => None,
    }
    .unwrap_or_default()
}

fn struct_impls(strukt: &syn::ItemStruct) -> Option<Impls> {
    let syn::Fields::Named(named) = &strukt.fields else { return None };
    let container = container(&strukt.attrs, &strukt.generics)?;
    let fields = named.named.iter().map(|f| {
        let ident = f.ident.as_ref().expect("a named field");
        Field::read(ident, &f.ty, &f.attrs, container.rule.field(&ident.unraw().to_string()))
    });
    let mut fields = fields.collect::<Option<Vec<_>>>()?;
    for field in fields.iter_mut().filter(|f| container.default && matches!(f.default, DefaultTo::Nothing)) {
        field.default = DefaultTo::OfStruct;
    }
    let deserialize = deserialize_impl(&container.cfgs, &strukt.ident, &fields)?;
    let ts = struct_ts(&container, &strukt.ident, &fields);
    let serialize = container.keeps_no_derive(&ts).then(|| serialize_impl(&container.cfgs, &strukt.ident, &fields));
    Some(Impls { serialize, deserialize: Some(deserialize), ts })
}

/// For an enum whose variants are all units.
fn unit_enum_impls(item: &syn::ItemEnum) -> Option<Impls> {
    let container = container(&item.attrs, &item.generics).filter(|c| !c.default)?;
    let Container { cfgs, rule, .. } = &container;
    let mut names = Vec::new();
    for variant in &item.variants {
        let syn::Fields::Unit = variant.fields else { return None };
        let mut name = rule.variant(&variant.ident.unraw().to_string());
        let mut seen = Vec::new();
        for attr in &variant.attrs {
            if is_cfg(attr) || attr.path().is_ident("cfg_attr") {
                return None;
            }
            if attr.path().is_ident("serde") {
                for item in attr_items(attr)? {
                    if is_repeated(&item, &mut seen)? {
                        return None;
                    }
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
    let plain_ts = container.ts && !item.variants.iter().flat_map(|v| &v.attrs).any(|a| a.path().is_ident("ts"));
    let ts = plain_ts
        .then(|| ts_impl(&container, ident, true, quote!(::rxferrix::__private::ts_literals(&[#(#names),*])), None));
    let deserialize = quote! {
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
    };
    let indexes = item.variants.iter().enumerate().map(|(i, variant)| {
        let (i, ident) = (i as u32, &variant.ident);
        quote!(Self::#ident => #i,)
    });
    let serialize = quote! {
        #(#cfgs)*
        #[automatically_derived]
        #[allow(deprecated)]
        impl ::rxferrix::__private::serde::Serialize for #ident {
            fn serialize<__S: ::rxferrix::__private::serde::Serializer>(
                &self,
                serializer: __S,
            ) -> ::core::result::Result<__S::Ok, __S::Error> {
                let index = match self { #(#indexes)* };
                ::rxferrix::__private::serialize_unit_enum(serializer, #name, &[#(#names),*], index)
            }
        }
    };
    Some(Impls { serialize: container.keeps_no_derive(&ts).then_some(serialize), deserialize: Some(deserialize), ts })
}
