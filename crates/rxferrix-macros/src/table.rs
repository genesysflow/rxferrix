//! `#[table]` (CONTRACT.md §3.1).

use std::collections::{HashMap, HashSet};

use heck::ToSnakeCase;
use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote, quote_spanned};
use syn::ext::IdentExt;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{Token, bracketed};

use crate::search::{Kind, MAX_FILTER_FIELDS, SpecialIndexSpec, TypeShape, type_shape};
use crate::util::{Errors, attr_items, camel_case, is_cfg, rebuild_attr};

/// Derives `#[table]` adds itself; users must not derive them again.
const ADDED_DERIVES: &[&str] = &["Serialize", "Deserialize", "TS", "Clone", "Debug"];
/// Index names reserved for the built-in indexes.
const RESERVED_INDEXES: &[&str] = &["by_id", "by_creation_time"];
/// Associated consts generated for system fields / built-in indexes; user fields and indexes must not reuse them.
const RESERVED_ITEMS: &[&str] = &["_id", "_creation_time", "by_creation_time", "by_id"];

/// `name = "..."` in `#[table(...)]`.
struct TableArgs {
    name: Option<syn::LitStr>,
}

/// True while expanding inside the `rxferrix` crate itself, which may define `_`-prefixed system tables.
/// Cargo sets `CARGO_CRATE_NAME` for every rustc invocation, so proc macros can read it.
fn is_rxferrix_crate() -> bool {
    std::env::var("CARGO_CRATE_NAME").is_ok_and(|name| name == "rxferrix")
}

fn parse_table_args(attr: TokenStream) -> syn::Result<TableArgs> {
    let mut args = TableArgs { name: None };
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("name") {
            if args.name.is_some() {
                return Err(meta.error("duplicate `name` argument"));
            }
            let lit: syn::LitStr = meta.value()?.parse()?;
            if lit.value().is_empty() {
                return Err(syn::Error::new(lit.span(), "table name cannot be empty"));
            }
            if lit.value().starts_with('_') && !is_rxferrix_crate() {
                return Err(syn::Error::new(
                    lit.span(),
                    "table names starting with `_` are reserved for rxferrix's built-in system tables",
                ));
            }
            args.name = Some(lit);
            Ok(())
        } else {
            Err(meta.error("unknown #[table] argument; expected `name = \"...\"`"))
        }
    });
    syn::parse::Parser::parse2(parser, attr)?;
    Ok(args)
}

/// One `name = [field, ...]` entry of an `#[index(...)]` attribute.
struct IndexSpec {
    name: syn::Ident,
    fields: Vec<syn::Ident>,
    bracket_span: Span,
}

impl Parse for IndexSpec {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let name: syn::Ident = input.parse()?;
        input.parse::<Token![=]>()?;
        let content;
        let bracket = bracketed!(content in input);
        let fields = Punctuated::<syn::Ident, Token![,]>::parse_terminated(&content)?;
        Ok(IndexSpec { name, fields: fields.into_iter().collect(), bracket_span: bracket.span.join() })
    }
}

struct IndexAttr(Vec<IndexSpec>);

impl Parse for IndexAttr {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        if input.is_empty() {
            return Err(input.error("expected `#[index(name = [field, ...])]`"));
        }
        let specs = Punctuated::<IndexSpec, Token![,]>::parse_terminated(input)?;
        Ok(IndexAttr(specs.into_iter().collect()))
    }
}

struct FieldInfo<'a> {
    ident: &'a syn::Ident,
    ty: &'a syn::Type,
    json_name: String,
    /// `#[serde(with = "module")]` / `serialize_with = "path"`: how the struct serializes the field.
    serialize_with: Option<syn::ExprPath>,
    /// Has `#[cfg_attr(.., serde(..))]`: whether it applies (and how the field is stored) isn't known here.
    serde_in_cfg_attr: bool,
    /// Not under its own key in the stored JSON (`#[serde(skip)]`, `skip_serializing` or `flatten`): no index can
    /// read it.
    unstored: Option<&'static str>,
}

/// The error for an index, search or vector index or aggregate over a field that isn't stored under its own key.
fn unstored_field_error(errors: &mut Errors, field: &syn::Ident, info: &FieldInfo, what: &str) {
    if let Some(attr) = info.unstored {
        errors.error(
            field,
            format_args!(
                "field `{}` can't be used in {what}: with #[serde({attr})] it isn't stored under its own key",
                field.unraw()
            ),
        );
    }
}

pub fn expand_table(attr: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let args = parse_table_args(attr);
    let item: syn::Item = syn::parse2(item)?;
    let mut strukt = match item {
        syn::Item::Struct(s) => s,
        syn::Item::Enum(e) => {
            return Err(syn::Error::new(
                e.enum_token.span,
                "#[table] can only be used on a struct with named fields, not an enum",
            ));
        }
        syn::Item::Union(u) => {
            return Err(syn::Error::new(
                u.union_token.span,
                "#[table] can only be used on a struct with named fields, not a union",
            ));
        }
        other => {
            return Err(syn::Error::new_spanned(other, "#[table] can only be used on a struct with named fields"));
        }
    };
    let mut errors = Errors::default();
    let args = match args {
        Ok(a) => a,
        Err(e) => {
            errors.push(e);
            TableArgs { name: None }
        }
    };

    if !strukt.generics.params.is_empty() || strukt.generics.where_clause.is_some() {
        errors.error(&strukt.generics, "#[table] structs cannot be generic");
    }
    crate::util::mark_skipped_options_optional(&mut strukt.fields);
    let named = match &strukt.fields {
        syn::Fields::Named(n) => Some(n),
        syn::Fields::Unnamed(u) => {
            errors.error(u, "#[table] requires a struct with named fields, not a tuple struct");
            None
        }
        syn::Fields::Unit => {
            errors.error_at(strukt.ident.span(), "#[table] requires a struct with named fields, not a unit struct");
            None
        }
    };

    // --- struct-level attributes: consume #[index], check derives / serde / ts, keep the rest.
    let mut kept_attrs = Vec::new();
    let mut index_specs = Vec::new();
    let mut special_specs: Vec<SpecialIndexSpec> = Vec::new();
    let mut aggregate_specs: Vec<crate::aggregate::AggregateSpec> = Vec::new();
    for attr in std::mem::take(&mut strukt.attrs) {
        let path = attr.path();
        if path.is_ident("index") {
            match attr.parse_args::<IndexAttr>() {
                Ok(IndexAttr(specs)) => index_specs.extend(specs),
                Err(e) => errors.push(e),
            }
        } else if path.is_ident("search_index") || path.is_ident("vector_index") {
            let kind = if path.is_ident("search_index") { Kind::Search } else { Kind::Vector };
            match SpecialIndexSpec::parse(kind, &attr) {
                Ok(mut spec) => {
                    for e in spec.errors.drain(..) {
                        errors.push(e);
                    }
                    special_specs.push(spec);
                }
                Err(e) => errors.push(e),
            }
        } else if path.is_ident("aggregate") {
            match crate::aggregate::AggregateSpec::parse(&attr) {
                Ok(mut spec) => {
                    for e in spec.errors.drain(..) {
                        errors.push(e);
                    }
                    aggregate_specs.push(spec);
                }
                Err(e) => errors.push(e),
            }
        } else if path.is_ident("table") {
            errors.error(&attr, "duplicate #[table] attribute");
        } else if path.is_ident("derive") {
            match attr.parse_args_with(Punctuated::<syn::Path, Token![,]>::parse_terminated) {
                Ok(paths) => {
                    for p in &paths {
                        let last = p.segments.last().map(|s| s.ident.to_string()).unwrap_or_default();
                        if ADDED_DERIVES.contains(&last.as_str()) {
                            errors.error(
                                p,
                                format_args!("#[table] already derives `{last}`; remove it from this #[derive]"),
                            );
                        }
                    }
                }
                Err(e) => errors.push(e),
            }
            kept_attrs.push(attr);
        } else if path.is_ident("serde") || path.is_ident("ts") {
            let which = if path.is_ident("serde") { "serde" } else { "ts" };
            let Some(items) = attr_items(&attr) else {
                kept_attrs.push(attr);
                continue;
            };
            let mut kept_items = Vec::new();
            for item in items {
                match item.key().map(|k| k.to_string()).as_deref() {
                    Some("rename_all") => match item.str_value() {
                        // Already what #[table] sets: drop it to avoid a duplicate-attribute error.
                        Some(v) if v.value() == "camelCase" => {}
                        _ => errors.error(
                            &item.tokens,
                            format_args!("#[table] sets `#[{which}(rename_all = \"camelCase\")]`; other `rename_all` rules are not supported (use per-field `#[serde(rename = \"...\")]`)"),
                        ),
                    },
                    Some("crate") => errors.error(&item.tokens, format_args!("#[table] sets `#[{which}(crate = ...)]` itself; remove this")),
                    _ => kept_items.push(item),
                }
            }
            kept_attrs.extend(rebuild_attr(&attr, &kept_items));
        } else {
            kept_attrs.push(attr);
        }
    }
    strukt.attrs = kept_attrs;

    // --- fields
    let mut fields = Vec::new();
    if let Some(named) = named {
        for f in &named.named {
            let ident = f.ident.as_ref().expect("named field");
            let mut json_name = camel_case(&ident.unraw().to_string());
            let mut unstored = None;
            let mut serialize_with = None;
            for attr in f.attrs.iter().filter(|a| a.path().is_ident("serde")) {
                for item in attr_items(attr).unwrap_or_default() {
                    match item.key().map(|k| k.to_string()).as_deref() {
                        Some("skip") => unstored = Some("skip"),
                        Some("skip_serializing") => unstored = Some("skip_serializing"),
                        Some("flatten") => unstored = Some("flatten"),
                        // Parsed as serde does (an expression path, so `<Codec as Encode>::serialize` works too).
                        // A string that isn't one is left alone: serde's own error says what is wrong.
                        Some(key @ ("with" | "serialize_with")) => {
                            if let Some(mut path) = item.str_value().and_then(|v| v.parse::<syn::ExprPath>().ok()) {
                                if key == "with" {
                                    path.path.segments.push(syn::parse_quote!(serialize));
                                }
                                serialize_with = Some(path);
                            }
                        }
                        _ => {}
                    }
                    if item.key().is_some_and(|k| k == "rename") {
                        match item.str_value() {
                            Some(v) => json_name = v.value(),
                            None => errors.error(
                                &item.tokens,
                                "#[table] only supports the `rename = \"...\"` form of #[serde(rename)]",
                            ),
                        }
                    }
                }
            }
            let rust_name = ident.unraw().to_string();
            if RESERVED_ITEMS.contains(&rust_name.as_str()) {
                errors.error(ident, format_args!("`{rust_name}` is reserved for a system field or built-in index"));
            }
            if json_name.starts_with('_') {
                errors.error(
                    ident,
                    format_args!(
                        "JSON field name `{json_name}` is reserved: names starting with `_` are system fields"
                    ),
                );
            }
            // `serde` anywhere in a `cfg_attr`, nested ones included (`cfg_attr(a, cfg_attr(b, serde(..)))`).
            fn names_serde(tokens: proc_macro2::TokenStream) -> bool {
                tokens.into_iter().any(|t| match t {
                    proc_macro2::TokenTree::Ident(i) => i == "serde",
                    proc_macro2::TokenTree::Group(g) => names_serde(g.stream()),
                    _ => false,
                })
            }
            let serde_in_cfg_attr = f.attrs.iter().filter(|a| a.path().is_ident("cfg_attr")).any(|a| {
                let Ok(list) = a.meta.require_list() else { return false };
                names_serde(list.tokens.clone())
            });
            fields.push(FieldInfo { ident, ty: &f.ty, json_name, serialize_with, serde_in_cfg_attr, unstored });
        }
    }
    let mut seen_json = HashMap::new();
    for f in &fields {
        if let Some(prev) = seen_json.insert(f.json_name.clone(), f.ident) {
            errors.error(
                f.ident,
                format_args!("fields `{}` and `{}` both serialize as `{}`", prev.unraw(), f.ident.unraw(), f.json_name),
            );
        }
    }
    let field_by_name: HashMap<String, &FieldInfo> = fields.iter().map(|f| (f.ident.unraw().to_string(), f)).collect();

    // --- indexes
    let mut index_defs = Vec::new();
    let mut seen_index = HashSet::new();
    for spec in &index_specs {
        let name = spec.name.unraw().to_string();
        if RESERVED_INDEXES.contains(&name.as_str()) {
            errors.error(&spec.name, format_args!("index name `{name}` is reserved for a built-in index"));
        } else if !seen_index.insert(name.clone()) {
            errors.error(&spec.name, format_args!("duplicate index name `{name}`"));
        } else if field_by_name.contains_key(&name) {
            errors.error(
                &spec.name,
                format_args!("index name `{name}` conflicts with the field handle `{}::{name}`", strukt.ident),
            );
        }
        if spec.fields.is_empty() {
            errors.error_at(spec.bracket_span, "an index needs at least one field");
        }
        let mut json_fields = Vec::new();
        let mut field_types: Vec<syn::Type> = Vec::new();
        let mut custom_serialized = false;
        let mut seen_fields = HashSet::new();
        for field in &spec.fields {
            let fname = field.unraw().to_string();
            match field_by_name.get(&fname) {
                Some(info) => {
                    if !seen_fields.insert(fname.clone()) {
                        errors.error(field, format_args!("field `{fname}` appears twice in index `{name}`"));
                    }
                    unstored_field_error(&mut errors, field, info, &format!("index `{name}`"));
                    json_fields.push(info.json_name.clone());
                    field_types.push(info.ty.clone());
                    custom_serialized |= info.serialize_with.is_some() || info.serde_in_cfg_attr;
                }
                None if fname == "_id" || fname == "_creation_time" => errors.error(
                    field,
                    format_args!("system field `{fname}` cannot be listed in an index (every index implicitly ends with `_creationTime, _id`; bound `_creation_time` in the range instead)"),
                ),
                None => errors.error(field, format_args!("unknown field `{fname}` in index `{name}`; struct `{}` has no such field", strukt.ident)),
            }
        }
        // `Query::by` serializes values with their types' own `Serialize`: an index over a field stored through
        // `#[serde(with)]`, or with serde attributes in a `cfg_attr` (which may hold one), gets no key type, so `by`
        // doesn't compile on it (`with_index` uses the field's serializer).
        // `IndexPrefix` covers keys of up to 8 fields: a longer index gets no key type either.
        let key_types = (!custom_serialized && field_types.len() <= 8).then_some(field_types);
        index_defs.push((spec, name, json_fields, key_types));
    }

    // --- search and vector indexes: one namespace with the indexes above (they all become associated consts).
    let mut special_defs = Vec::new();
    for spec in &special_specs {
        let attr = spec.kind.attr();
        let name = spec.name.unraw().to_string();
        if RESERVED_INDEXES.contains(&name.as_str()) || RESERVED_ITEMS.contains(&name.as_str()) {
            errors.error(
                &spec.name,
                format_args!("index name `{name}` is reserved for a built-in index or system field"),
            );
        } else if !seen_index.insert(name.clone()) {
            errors.error(&spec.name, format_args!("duplicate index name `{name}`"));
        } else if field_by_name.contains_key(&name) {
            errors.error(
                &spec.name,
                format_args!("index name `{name}` conflicts with the field handle `{}::{name}`", strukt.ident),
            );
        }
        let lookup = |field: &syn::Ident, errors: &mut Errors, role: &str| -> Option<&FieldInfo> {
            let fname = field.unraw().to_string();
            match field_by_name.get(&fname) {
                Some(info) => {
                    unstored_field_error(errors, field, info, &format!("#[{attr}] `{name}`"));
                    Some(*info)
                }
                None if fname == "_id" || fname == "_creation_time" => {
                    errors.error(field, format_args!("system field `{fname}` cannot be used in #[{attr}]"));
                    None
                }
                None => {
                    errors.error(
                        field,
                        format_args!(
                            "unknown {role} `{fname}` in #[{attr}] `{name}`; struct `{}` has no such field",
                            strukt.ident
                        ),
                    );
                    None
                }
            }
        };
        let (field_key, role) = match spec.kind {
            Kind::Search => ("search", "search field"),
            Kind::Vector => ("field", "vector field"),
        };
        let main = match &spec.field {
            Some(f) => lookup(f, &mut errors, role),
            None => {
                errors.error_at(spec.name.span(), format_args!("#[{attr}] `{name}` needs `{field_key} = <field>`"));
                None
            }
        };
        if let (Some(info), Some(f)) = (main, &spec.field) {
            match (spec.kind, type_shape(info.ty)) {
                (Kind::Search, TypeShape::F32Vec | TypeShape::Other) => errors.error(
                    f,
                    format_args!(
                        "the search field of #[search_index] must be a `String` or `Option<String>`; `{}` is not",
                        f.unraw()
                    ),
                ),
                (Kind::Vector, TypeShape::Text | TypeShape::Other) => errors.error(
                    f,
                    format_args!(
                        "the field of #[vector_index] must be a `Vec<f32>` or `Option<Vec<f32>>`; `{}` is not",
                        f.unraw()
                    ),
                ),
                _ => {}
            }
        }
        if spec.kind == Kind::Vector && spec.dims.is_none() {
            errors.error_at(
                spec.name.span(),
                format_args!("#[vector_index] `{name}` needs `dims = <number of dimensions>`"),
            );
        }
        if spec.filter.len() > MAX_FILTER_FIELDS
            && let Some(span) = spec.filter_span
        {
            errors.error_at(span, format_args!("at most {MAX_FILTER_FIELDS} filter fields are supported"));
        }
        let mut filter_json = Vec::new();
        let mut seen_filter = HashSet::new();
        for f in &spec.filter {
            let fname = f.unraw().to_string();
            if !seen_filter.insert(fname.clone()) {
                errors.error(f, format_args!("field `{fname}` appears twice in the filter fields of `{name}`"));
                continue;
            }
            if spec.field.as_ref().is_some_and(|m| m.unraw() == fname) {
                errors.error(f, format_args!("`{fname}` is the {role} of `{name}`; it cannot also be a filter field"));
                continue;
            }
            if let Some(info) = lookup(f, &mut errors, "filter field") {
                filter_json.push(info.json_name.clone());
            }
        }
        if let Some(info) = main {
            special_defs.push((spec, name, info, filter_json));
        }
    }

    // --- aggregates: the same namespace as the indexes (they all become associated consts).
    let mut aggregate_defs = Vec::new();
    for spec in &aggregate_specs {
        let name = spec.name.unraw().to_string();
        if RESERVED_INDEXES.contains(&name.as_str()) || RESERVED_ITEMS.contains(&name.as_str()) {
            errors.error(
                &spec.name,
                format_args!("aggregate name `{name}` is reserved for a built-in index or system field"),
            );
        } else if !seen_index.insert(name.clone()) {
            errors.error(&spec.name, format_args!("duplicate index or aggregate name `{name}`"));
        } else if field_by_name.contains_key(&name) {
            errors.error(
                &spec.name,
                format_args!("aggregate name `{name}` conflicts with the field handle `{}::{name}`", strukt.ident),
            );
        }
        let mut resolve = |fields: &[syn::Ident], role: &str| -> Vec<&FieldInfo> {
            let mut seen = HashSet::new();
            let mut out = Vec::new();
            for f in fields {
                let fname = f.unraw().to_string();
                if !seen.insert(fname.clone()) {
                    errors.error(f, format_args!("field `{fname}` appears twice in the {role} fields of `{name}`"));
                    continue;
                }
                match field_by_name.get(&fname) {
                    Some(info) => {
                        unstored_field_error(&mut errors, f, info, &format!("#[aggregate] `{name}`"));
                        out.push(*info)
                    }
                    None if fname == "_id" || fname == "_creation_time" => {
                        errors.error(f, format_args!("system field `{fname}` cannot be used in #[aggregate]"))
                    }
                    None => errors.error(
                        f,
                        format_args!(
                            "unknown {role} field `{fname}` in #[aggregate] `{name}`; struct `{}` has no such field",
                            strukt.ident
                        ),
                    ),
                }
            }
            out
        };
        let group = resolve(&spec.group, "group");
        let sum = resolve(&spec.sum, "sum");
        aggregate_defs.push((spec, name, group, sum));
    }

    errors.finish()?;

    // --- output
    let ident = &strukt.ident;
    let table_name = match &args.name {
        Some(lit) => lit.value(),
        None => ident.unraw().to_string().to_snake_case(),
    };
    let cfgs: Vec<_> = strukt.attrs.iter().filter(|a| is_cfg(a)).cloned().collect();

    let index_def_exprs = index_defs.iter().map(|(_, name, json_fields, _)| {
        quote! { ::rxferrix::IndexDef { name: #name, fields: ::std::vec![#(#json_fields),*] } }
    });
    let field_consts = fields.iter().map(|f| {
        let FieldInfo { ident: fident, ty, json_name, serialize_with, unstored, serde_in_cfg_attr, .. } = f;
        let rust_name = fident.unraw();
        // `Patch::set` refuses these: the field isn't one key of the stored document, or how it is stored depends on
        // a cfg this macro can't evaluate.
        let unpatchable = match (unstored, serde_in_cfg_attr) {
            (Some(attr), _) => {
                Some(format!("field `{rust_name}` has #[serde({attr})], so it isn't stored under its own key"))
            }
            (None, true) => Some(format!(
                "field `{rust_name}` has a serde attribute inside #[cfg_attr], which a typed patch can't follow; patch it with json!"
            )),
            (None, false) => None,
        };
        if let Some(reason) = unpatchable {
            return quote_spanned! {fident.span()=>
                pub const #fident: ::rxferrix::Field<#ident, #ty> = ::rxferrix::Field::unpatchable(#json_name, #reason);
            };
        }
        match serialize_with {
            // The struct's own serializer, so that a patch writes what an insert would.
            Some(path) => quote_spanned! {fident.span()=>
                pub const #fident: ::rxferrix::Field<#ident, #ty> = ::rxferrix::Field::with_serializer(
                    #json_name,
                    |value: &#ty| #path(value, ::rxferrix::__private::serde_json::value::Serializer),
                );
            },
            None => quote_spanned! {fident.span()=>
                pub const #fident: ::rxferrix::Field<#ident, #ty> = ::rxferrix::Field::new(#json_name);
            },
        }
    });
    // The index's field types as a tuple, for `Query::by`.
    let index_consts = index_defs.iter().map(|(spec, name, json_fields, key_types)| {
        let iident = &spec.name;
        match key_types {
            Some(field_types) => quote_spanned! {iident.span()=>
                pub const #iident: ::rxferrix::Index<#ident, (#(#field_types,)*)> =
                    ::rxferrix::Index::with_fields(#name, &[#(#json_fields),*]);
            },
            None => quote_spanned! {iident.span()=>
                pub const #iident: ::rxferrix::Index<#ident> = ::rxferrix::Index::with_fields(#name, &[#(#json_fields),*]);
            },
        }
    });
    let search_def_exprs =
        special_defs.iter().filter(|(s, ..)| s.kind == Kind::Search).map(|(spec, name, info, filter)| {
            let field = &info.json_name;
            let tokenizer = spec.tokenizer_expr();
            quote! {
                ::rxferrix::SearchIndexDef {
                    name: #name,
                    search_field: #field,
                    filter_fields: ::std::vec![#(#filter),*],
                    tokenizer: #tokenizer,
                }
            }
        });
    let vector_def_exprs =
        special_defs.iter().filter(|(s, ..)| s.kind == Kind::Vector).map(|(spec, name, info, filter)| {
            let field = &info.json_name;
            let dims = spec.dims.map(|(n, _)| n).unwrap_or(1);
            let kind = spec.vector_kind_expr();
            let hnsw = spec.hnsw_params_expr();
            quote! {
                ::rxferrix::VectorIndexDef {
                    name: #name,
                    vector_field: #field,
                    dimensions: #dims,
                    filter_fields: ::std::vec![#(#filter),*],
                    kind: #kind,
                    hnsw: #hnsw,
                }
            }
        });
    let special_consts = special_defs.iter().map(|(spec, name, ..)| {
        let iident = &spec.name;
        let handle = match spec.kind {
            Kind::Search => quote!(::rxferrix::SearchIndex),
            Kind::Vector => quote!(::rxferrix::VectorIndex),
        };
        quote_spanned! {iident.span()=>
            pub const #iident: #handle<#ident> = #handle::new(#name);
        }
    });
    // Type checks the macro can't do syntactically (aliases etc.): a trait bound on the field type, reported at it.
    let special_checks = special_defs.iter().map(|(spec, _, info, _)| {
        let ty = info.ty;
        let check = match spec.kind {
            Kind::Search => quote!(assert_search_field),
            Kind::Vector => quote!(assert_vector_field),
        };
        quote_spanned! {ty.span()=>
            #(#cfgs)*
            const _: () = ::rxferrix::__private::#check::<#ty>();
        }
    });
    let static_ident = format_ident!("__RXFERRIX_TABLE_{}", ident);
    let aggregate_def_exprs = aggregate_defs.iter().map(|(_, name, group, sum)| {
        let group = group.iter().map(|f| &f.json_name);
        let sum = sum.iter().map(|f| &f.json_name);
        quote! {
            ::rxferrix::AggregateDef { name: #name, group_fields: ::std::vec![#(#group),*], sum_fields: ::std::vec![#(#sum),*] }
        }
    });
    let aggregate_consts = aggregate_defs.iter().map(|(spec, name, _, _)| {
        let aident = &spec.name;
        quote_spanned! {aident.span()=>
            pub const #aident: ::rxferrix::Aggregate<#ident> = ::rxferrix::Aggregate::new(#name);
        }
    });
    let sum_checks = aggregate_defs.iter().flat_map(|(_, _, _, sum)| sum.iter()).map(|info| {
        let ty = info.ty;
        quote_spanned! {ty.span()=>
            #(#cfgs)*
            const _: () = ::rxferrix::__private::assert_sum_field::<#ty>();
        }
    });
    let shape_expr = match named {
        Some(named) => crate::shape::struct_shape(named, Some(crate::shape::RenameAll::Camel)),
        None => quote!(::rxferrix::shape::Shape::unknown()),
    };

    let deserialize = crate::fields::plain_struct(&strukt);
    let derive_deserialize = deserialize.is_none().then(|| quote!(::rxferrix::__private::serde::Deserialize,));
    Ok(quote! {
        #[derive(
            ::rxferrix::__private::serde::Serialize,
            #derive_deserialize
            ::rxferrix::__private::ts_rs::TS,
            ::core::clone::Clone,
            ::core::fmt::Debug
        )]
        #[serde(crate = "::rxferrix::__private::serde", rename_all = "camelCase")]
        #[ts(crate = "::rxferrix::__private::ts_rs", rename_all = "camelCase")]
        #strukt

        #deserialize

        #(#cfgs)*
        impl ::rxferrix::Table for #ident {
            const NAME: &'static str = #table_name;
            fn table_def() -> ::rxferrix::TableDef {
                ::rxferrix::TableDef {
                    name: #table_name,
                    indexes: ::std::vec![#(#index_def_exprs),*],
                    search_indexes: ::std::vec![#(#search_def_exprs),*],
                    vector_indexes: ::std::vec![#(#vector_def_exprs),*],
                    ts: || ::rxferrix::__private::ts_inline::<#ident>(),
                    validate: ::rxferrix::__private::validate_doc::<#ident>,
                    shape: || #shape_expr,
                    aggregates: ::std::vec![#(#aggregate_def_exprs),*],
                }
            }
        }

        #(#cfgs)*
        #[allow(non_upper_case_globals)]
        impl #ident {
            #(#field_consts)*
            pub const _id: ::rxferrix::Field<#ident, ::rxferrix::Id<#ident>> = ::rxferrix::Field::new("_id");
            pub const _creation_time: ::rxferrix::Field<#ident, ::core::primitive::f64> = ::rxferrix::Field::new("_creationTime");
            #(#index_consts)*
            pub const by_creation_time: ::rxferrix::Index<#ident> = ::rxferrix::Index::new("by_creation_time");
            #(#special_consts)*
            #(#aggregate_consts)*
        }

        #(#special_checks)*
        #(#sum_checks)*

        #(#cfgs)*
        #[::rxferrix::__private::linkme::distributed_slice(::rxferrix::__private::TABLES)]
        #[linkme(crate = ::rxferrix::__private::linkme)]
        #[allow(non_upper_case_globals)]
        static #static_ident: fn() -> ::rxferrix::TableDef = <#ident as ::rxferrix::Table>::table_def;
    })
}
