//! What the `TS` impls that the macros write instead of `#[derive(TS)]` call: the derive's output for one type is some
//! hundred lines of string building, compiled in the app for each of its types.

use ts_rs::{Config, TS, TypeVisitor};

/// The types of a struct's fields: a tuple of them.
pub trait TsTypes {
    #[doc(hidden)]
    const NAMES: &'static [fn(&Config) -> String];

    /// `TS::visit_dependencies` of a struct with these fields.
    fn visit(visitor: &mut impl TypeVisitor);
}

macro_rules! ts_types {
    ($($t:ident $value:ident $index:tt),*) => {
        impl<$($t: TS + 'static),*> TsTypes for ($($t,)*) {
            const NAMES: &'static [fn(&Config) -> String] = &[$(<$t as TS>::name),*];

            fn visit(_visitor: &mut impl TypeVisitor) {
                $(
                    _visitor.visit::<$t>();
                    <$t as TS>::visit_generics(_visitor);
                )*
            }
        }
    };
}
each_arity!(ts_types);

/// A field of [`ts_struct`]: its JSON name, whether it may be missing, and its doc comment's lines.
pub type TsStructField = (&'static str, bool, &'static [&'static str]);

/// `TS::inline` of a struct whose fields have the types `F`.
pub fn ts_struct<F: TsTypes>(cfg: &Config, fields: &[TsStructField]) -> String {
    struct_type(cfg, fields, F::NAMES)
}

fn struct_type(cfg: &Config, fields: &[TsStructField], types: &[fn(&Config) -> String]) -> String {
    let mut out = String::from("{ ");
    for (i, ((name, optional, docs), ty)) in fields.iter().zip(types).enumerate() {
        if i > 0 {
            out.push(' ');
        }
        if !docs.is_empty() {
            // After a newline, or editors don't show it.
            out.push('\n');
            out += &ts_rs::format_docs(docs);
        }
        let optional = if *optional { "?" } else { "" };
        out += &format!("{}{optional}: {},", field_name(name), ty(cfg));
    }
    out += " }";
    out.replace(" } & { ", " ")
}

/// A field's name as ts-rs writes it: in quotes if it isn't a plain identifier.
pub(crate) fn field_name(name: &str) -> std::borrow::Cow<'_, str> {
    let plain = name.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$')
        && !name.starts_with(|c: char| c.is_numeric());
    if plain { name.into() } else { format!("\"{name}\"").into() }
}

/// `TS::inline` of an enum whose variants are all units, with these JSON names.
pub fn ts_literals(names: &[&str]) -> String {
    names.iter().map(|name| format!("\"{name}\"")).collect::<Vec<_>>().join(" | ")
}

/// `TS::decl` of the type `name`.
pub fn ts_decl(name: &str, inline: String) -> String {
    format!("type {name} = {inline};")
}

/// `TS::output_path` of the type `name`.
pub fn ts_path(name: &str) -> Option<std::path::PathBuf> {
    Some(format!("{name}.ts").into())
}

/// `TS::docs` of a type with these lines of doc comment.
pub fn ts_docs(docs: &[&str]) -> Option<String> {
    Some(ts_rs::format_docs(docs))
}
