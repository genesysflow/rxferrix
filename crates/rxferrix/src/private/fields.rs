//! Decoding a struct's fields as a tuple of their types: what the macros emit in place of `#[derive(Deserialize)]`.
//!
//! The derive writes out a visitor and a field-name enum with a visitor of its own for every struct, a few hundred lines
//! that rustc has to type-check and keep in memory in the app's crate. Args structs, one per function, were most of what
//! compiling a large app took. Here that code is written once per number of fields, and an app's structs only name
//! their fields. It decodes exactly as the derive does, errors included; a struct with attributes that change how
//! (`#[serde(flatten)]` on a field, ...) still derives. Enums of unit variants have [`deserialize_unit_enum`].

use std::fmt;
use std::marker::PhantomData;

use serde::de::{
    DeserializeSeed, EnumAccess, Error, IgnoredAny, MapAccess, SeqAccess, Unexpected, VariantAccess, Visitor,
};
use serde::{Deserialize, Deserializer, forward_to_deserialize_any};

/// The struct a tuple of fields belongs to.
///
/// The names are constants so that an optimized build compares keys with them as fast as the derive's `match` does.
pub trait Named {
    const NAME: &'static str;
    /// The fields' JSON names, in declaration order.
    const FIELDS: &'static [&'static str];
}

/// A tuple of field types, in declaration order; a field with `#[serde(default)]` is an [`OrDefault`], one with
/// another default an [`OrElse`].
#[doc(hidden)]
pub trait Fields<'de>: Sized {
    /// The index of the field `key` in `S::FIELDS`, or `usize::MAX`.
    fn index<S: Named>(key: &[u8]) -> usize;
    fn from_map<S: Named, A: MapAccess<'de>>(map: A) -> Result<Self, A::Error>;
    fn from_seq<A: SeqAccess<'de>>(expected: Expected, seq: A) -> Result<Self, A::Error>;
}

/// Decodes the fields of the struct `S`, whose types are `F`.
pub fn deserialize_fields<'de, S: Named, F: Fields<'de>, D: Deserializer<'de>>(deserializer: D) -> Result<F, D::Error> {
    deserializer.deserialize_struct(S::NAME, S::FIELDS, FieldsVisitor::<S, F>(PhantomData))
}

struct FieldsVisitor<S, F>(PhantomData<(S, F)>);

impl<'de, S: Named, F: Fields<'de>> Visitor<'de> for FieldsVisitor<S, F> {
    type Value = F;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "struct {}", S::NAME)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<F, A::Error> {
        F::from_map::<S, A>(map)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<F, A::Error> {
        F::from_seq(Expected { name: S::NAME, len: S::FIELDS.len() }, seq)
    }
}

/// What an array that is too short should have been.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct Expected {
    name: &'static str,
    len: usize,
}

impl serde::de::Expected for Expected {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "struct {} with {} element{}", self.name, self.len, if self.len == 1 { "" } else { "s" })
    }
}

/// Reads a key as the index of the field it names, with [`Fields::index`].
struct Key<I>(I);

impl<'de, I: Fn(&[u8]) -> usize> DeserializeSeed<'de> for Key<I> {
    type Value = usize;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<usize, D::Error> {
        deserializer.deserialize_identifier(self)
    }
}

impl<I: Fn(&[u8]) -> usize> Visitor<'_> for Key<I> {
    type Value = usize;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("field identifier")
    }

    fn visit_u64<E: Error>(self, index: u64) -> Result<usize, E> {
        Ok(usize::try_from(index).unwrap_or(usize::MAX))
    }

    fn visit_str<E: Error>(self, key: &str) -> Result<usize, E> {
        Ok((self.0)(key.as_bytes()))
    }

    fn visit_bytes<E: Error>(self, key: &[u8]) -> Result<usize, E> {
        Ok((self.0)(key))
    }
}

/// One element of the tuple. Its steps are generic in the field's type only: structs share them.
#[doc(hidden)]
pub trait Field<'de>: Sized {
    fn read<A: MapAccess<'de>>(map: &mut A) -> Result<Self, A::Error>;
    /// The value when an object leaves the field `name` out.
    fn missing<E: Error>(name: &'static str) -> Result<Self, E>;
    /// The value at `index` of an array, which may be too short to have one.
    fn element<A: SeqAccess<'de>>(seq: &mut A, index: usize, expected: Expected) -> Result<Self, A::Error>;
}

impl<'de, T: Deserialize<'de>> Field<'de> for T {
    #[inline]
    fn read<A: MapAccess<'de>>(map: &mut A) -> Result<T, A::Error> {
        map.next_value()
    }

    #[inline]
    fn missing<E: Error>(name: &'static str) -> Result<T, E> {
        missing(name)
    }

    fn element<A: SeqAccess<'de>>(seq: &mut A, index: usize, expected: Expected) -> Result<T, A::Error> {
        seq.next_element()?.ok_or_else(|| A::Error::invalid_length(index, &expected))
    }
}

/// A field with `#[serde(default)]`.
pub struct OrDefault<T>(pub T);

impl<'de, T: Deserialize<'de> + Default> Field<'de> for OrDefault<T> {
    #[inline]
    fn read<A: MapAccess<'de>>(map: &mut A) -> Result<Self, A::Error> {
        map.next_value().map(OrDefault)
    }

    #[inline]
    fn missing<E: Error>(_: &'static str) -> Result<Self, E> {
        Ok(OrDefault(T::default()))
    }

    fn element<A: SeqAccess<'de>>(seq: &mut A, _: usize, _: Expected) -> Result<Self, A::Error> {
        Ok(OrDefault(seq.next_element()?.unwrap_or_default()))
    }
}

/// A field that the struct has a value of its own for when it is left out: `#[serde(default = "..")]`, or
/// `#[serde(default)]` on the struct.
pub struct OrElse<T>(pub Option<T>);

impl<'de, T: Deserialize<'de>> Field<'de> for OrElse<T> {
    #[inline]
    fn read<A: MapAccess<'de>>(map: &mut A) -> Result<Self, A::Error> {
        map.next_value().map(|value| OrElse(Some(value)))
    }

    #[inline]
    fn missing<E: Error>(_: &'static str) -> Result<Self, E> {
        Ok(OrElse(None))
    }

    fn element<A: SeqAccess<'de>>(seq: &mut A, _: usize, _: Expected) -> Result<Self, A::Error> {
        seq.next_element().map(OrElse)
    }
}

#[inline]
fn read<'de, T: Field<'de>, A: MapAccess<'de>>(
    value: &mut Option<T>,
    name: &'static str,
    map: &mut A,
) -> Result<(), A::Error> {
    if value.is_some() {
        return Err(A::Error::duplicate_field(name));
    }
    *value = Some(T::read(map)?);
    Ok(())
}

#[inline]
fn or_missing<'de, T: Field<'de>, E: Error>(value: Option<T>, name: &'static str) -> Result<T, E> {
    match value {
        Some(value) => Ok(value),
        None => T::missing(name),
    }
}

/// The value of a field that was left out: `None` for an `Option`, an error for everything else.
fn missing<'de, T: Deserialize<'de>, E: Error>(name: &'static str) -> Result<T, E> {
    struct Missing<E>(&'static str, PhantomData<E>);

    impl<'de, E: Error> Deserializer<'de> for Missing<E> {
        type Error = E;

        fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, E> {
            Err(E::missing_field(self.0))
        }

        fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
            visitor.visit_none()
        }

        forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf unit unit_struct
            newtype_struct seq tuple tuple_struct map struct enum identifier ignored_any
        }
    }

    T::deserialize(Missing(name, PhantomData))
}

macro_rules! fields {
    ($($t:ident $value:ident $index:tt),*) => {
        impl<'de, $($t: Field<'de>),*> Fields<'de> for ($($t,)*) {
            // Unused for a struct without fields.
            #[allow(unused_variables, clippy::unused_unit)]
            fn index<S: Named>(key: &[u8]) -> usize {
                $(if key == S::FIELDS[$index].as_bytes() {
                    return $index;
                })*
                usize::MAX
            }

            #[allow(unused_variables, clippy::unused_unit)]
            fn from_map<S: Named, A: MapAccess<'de>>(mut map: A) -> Result<Self, A::Error> {
                $(let mut $value: Option<$t> = None;)*
                while let Some(index) = map.next_key_seed(Key(Self::index::<S>))? {
                    match index {
                        $($index => read(&mut $value, S::FIELDS[$index], &mut map)?,)*
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(($(or_missing($value, S::FIELDS[$index])?,)*))
            }

            #[allow(unused_variables, unused_mut, clippy::unused_unit)]
            fn from_seq<A: SeqAccess<'de>>(expected: Expected, mut seq: A) -> Result<Self, A::Error> {
                Ok(($($t::element(&mut seq, $index, expected)?,)*))
            }
        }
    };
}

/// `$m!(T0 v0 0, T1 v1 1, ..)` for each number of fields, up to 64 (`MAX_FIELDS` in rxferrix-macros).
macro_rules! each_arity {
    ($m:ident) => {
        each_arity!($m: []
            T0 v0 0, T1 v1 1, T2 v2 2, T3 v3 3, T4 v4 4, T5 v5 5, T6 v6 6, T7 v7 7,
            T8 v8 8, T9 v9 9, T10 v10 10, T11 v11 11, T12 v12 12, T13 v13 13, T14 v14 14, T15 v15 15,
            T16 v16 16, T17 v17 17, T18 v18 18, T19 v19 19, T20 v20 20, T21 v21 21, T22 v22 22, T23 v23 23,
            T24 v24 24, T25 v25 25, T26 v26 26, T27 v27 27, T28 v28 28, T29 v29 29, T30 v30 30, T31 v31 31,
            T32 v32 32, T33 v33 33, T34 v34 34, T35 v35 35, T36 v36 36, T37 v37 37, T38 v38 38, T39 v39 39,
            T40 v40 40, T41 v41 41, T42 v42 42, T43 v43 43, T44 v44 44, T45 v45 45, T46 v46 46, T47 v47 47,
            T48 v48 48, T49 v49 49, T50 v50 50, T51 v51 51, T52 v52 52, T53 v53 53, T54 v54 54, T55 v55 55,
            T56 v56 56, T57 v57 57, T58 v58 58, T59 v59 59, T60 v60 60, T61 v61 61, T62 v62 62, T63 v63 63,);
    };
    ($m:ident: [$($done:tt)*]) => {
        $m!($($done)*);
    };
    ($m:ident: [] $t:ident $value:ident $index:tt, $($rest:tt)*) => {
        $m!();
        each_arity!($m: [$t $value $index] $($rest)*);
    };
    ($m:ident: [$($done:tt)+] $t:ident $value:ident $index:tt, $($rest:tt)*) => {
        $m!($($done)+);
        each_arity!($m: [$($done)+, $t $value $index] $($rest)*);
    };
}

each_arity!(fields);

/// Decodes an enum whose variants are all units, as `#[derive(Deserialize)]` would: the index in `variants`, their JSON
/// names. Not generic in the enum.
pub fn deserialize_unit_enum<'de, D: Deserializer<'de>>(
    name: &'static str,
    variants: &'static [&'static str],
    deserializer: D,
) -> Result<usize, D::Error> {
    deserializer.deserialize_enum(name, variants, UnitEnum { name, variants })
}

struct UnitEnum {
    name: &'static str,
    variants: &'static [&'static str],
}

impl<'de> Visitor<'de> for UnitEnum {
    type Value = usize;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "enum {}", self.name)
    }

    fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<usize, A::Error> {
        let (index, variant) = data.variant_seed(Variant(self.variants))?;
        variant.unit_variant()?;
        Ok(index)
    }
}

/// Reads the name of a variant as its index.
struct Variant(&'static [&'static str]);

impl<'de> DeserializeSeed<'de> for Variant {
    type Value = usize;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<usize, D::Error> {
        deserializer.deserialize_identifier(self)
    }
}

impl Visitor<'_> for Variant {
    type Value = usize;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("variant identifier")
    }

    fn visit_u64<E: Error>(self, index: u64) -> Result<usize, E> {
        usize::try_from(index).ok().filter(|i| *i < self.0.len()).ok_or_else(|| {
            let expected = format!("variant index 0 <= i < {}", self.0.len());
            E::invalid_value(Unexpected::Unsigned(index), &expected.as_str())
        })
    }

    fn visit_str<E: Error>(self, name: &str) -> Result<usize, E> {
        self.0.iter().position(|v| *v == name).ok_or_else(|| E::unknown_variant(name, self.0))
    }

    fn visit_bytes<E: Error>(self, name: &[u8]) -> Result<usize, E> {
        self.visit_str(&String::from_utf8_lossy(name))
    }
}

#[cfg(test)]
mod tests {
    use serde::de::DeserializeOwned;
    use serde_json::{Value, json};

    use super::*;

    /// The same struct, derived and through [`deserialize_fields`].
    macro_rules! both {
        ($derived:ident $by_fields:ident { $($field:ident $json:literal: $ty:ty),* }) => {
            #[derive(Debug, Deserialize)]
            struct $derived { $(#[serde(rename = $json)] #[allow(dead_code)] $field: $ty),* }

            #[derive(Debug)]
            struct $by_fields { $(#[allow(dead_code)] $field: $ty),* }

            impl Named for $by_fields {
                const NAME: &'static str = stringify!($by_fields);
                const FIELDS: &'static [&'static str] = &[$($json),*];
            }

            impl<'de> Deserialize<'de> for $by_fields {
                fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                    deserialize_fields::<Self, ($($ty,)*), D>(deserializer)
                        .map(|($($field,)*)| $by_fields { $($field),* })
                }
            }
        };
    }

    both!(None0 None1 {});
    both!(One0 One1 { a "a": String });
    both!(Many0 Many1 { text "text": String, page_size "pageSize": u32, limit "limit": Option<i64>,
        any "any": Value, unit "unit": (), nested "nested": Option<One1>, list "list": Vec<One1> });

    /// The same with defaults: derived with `#[serde(default)]`, and through [`OrDefault`].
    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    #[allow(dead_code)]
    struct Defaults0 {
        first: String,
        #[serde(default)]
        count: u32,
        #[serde(default)]
        note: Option<String>,
        #[serde(default)]
        nested: Vec<Defaults0>,
        last: Option<bool>,
        #[serde(default)]
        kind: Kind0,
    }

    #[derive(Debug)]
    #[allow(dead_code)]
    struct Defaults1 {
        first: String,
        count: u32,
        note: Option<String>,
        nested: Vec<Defaults1>,
        last: Option<bool>,
        kind: Kind1,
    }

    impl Named for Defaults1 {
        const NAME: &'static str = "Defaults1";
        const FIELDS: &'static [&'static str] = &["first", "count", "note", "nested", "last", "kind"];
    }

    impl<'de> Deserialize<'de> for Defaults1 {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            type Types = (
                String,
                OrDefault<u32>,
                OrDefault<Option<String>>,
                OrDefault<Vec<Defaults1>>,
                Option<bool>,
                OrDefault<Kind1>,
            );
            deserialize_fields::<Self, Types, D>(deserializer).map(|f| Defaults1 {
                first: f.0,
                count: f.1.0,
                note: f.2.0,
                nested: f.3.0,
                last: f.4,
                kind: f.5.0,
            })
        }
    }

    /// An enum of units, derived and through [`deserialize_unit_enum`].
    #[derive(Debug, Default, PartialEq, Eq, Hash, Deserialize)]
    enum Kind0 {
        #[default]
        #[serde(rename = "open")]
        Open,
        #[serde(rename = "in progress")]
        InProgress,
    }

    #[derive(Debug, Default, PartialEq, Eq, Hash)]
    enum Kind1 {
        #[default]
        Open,
        InProgress,
    }

    impl<'de> Deserialize<'de> for Kind1 {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            deserialize_unit_enum("Kind1", &["open", "in progress"], deserializer)
                .map(|i| if i == 0 { Kind1::Open } else { Kind1::InProgress })
        }
    }

    /// `T` where serde buffers it first: in an internally tagged enum, an untagged one, and under `flatten`.
    #[derive(Debug, Deserialize)]
    #[serde(tag = "tag")]
    #[allow(dead_code)]
    enum Tagged<T> {
        A(T),
    }

    #[derive(Debug, Deserialize)]
    #[serde(untagged)]
    #[allow(dead_code)]
    enum Untagged<T> {
        A(T),
    }

    #[derive(Debug, Deserialize)]
    #[allow(dead_code)]
    struct Flattened<T> {
        extra: Option<u32>,
        #[serde(flatten)]
        value: T,
    }

    /// The outcome of decoding `json` as `T`, from text and from a [`Value`], by value and by reference.
    fn outcomes<T: DeserializeOwned + fmt::Debug>(json: &str) -> Vec<String> {
        // The two versions of a struct differ in their names only.
        let same = |s: String| {
            ["None", "One", "Many", "Defaults", "Kind"]
                .iter()
                .fold(s, |s, name| s.replace(&format!("{name}0"), name).replace(&format!("{name}1"), name))
        };
        let show = |r: Result<T, serde_json::Error>| match r {
            Ok(v) => same(format!("{v:?}")),
            Err(e) => same(format!("error: {e}")),
        };
        let mut outcomes = vec![show(serde_json::from_str(json))];
        if let Ok(value) = serde_json::from_str::<Value>(json) {
            outcomes.push(show(T::deserialize(&value)));
            outcomes.push(show(serde_json::from_value(value)));
        }
        outcomes
    }

    #[test]
    fn decodes_as_the_derive_does() {
        let mut cases: Vec<String> =
            ["null", "1", "\"a\"", "[]", "{}", "{\"a\": 1, ", "[1", "{\"x\": 1}"].map(String::from).into();
        let valid = json!({ "text": "t", "pageSize": 1, "limit": 2, "any": [1], "unit": null, "nested": { "a": "n" },
            "list": [{ "a": "x" }, { "a": "y", "b": 0 }] });
        for (name, value) in valid.as_object().unwrap() {
            // Each field missing, null, wrong and twice, and arrays of every length.
            let mut args = valid.clone();
            args.as_object_mut().unwrap().remove(name);
            cases.push(args.to_string());
            for bad in [json!(null), json!(-1), json!("s"), json!([{}]), json!({ "a": 1 }), json!(["one"])] {
                args[name] = bad;
                cases.push(args.to_string());
            }
            cases.push(format!("{{\"{name}\": {value}, \"{name}\": {value}}}"));
        }
        let positional =
            [json!("t"), json!(1), json!(null), json!({}), json!(null), json!(["n"]), json!([["l"]]), json!(0)];
        for n in 0..=positional.len() {
            cases.push(json!(positional[..n]).to_string());
        }
        cases.push(valid.to_string());
        cases.push("{\"a\": \"x\", \"a\": \"y\"}".into());
        cases.push("{\"a\": \"x\"}".into());
        for json in &cases {
            assert_eq!(outcomes::<None1>(json), outcomes::<None0>(json), "{json}");
            assert_eq!(outcomes::<One1>(json), outcomes::<One0>(json), "{json}");
            assert_eq!(outcomes::<Many1>(json), outcomes::<Many0>(json), "{json}");
        }
        assert!(outcomes::<Many1>(&valid.to_string()).iter().all(|o| o.starts_with("Many {")));
    }

    #[test]
    fn defaults_and_enums_decode_as_the_derive_does() {
        let valid = json!({ "first": "f", "count": 1, "note": "n", "nested": [{ "first": "x", "last": true }],
            "last": false, "kind": "in progress" });
        let mut cases = vec![valid.to_string(), "{}".into(), "null".into(), "[]".into(), "{\"first\": \"f\"".into()];
        let names: Vec<&String> = valid.as_object().unwrap().keys().collect();
        // Every combination of fields left out.
        for left_out in 0..1 << names.len() {
            let mut value = valid.clone();
            for (i, name) in names.iter().enumerate() {
                if left_out & (1 << i) != 0 {
                    value.as_object_mut().unwrap().remove(*name);
                }
            }
            cases.push(value.to_string());
        }
        for (name, field) in valid.as_object().unwrap() {
            for bad in [json!(null), json!(-1), json!("s"), json!([{}]), json!({ "open": null }), json!({ "open": 1 })]
            {
                let mut value = valid.clone();
                value[name] = bad;
                value["tag"] = json!("A");
                cases.push(value.to_string());
            }
            cases.push(format!("{{\"tag\": \"A\", \"{name}\": {field}, \"{name}\": {field}}}"));
        }
        let positional = [json!("f"), json!(1), json!(null), json!([["x"]]), json!(true), json!("open"), json!(0)];
        for n in 0..=positional.len() {
            cases.push(json!(positional[..n]).to_string());
        }
        for json in &cases {
            assert_eq!(outcomes::<Defaults1>(json), outcomes::<Defaults0>(json), "{json}");
            assert_eq!(outcomes::<Tagged<Defaults1>>(json), outcomes::<Tagged<Defaults0>>(json), "tagged: {json}");
            assert_eq!(
                outcomes::<Untagged<Defaults1>>(json),
                outcomes::<Untagged<Defaults0>>(json),
                "untagged: {json}"
            );
            assert_eq!(outcomes::<Flattened<Defaults1>>(json), outcomes::<Flattened<Defaults0>>(json), "flat: {json}");
        }
        assert!(outcomes::<Defaults1>("{\"first\": \"f\"}").iter().all(|o| o.starts_with("Defaults {")));

        for json in [
            "\"open\"",
            "\"in progress\"",
            "\"Open\"",
            "\"\"",
            "null",
            "1",
            "[]",
            "[\"open\"]",
            "{}",
            "{\"open\": null}",
            "{\"open\": 1}",
            "{\"open\": null, \"x\": 1}",
            "{\"x\": null}",
            "true",
            "\"open",
        ] {
            assert_eq!(outcomes::<Kind1>(json), outcomes::<Kind0>(json), "{json}");
            assert_eq!(outcomes::<Vec<Option<Kind1>>>(json), outcomes::<Vec<Option<Kind0>>>(json), "list: {json}");
            assert_eq!(outcomes::<Untagged<Kind1>>(json), outcomes::<Untagged<Kind0>>(json), "untagged: {json}");
            // As the key of a map.
            let map = format!("{{{json}: 1}}");
            type Map<K> = std::collections::HashMap<K, u32>;
            assert_eq!(keys::<Kind1>(&map), keys::<Kind0>(&map), "{map}");
            fn keys<K: DeserializeOwned + Eq + std::hash::Hash>(json: &str) -> Option<usize> {
                serde_json::from_str::<Map<K>>(json).ok().map(|m| m.len())
            }
        }
    }

    /// Formats that name a variant by its index, or in bytes.
    #[test]
    fn decodes_variant_indexes() {
        use serde::de::IntoDeserializer;
        use serde::de::value::{BytesDeserializer, Error as ValueError, U64Deserializer};
        let index = |i: u64| -> [Result<usize, String>; 2] {
            let one: U64Deserializer<ValueError> = i.into_deserializer();
            let derived = Kind0::deserialize(serde::de::value::EnumAccessDeserializer::new(Units(one)));
            let one: U64Deserializer<ValueError> = i.into_deserializer();
            let shared = Kind1::deserialize(serde::de::value::EnumAccessDeserializer::new(Units(one)));
            [
                derived.map(|k| k as usize).map_err(|e| e.to_string()),
                shared.map(|k| k as usize).map_err(|e| e.to_string()),
            ]
        };
        let bytes = |b: &[u8]| -> [Result<usize, String>; 2] {
            let one = || Units(BytesDeserializer::<ValueError>::new(b));
            let derived = Kind0::deserialize(serde::de::value::EnumAccessDeserializer::new(one()));
            let shared = Kind1::deserialize(serde::de::value::EnumAccessDeserializer::new(one()));
            [
                derived.map(|k| k as usize).map_err(|e| e.to_string()),
                shared.map(|k| k as usize).map_err(|e| e.to_string()),
            ]
        };
        for i in 0..4 {
            let [derived, shared] = index(i);
            assert_eq!(shared, derived);
            assert_eq!(shared.is_ok(), i < 2);
        }
        for b in [&b"open"[..], b"nope", b"\xff"] {
            let [derived, shared] = bytes(b);
            assert_eq!(shared, derived);
        }
    }

    /// A variant without a value, named by the deserializer `D`.
    struct Units<D>(D);

    impl<'de, D: Deserializer<'de>> EnumAccess<'de> for Units<D> {
        type Error = D::Error;
        type Variant = Unit<D::Error>;
        fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Unit<D::Error>), D::Error> {
            Ok((seed.deserialize(self.0)?, Unit(PhantomData)))
        }
    }

    struct Unit<E>(PhantomData<E>);

    impl<'de, E: Error> VariantAccess<'de> for Unit<E> {
        type Error = E;
        fn unit_variant(self) -> Result<(), E> {
            Ok(())
        }
        fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, _: T) -> Result<T::Value, E> {
            Err(E::custom("a unit"))
        }
        fn tuple_variant<V: Visitor<'de>>(self, _: usize, _: V) -> Result<V::Value, E> {
            Err(E::custom("a unit"))
        }
        fn struct_variant<V: Visitor<'de>>(self, _: &'static [&'static str], _: V) -> Result<V::Value, E> {
            Err(E::custom("a unit"))
        }
    }

    /// Formats that write a struct's fields without their names, or name them by index.
    #[test]
    fn decodes_field_indexes() {
        use serde::de::value::{Error as ValueError, MapDeserializer};
        let entries = [(1_u64, 7_u32), (9, 8)].into_iter();
        let map = MapDeserializer::<_, ValueError>::new(entries);
        let (text, size, limit) = deserialize_fields::<Many1, (Option<u32>, u32, Option<u32>), _>(map).unwrap();
        assert_eq!((text, size, limit), (None, 7, None));
    }
}
