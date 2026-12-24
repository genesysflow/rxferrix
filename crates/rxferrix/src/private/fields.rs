//! Decoding a struct's fields as a tuple of their types: what the macros emit in place of `#[derive(Deserialize)]`.
//!
//! The derive writes out a visitor and a field-name enum with a visitor of its own for every struct, a few hundred lines
//! that rustc has to type-check and keep in memory in the app's crate. Args structs, one per function, were most of what
//! compiling a large app took. Here that code is written once per number of fields, and an app's structs only name
//! their fields. It decodes exactly as the derive does, errors included; a struct with attributes that change how
//! (`#[serde(..)]` on a field, ...) still derives.

use std::fmt;
use std::marker::PhantomData;

use serde::de::{DeserializeSeed, Error, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, forward_to_deserialize_any};

/// A tuple of field types, in declaration order.
#[doc(hidden)]
pub trait Fields<'de>: Sized {
    fn from_map<A: MapAccess<'de>>(names: &'static [&'static str], map: A) -> Result<Self, A::Error>;
    fn from_seq<A: SeqAccess<'de>>(expected: Expected, seq: A) -> Result<Self, A::Error>;
}

/// Decodes the fields `names` of the struct `name`.
pub fn deserialize_fields<'de, F: Fields<'de>, D: Deserializer<'de>>(
    deserializer: D,
    name: &'static str,
    names: &'static [&'static str],
) -> Result<F, D::Error> {
    deserializer.deserialize_struct(name, names, FieldsVisitor { name, names, fields: PhantomData })
}

struct FieldsVisitor<F> {
    name: &'static str,
    names: &'static [&'static str],
    fields: PhantomData<F>,
}

impl<'de, F: Fields<'de>> Visitor<'de> for FieldsVisitor<F> {
    type Value = F;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "struct {}", self.name)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<F, A::Error> {
        F::from_map(self.names, map)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<F, A::Error> {
        F::from_seq(Expected { name: self.name, len: self.names.len() }, seq)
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

/// Reads a key as the index of the field it names (`usize::MAX` for one that isn't a field).
struct FieldIndex(&'static [&'static str]);

impl FieldIndex {
    fn of(&self, key: &[u8]) -> usize {
        self.0.iter().position(|name| name.as_bytes() == key).unwrap_or(usize::MAX)
    }
}

impl<'de> DeserializeSeed<'de> for FieldIndex {
    type Value = usize;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<usize, D::Error> {
        deserializer.deserialize_identifier(self)
    }
}

impl Visitor<'_> for FieldIndex {
    type Value = usize;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("field identifier")
    }

    fn visit_u64<E: Error>(self, index: u64) -> Result<usize, E> {
        Ok(usize::try_from(index).unwrap_or(usize::MAX))
    }

    fn visit_str<E: Error>(self, key: &str) -> Result<usize, E> {
        Ok(self.of(key.as_bytes()))
    }

    fn visit_bytes<E: Error>(self, key: &[u8]) -> Result<usize, E> {
        Ok(self.of(key))
    }
}

// One field's steps are functions of their own, generic in its type only: structs share them.

fn read<'de, T: Deserialize<'de>, A: MapAccess<'de>>(
    value: &mut Option<T>,
    name: &'static str,
    map: &mut A,
) -> Result<(), A::Error> {
    if value.is_some() {
        return Err(A::Error::duplicate_field(name));
    }
    *value = Some(map.next_value()?);
    Ok(())
}

fn element<'de, T: Deserialize<'de>, A: SeqAccess<'de>>(
    seq: &mut A,
    index: usize,
    expected: Expected,
) -> Result<T, A::Error> {
    seq.next_element()?.ok_or_else(|| A::Error::invalid_length(index, &expected))
}

fn or_missing<'de, T: Deserialize<'de>, E: Error>(value: Option<T>, name: &'static str) -> Result<T, E> {
    match value {
        Some(value) => Ok(value),
        None => missing(name),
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
        impl<'de, $($t: Deserialize<'de>),*> Fields<'de> for ($($t,)*) {
            // Unused for a struct without fields.
            #[allow(unused_variables, clippy::unused_unit)]
            fn from_map<A: MapAccess<'de>>(names: &'static [&'static str], mut map: A) -> Result<Self, A::Error> {
                $(let mut $value: Option<$t> = None;)*
                while let Some(index) = map.next_key_seed(FieldIndex(names))? {
                    match index {
                        $($index => read(&mut $value, names[$index], &mut map)?,)*
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(($(or_missing($value, names[$index])?,)*))
            }

            #[allow(unused_variables, unused_mut, clippy::unused_unit)]
            fn from_seq<A: SeqAccess<'de>>(expected: Expected, mut seq: A) -> Result<Self, A::Error> {
                Ok(($(element::<$t, A>(&mut seq, $index, expected)?,)*))
            }
        }
    };
}

/// `$m!(T0 v0 0, T1 v1 1, ..)` for each number of fields, up to 16 (`MAX_FIELDS` in rxferrix-macros).
macro_rules! each_arity {
    ($m:ident) => {
        each_arity!($m: [] T0 v0 0, T1 v1 1, T2 v2 2, T3 v3 3, T4 v4 4, T5 v5 5, T6 v6 6,
            T7 v7 7, T8 v8 8, T9 v9 9, T10 v10 10, T11 v11 11, T12 v12 12, T13 v13 13, T14 v14 14, T15 v15 15,);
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

            impl<'de> Deserialize<'de> for $by_fields {
                fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                    deserialize_fields::<($($ty,)*), D>(deserializer, stringify!($by_fields), &[$($json),*])
                        .map(|($($field,)*)| $by_fields { $($field),* })
                }
            }
        };
    }

    both!(None0 None1 {});
    both!(One0 One1 { a "a": String });
    both!(Many0 Many1 { text "text": String, page_size "pageSize": u32, limit "limit": Option<i64>,
        any "any": Value, unit "unit": (), nested "nested": Option<One1>, list "list": Vec<One1> });

    /// The outcome of decoding `json` as `T`, from text and from a [`Value`], by value and by reference.
    fn outcomes<T: DeserializeOwned + fmt::Debug>(json: &str) -> Vec<String> {
        // The two versions of a struct differ in their names only.
        let name = std::any::type_name::<T>().rsplit("::").next().unwrap();
        let show = |r: Result<T, serde_json::Error>| match r {
            Ok(v) => format!("{v:?}").replacen(name, "S", 1),
            Err(e) => format!("error: {e}").replace(name, "S"),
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
        assert!(outcomes::<Many1>(&valid.to_string()).iter().all(|o| o.starts_with("S {")));
    }

    /// Formats that write a struct's fields without their names, or name them by index.
    #[test]
    fn decodes_field_indexes() {
        use serde::de::value::{Error as ValueError, MapDeserializer};
        let entries = [(1_u64, 7_u32), (9, 8)].into_iter();
        let map = MapDeserializer::<_, ValueError>::new(entries);
        let (a, b) = deserialize_fields::<(Option<u32>, u32), _>(map, "S", &["a", "b"]).unwrap();
        assert_eq!((a, b), (None, 7));
    }
}
