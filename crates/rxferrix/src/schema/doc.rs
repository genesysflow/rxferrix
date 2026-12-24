//! `Deserialize` for [`Doc`], written by hand because of what a derived `#[serde(flatten)]` costs: it first reads the
//! whole document into a buffer of keys and values, then the user's struct from that. Every document read from the
//! database is decoded here.
//!
//! Instead, the struct reads the document itself, through [`Fields`], which takes `_id` and `_creationTime` out of the
//! keys as they pass by. What serde writes decodes as with `flatten` (the tests compare the two), and so do types its
//! buffer can't hold: maps with integer keys, and 128-bit integers.

use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;

use serde::de::value::{BorrowedStrDeserializer, MapAccessDeserializer};
use serde::de::{DeserializeSeed, Error, IgnoredAny, IntoDeserializer, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, forward_to_deserialize_any};

use super::{CREATION_TIME_FIELD, Doc, ID_FIELD};
use crate::id::{DocId, Id};

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Doc<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(DocVisitor(PhantomData))
    }
}

struct DocVisitor<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for DocVisitor<T> {
    type Value = Doc<T>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("struct Doc")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Doc<T>, A::Error> {
        let mut fields = Fields { map, id: None, creation_time: None, only: None };
        let value = T::deserialize(ValueDeserializer(FieldsRef(&mut fields)))?;
        // What `T` left unread: everything, if it is a unit struct.
        fields.only = Some(&[]);
        fields.next()?;
        Ok(Doc {
            id: Id::from_doc_id(fields.id.ok_or_else(|| A::Error::missing_field(ID_FIELD))?),
            creation_time: fields.creation_time.ok_or_else(|| A::Error::missing_field(CREATION_TIME_FIELD))?,
            value,
        })
    }
}

/// The document's entries as the user's type sees them: without the system fields, which are kept here. Not generic in
/// the table, so that it is compiled once per input format and not once per table.
struct Fields<A> {
    map: A,
    id: Option<DocId>,
    creation_time: Option<f64>,
    /// The only keys to pass on; the others are skipped. A struct gets just its own fields: one with
    /// `deny_unknown_fields` must not see the rest, as `flatten` doesn't show them to it.
    only: Option<&'static [&'static str]>,
}

impl<'de, A: MapAccess<'de>> Fields<A> {
    /// The next key for the user's type; its value is still to be read.
    fn next(&mut self) -> Result<Option<Cow<'de, str>>, A::Error> {
        while let Some(key) = self.map.next_key_seed(Key)? {
            match &*key {
                ID_FIELD if self.id.is_some() => return Err(A::Error::duplicate_field(ID_FIELD)),
                ID_FIELD => self.id = Some(self.map.next_value::<Id<()>>()?.doc_id()),
                CREATION_TIME_FIELD if self.creation_time.is_some() => {
                    return Err(A::Error::duplicate_field(CREATION_TIME_FIELD));
                }
                CREATION_TIME_FIELD => self.creation_time = Some(self.map.next_value()?),
                name if self.only.is_some_and(|only| !only.contains(&name)) => {
                    self.map.next_value::<IgnoredAny>()?;
                }
                _ => return Ok(Some(key)),
            }
        }
        Ok(None)
    }
}

struct FieldsRef<'a, A>(&'a mut Fields<A>);

impl<'de, A: MapAccess<'de>> MapAccess<'de> for FieldsRef<'_, A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> Result<Option<K::Value>, A::Error> {
        match self.0.next()? {
            Some(Cow::Borrowed(key)) => seed.deserialize(BorrowedStrDeserializer::new(key)).map(Some),
            Some(Cow::Owned(key)) => seed.deserialize(key.into_deserializer()).map(Some),
            None => Ok(None),
        }
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, A::Error> {
        self.0.map.next_value_seed(seed)
    }
}

/// What the user's type is deserialized from. Structs and maps matter; the rest is what `flatten` supports besides.
struct ValueDeserializer<'a, A>(FieldsRef<'a, A>);

impl<'de, A: MapAccess<'de>> Deserializer<'de> for ValueDeserializer<'_, A> {
    type Error = A::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, A::Error> {
        visitor.visit_map(self.0)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, A::Error> {
        self.0.0.only = Some(fields);
        visitor.visit_map(self.0)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, A::Error> {
        self.0.0.only = Some(variants);
        MapAccessDeserializer::new(self.0).deserialize_enum(name, variants, visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, A::Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, A::Error> {
        visitor.visit_some(self)
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, A::Error> {
        visitor.visit_unit()
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(self, _name: &'static str, visitor: V) -> Result<V::Value, A::Error> {
        visitor.visit_unit()
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, A::Error> {
        visitor.visit_unit()
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf seq tuple tuple_struct map identifier
    }
}

/// A key, borrowed from the document where it can be (serde's own `Cow<str>` always copies).
struct Key;

impl<'de> DeserializeSeed<'de> for Key {
    type Value = Cow<'de, str>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_identifier(self)
    }
}

impl<'de> Visitor<'de> for Key {
    type Value = Cow<'de, str>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a field name")
    }

    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E> {
        Ok(Cow::Borrowed(v))
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Cow::Owned(v.to_owned()))
    }

    fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
        Ok(Cow::Owned(v))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde::Serialize;
    use serde::de::DeserializeOwned;
    use serde_json::{Map, Value, json};

    use super::*;

    /// [`Doc`] with the derived `Deserialize`: the reference.
    #[derive(Deserialize)]
    #[serde(expecting = "struct Doc")]
    struct Derived<T> {
        #[serde(rename = "_id")]
        id: Id<T>,
        #[serde(rename = "_creationTime")]
        creation_time: f64,
        #[serde(flatten)]
        value: T,
    }

    /// A document inside another flattened type, as in an `#[object]` view.
    #[derive(Deserialize)]
    struct View<D> {
        #[serde(flatten)]
        doc: D,
        author: Option<String>,
    }

    type Decoded = Option<(String, f64, Value)>;

    fn doc<T: Serialize>(doc: Result<Doc<T>, serde_json::Error>) -> Decoded {
        doc.ok().map(|d| (d.id.to_string(), d.creation_time, serde_json::to_value(d.value).unwrap()))
    }

    fn derived<T: Serialize>(doc: Result<Derived<T>, serde_json::Error>) -> Decoded {
        doc.ok().map(|d| (d.id.to_string(), d.creation_time, serde_json::to_value(d.value).unwrap()))
    }

    /// Decodes `json` as `Doc<T>` in each way the framework does; all must agree with the derived one.
    fn check<T: Serialize + DeserializeOwned>(json: &str) -> bool {
        let expected = derived(serde_json::from_str::<Derived<T>>(json));
        assert_eq!(doc(serde_json::from_str::<Doc<T>>(json)), expected, "{json}");
        assert_eq!(doc(serde_json::from_slice::<Doc<T>>(json.as_bytes())), expected, "slice: {json}");
        let view = serde_json::from_str::<View<Doc<T>>>(json).map(|v| (v.author, doc(Ok(v.doc)))).ok();
        let derived_view = serde_json::from_str::<View<Derived<T>>>(json).map(|v| (v.author, derived(Ok(v.doc)))).ok();
        assert_eq!(view, derived_view, "in a view: {json}");
        // A map keeps the last of duplicate keys, so its result is its own.
        if let Ok(map) = serde_json::from_str::<Map<String, Value>>(json) {
            let expected = derived(Derived::<T>::deserialize(&map));
            assert_eq!(doc(Doc::<T>::deserialize(&map)), expected, "map: {json}");
            assert_eq!(doc(serde_json::from_value::<Doc<T>>(Value::Object(map))), expected, "value: {json}");
        }
        expected.is_some()
    }

    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Plain {
        text: String,
        #[serde(alias = "oldCount")]
        count: i64,
        ratio: f64,
        tags: Option<Vec<String>>,
        #[serde(default)]
        by_name: BTreeMap<String, Value>,
        kind: Option<Kind>,
    }

    #[derive(Serialize, Deserialize)]
    enum Kind {
        Nothing,
        Text(String),
        Point { x: f64, y: f64 },
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Strict {
        text: String,
    }

    #[derive(Serialize, Deserialize)]
    struct Nested {
        text: String,
        #[serde(flatten)]
        strict: Option<Limits>,
        #[serde(flatten)]
        rest: BTreeMap<String, Value>,
    }

    #[derive(Serialize, Deserialize)]
    struct Limits {
        min: i64,
        max: i64,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(tag = "type")]
    enum Tagged {
        Note { text: String },
        Count { count: i64 },
    }

    #[derive(Serialize, Deserialize)]
    #[serde(untagged)]
    enum Untagged {
        Note { text: String },
        Count { count: i64 },
    }

    #[derive(Serialize, Deserialize)]
    struct Newtype(Plain);

    #[derive(Serialize, Deserialize)]
    struct Unit;

    fn with_system_fields(fields: &str) -> [String; 3] {
        let id = Id::<()>::from_doc_id(crate::id::DocId([7; 16]));
        let (id, time) = (format!(r#""_id":"{id}""#), r#""_creationTime":1700000000000.25"#);
        let sep = if fields.is_empty() { "" } else { "," };
        [
            format!("{{{time},{id}{sep}{fields}}}"),
            format!("{{{fields}{sep}{id},{time}}}"),
            format!("{{{id}{sep}{fields},{time}}}"),
        ]
    }

    #[test]
    fn decodes_as_the_derived_flatten() {
        let bodies = [
            r#""text":"a","count":1,"ratio":1"#,
            r#""text":"\u00e9\n","count":-3,"ratio":0.1,"tags":["x","y"],"byName":{"a":{"b":[1,null]}},"kind":"Nothing""#,
            r#""text":"a","oldCount":2,"ratio":1e300,"tags":null,"kind":{"Text":"t"}"#,
            r#""text":"a","count":2,"ratio":2.5,"kind":{"Point":{"x":1,"y":2.5}},"author":"me""#,
            // The key `text`, written with an escape.
            r#""te\u0078t":"a","count":1,"ratio":1"#,
            // Unknown keys, duplicates, missing fields and wrong types.
            r#""text":"a","count":1,"ratio":1,"extra":{"deep":[1,{"a":2}]},"_other":true"#,
            r#""text":"a","text":"b","count":1,"ratio":1"#,
            r#""text":"a","count":1,"oldCount":2,"ratio":1"#,
            r#""extra":1,"extra":2,"text":"a","count":1,"ratio":1"#,
            r#""text":"a""#,
            r#""text":"a","min":1,"max":5"#,
            r#""text":"a","min":1,"max":"5""#,
            r#""text":null,"count":1,"ratio":1"#,
            r#""text":"a","count":1.5,"ratio":1"#,
            r#""text":"a","count":1,"ratio":"1""#,
            r#""type":"Note","text":"a""#,
            r#""text":"a","type":"Note""#,
            r#""count":4,"type":"Count","text":3"#,
            r#""type":"Other""#,
            r#""count":4"#,
            r#""Text":"a","other":1"#,
            r#""other":1,"Point":{"x":1,"y":2}"#,
            r#""Point":{"x":1}"#,
            "",
        ];
        let mut accepted = [0; 10];
        for json in bodies.iter().flat_map(|b| with_system_fields(b)) {
            let results = [
                check::<Plain>(&json),
                check::<Strict>(&json),
                check::<Nested>(&json),
                check::<Tagged>(&json),
                check::<Untagged>(&json),
                check::<Kind>(&json),
                check::<Newtype>(&json),
                check::<Unit>(&json),
                check::<Value>(&json),
                check::<BTreeMap<String, Value>>(&json),
            ];
            for (n, ok) in accepted.iter_mut().zip(results) {
                *n += usize::from(ok);
            }
        }
        // Not all of them agreed on an error.
        assert!(accepted.iter().all(|n| *n > 0), "{accepted:?}");
    }

    #[test]
    fn system_fields_are_required_once_and_valid() {
        let id = Id::<()>::from_doc_id(crate::id::DocId([7; 16]));
        for (json, error) in [
            (r#"{"text":"a","_creationTime":1}"#.to_owned(), "missing field `_id`"),
            (format!(r#"{{"text":"a","_id":"{id}"}}"#), "missing field `_creationTime`"),
            (format!(r#"{{"_id":"{id}","text":"a","_id":"{id}","_creationTime":1}}"#), "duplicate field `_id`"),
            (
                format!(r#"{{"_id":"{id}","_creationTime":1,"_creationTime":1,"text":"a"}}"#),
                "duplicate field `_creationTime`",
            ),
            (r#"{"text":"a","_id":5,"_creationTime":1}"#.to_owned(), "invalid type: integer `5`, expected a string"),
            (format!(r#"{{"text":"a","_id":"{id}","_creationTime":"1"}}"#), "expected f64"),
            (r#"["a"]"#.to_owned(), "expected struct Doc"),
            (format!(r#"{{"_id":"{id}","_creationTime":1}}"#), "missing field `text`"),
        ] {
            assert!(!check::<Strict>(&json));
            let e = serde_json::from_str::<Doc<Strict>>(&json).err().unwrap().to_string();
            assert!(e.contains(error), "{json}: {e}");
            let e = serde_json::from_str::<Derived<Strict>>(&json).err().unwrap().to_string();
            assert!(e.contains(error), "derived, {json}: {e}");
        }
    }

    /// With `flatten`: "invalid type: string "1", expected u32" and "u128 is not supported".
    #[test]
    fn integer_keys_and_128_bit_integers_decode() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Scores {
            by_round: BTreeMap<u32, i64>,
            total: u128,
        }
        let [json, ..] = with_system_fields(r#""by_round":{"1":10,"2":20},"total":30"#);
        assert!(serde_json::from_str::<Derived<Scores>>(&json).is_err());
        let expected = Scores { by_round: BTreeMap::from([(1, 10), (2, 20)]), total: 30 };
        assert_eq!(serde_json::from_str::<Doc<Scores>>(&json).unwrap().value, expected);
        let value = json!(serde_json::from_str::<Value>(&json).unwrap());
        assert_eq!(Doc::<Scores>::deserialize(&value).unwrap().value, expected);
        assert_eq!(serde_json::from_value::<Doc<Scores>>(value).unwrap().value, expected);
    }

    #[derive(Serialize, Deserialize)]
    struct Wide {
        title: String,
        status: Option<Kind>,
        tags: Vec<String>,
        lines: Vec<Limits>,
        #[serde(flatten)]
        amounts: Limits,
    }

    #[derive(Serialize, Deserialize)]
    struct List {
        title: String,
        tags: Vec<String>,
        lines: Vec<Limits>,
    }

    /// Decoding one stored document, against the derived `Deserialize`; the fastest of many rounds, so that it can run
    /// on a busy machine.
    ///
    /// ```sh
    /// cargo test --release -p rxferrix --lib bench_decode -- --ignored --nocapture
    /// ```
    #[test]
    #[ignore = "benchmark; run with --release --ignored --nocapture"]
    fn bench_decode() {
        fn time<D: DeserializeOwned>(json: &str) -> f64 {
            let started = std::time::Instant::now();
            for _ in 0..2000 {
                std::hint::black_box(serde_json::from_str::<D>(std::hint::black_box(json)).unwrap());
            }
            started.elapsed().as_nanos() as f64 / 2000.0
        }
        fn compare<T: DeserializeOwned>(label: &str, fields: &str) {
            let [_, json, _] = with_system_fields(fields);
            let (mut derived, mut ours) = (f64::MAX, f64::MAX);
            for _ in 0..300 {
                derived = derived.min(time::<Derived<T>>(&json));
                ours = ours.min(time::<Doc<T>>(&json));
            }
            println!("decode, {label:<28} {:>5} bytes: {derived:>6.0} ns derived, {ours:>6.0} ns", json.len());
        }
        let lines = vec![r#"{"min":1,"max":20}"#; 20].join(",");
        let list = format!(r#""lines":[{lines}],"tags":["red","green","blue"],"title":"An order""#);
        compare::<Strict>("one field", r#""text":"hello there""#);
        compare::<Plain>(
            "six fields",
            r#""count":3,"kind":"Nothing","ratio":0.5,"tags":["x","y"],"text":"hello there, how are you?""#,
        );
        compare::<List>("a list of 20 structs", &list);
        compare::<Wide>("the same, with a flatten", &format!(r#"{list},"max":5,"min":1"#));
        compare::<Value>("the list, as JSON", &list);
    }
}
