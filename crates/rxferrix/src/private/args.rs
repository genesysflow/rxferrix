//! A function's arguments as a `Deserializer` that knows which argument it is at, for the errors of
//! [`decode_args`](super::decode_args).
//!
//! `serde_path_to_error` did this before, by wrapping every deserializer, visitor and seed down to the last nested
//! field. All of that is compiled for each function of an app, in the app's crate: it was a fifth of the code a large
//! app generates, for the one key needed here.

use serde::de::value::{SeqDeserializer, StrDeserializer};
use serde::de::{DeserializeSeed, Error as _, MapAccess, Unexpected, Visitor};
use serde::{Deserializer, forward_to_deserialize_any};
use serde_json::{Error, Map, Value};

use crate::error::InvalidArgs;

pub(super) struct Args {
    args: Value,
    /// The argument being decoded.
    current: Option<String>,
    /// The arguments were sent as an array: which one an error is about isn't known.
    positional: bool,
}

impl Args {
    pub(super) fn new(args: Value) -> Args {
        // A missing body (null) means "no args".
        let args = if args.is_null() { Value::Object(Map::new()) } else { args };
        Args { positional: args.is_array(), args, current: None }
    }

    /// The error of the function `name` for the decoding error `e`.
    pub(super) fn error(self, name: &str, e: Error) -> crate::Error {
        let message = e.to_string();
        // A missing argument is reported once they have all been read.
        let argument = match self.current {
            None if !self.positional => missing_field(&message),
            current => current,
        };
        InvalidArgs { message: format!("Invalid args for {name}: {message}"), argument, uncoded: false }.into()
    }
}

/// The field named by serde's "missing field `x`" error.
fn missing_field(message: &str) -> Option<String> {
    Some(message.strip_prefix("missing field `")?.strip_suffix('`')?.to_string())
}

/// What serde's errors call `value`, which isn't of the type expected.
pub(crate) fn unexpected(value: &Value) -> Unexpected<'_> {
    match value {
        Value::Null => Unexpected::Unit,
        Value::Bool(b) => Unexpected::Bool(*b),
        Value::Number(n) => match (n.as_u64(), n.as_i64()) {
            (Some(n), _) => Unexpected::Unsigned(n),
            (None, Some(n)) => Unexpected::Signed(n),
            (None, None) => Unexpected::Float(n.as_f64().unwrap_or(f64::NAN)),
        },
        Value::String(s) => Unexpected::Str(s),
        Value::Array(_) => Unexpected::Seq,
        Value::Object(_) => Unexpected::Map,
    }
}

/// The arguments are always the struct the function macros generate.
impl<'de> Deserializer<'de> for &mut Args {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.args.take() {
            Value::Object(args) => {
                visitor.visit_map(ArgsMap { args: args.into_iter(), next: None, current: &mut self.current })
            }
            Value::Array(args) => {
                let len = args.len();
                let mut args = SeqDeserializer::new(args.into_iter());
                let decoded = visitor.visit_seq(&mut args)?;
                // The error `serde_json` gives for a struct sent as an array that is too long.
                let left_over = |_: Error| Error::invalid_length(len, &"fewer elements in array");
                args.end().map_err(left_over)?;
                Ok(decoded)
            }
            other => Err(Error::invalid_type(unexpected(&other), &visitor)),
        }
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf option unit unit_struct
        newtype_struct seq tuple tuple_struct map struct enum identifier ignored_any
    }
}

struct ArgsMap<'a> {
    args: serde_json::map::IntoIter,
    /// The argument whose key was read last.
    next: Option<(String, Value)>,
    current: &'a mut Option<String>,
}

impl<'de> MapAccess<'de> for ArgsMap<'_> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> Result<Option<K::Value>, Error> {
        self.next = self.args.next();
        match &self.next {
            Some((key, _)) => seed.deserialize(StrDeserializer::new(key)).map(Some),
            None => Ok(None),
        }
    }

    fn next_value_seed<S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, Error> {
        let Some((key, value)) = self.next.take() else { return Err(Error::custom("value is missing")) };
        *self.current = Some(key);
        let value = seed.deserialize(value)?;
        *self.current = None;
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use serde::de::DeserializeOwned;
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::*;

    /// What `decode_args` reported when it was built on `serde_path_to_error`: the value, or the message and argument.
    fn reference<A: DeserializeOwned + Serialize>(args: Value) -> Result<Value, (String, Option<String>)> {
        let args = if args.is_null() { json!({}) } else { args };
        match serde_path_to_error::deserialize::<_, A>(args) {
            Ok(args) => Ok(serde_json::to_value(args).unwrap()),
            Err(e) => {
                let argument = match e.path().iter().next() {
                    Some(serde_path_to_error::Segment::Map { key }) => Some(key.clone()),
                    None => missing_field(&e.inner().to_string()),
                    Some(_) => None,
                };
                Err((format!("Invalid args for f: {}", e.inner()), argument))
            }
        }
    }

    fn decoded<A: DeserializeOwned + Serialize>(args: Value) -> Result<Value, (String, Option<String>)> {
        match super::super::decode_args::<A>("f", args) {
            Ok(args) => Ok(serde_json::to_value(args).unwrap()),
            Err(e) => {
                let e = e.downcast::<InvalidArgs>().unwrap();
                assert!(!e.uncoded);
                Err((e.message, e.argument))
            }
        }
    }

    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct All {
        text: String,
        page_size: u32,
        #[serde(skip_serializing_if = "Option::is_none")]
        limit: Option<i64>,
        #[serde(default)]
        ratio: f32,
        #[serde(default, rename = "in", alias = "within")]
        nested: Option<Nested>,
        #[serde(default)]
        kinds: Vec<Kind>,
    }

    #[derive(Serialize, Deserialize)]
    struct Nested {
        x: u8,
        list: Vec<(i32, bool)>,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    enum Kind {
        Plain,
        Sized { size: u8 },
        One(String),
    }

    #[derive(Serialize, Deserialize)]
    struct Empty {}

    #[test]
    fn decodes_and_reports_errors_as_serde_path_to_error_did() {
        let values = [
            json!(null),
            json!(true),
            json!(0),
            json!(7),
            json!(-3),
            json!(300),
            json!(4_294_967_296_u64),
            json!(u64::MAX),
            json!(1.5),
            json!(1e39),
            json!(""),
            json!("plain"),
            json!([]),
            json!(["plain", { "sized": { "size": 3 } }, { "one": "x" }]),
            json!(["plain", { "sized": { "size": 300 } }]),
            json!([{ "sized": {} }]),
            json!([{ "other": 1 }]),
            json!([{ "one": "x", "plain": null }]),
            json!({}),
            json!({ "x": 1 }),
            json!({ "x": 1, "list": [[1, true], [2, false]], "extra": [1, { "a": 2 }] }),
            json!({ "x": 1, "list": [[1, true], [2]] }),
            json!({ "x": 1, "list": [[1, true], [2, false, 3]] }),
            json!({ "x": 1, "list": [[1, "no"]] }),
            json!({ "x": -1, "list": [] }),
            json!([1, []]),
        ];
        let valid = json!({ "text": "t", "pageSize": 3 });
        let mut cases = vec![valid.clone(), json!({ "text": "t" }), json!({ "pageSize": 1 }), json!({ "other": 1 })];
        for value in &values {
            // As the arguments, as each argument, and in positional arguments of every length.
            cases.push(value.clone());
            for name in ["text", "pageSize", "limit", "ratio", "in", "within", "kinds", "unknown"] {
                let mut args = valid.clone();
                args[name] = value.clone();
                cases.push(args);
                cases.push(json!({ name: value }));
            }
            let positional = [json!("t"), json!(3), json!(1), json!(0.5), json!(null), json!([]), json!(1)];
            for n in 0..positional.len() {
                let mut args = positional[..n].to_vec();
                args.push(value.clone());
                cases.push(json!(args));
            }
        }
        // Both names of one argument.
        cases.push(json!({ "text": "t", "pageSize": 3, "in": null, "within": null }));
        let mut failed = 0;
        for args in cases {
            assert_eq!(decoded::<All>(args.clone()), reference::<All>(args.clone()), "{args}");
            assert_eq!(decoded::<Empty>(args.clone()), reference::<Empty>(args.clone()), "{args}");
            failed += usize::from(decoded::<All>(args).is_err());
        }
        assert!(failed > 100, "{failed}");
    }
}
