//! 64-bit integers and JavaScript: a JSON number is a double in a TypeScript client, exact as an integer only up to
//! 2^53 − 1 (`Number.MAX_SAFE_INTEGER`, 9 007 199 254 740 991). An `i64` or `u64` past it (a snowflake id, an external
//! API's id, nanoseconds) arrives rounded, and `JSON.parse` doesn't say so.
//!
//! - [`I64String`] / [`U64String`]: an integer sent as a JSON string (`"9007199254740993"`), `string` in the generated
//!   TypeScript, for values that may grow past 2^53.
//! - In `--dev`, a function that returns an integer past 2^53 − 1 to a client logs a warning ([`warn_unsafe_integers`]),
//!   at most once a minute per function.

use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;

use crate::guard::Origin;

/// The largest integer a JavaScript number holds exactly: 2^53 − 1 (`Number.MAX_SAFE_INTEGER`).
pub const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

macro_rules! string_integer {
    ($(#[$doc:meta])* $name:ident($int:ty), $example:literal) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(pub $int);

        impl $name {
            pub fn get(self) -> $int {
                self.0
            }
        }

        impl From<$int> for $name {
            fn from(v: $int) -> Self {
                $name(v)
            }
        }

        impl From<$name> for $int {
            fn from(v: $name) -> Self {
                v.0
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Debug::fmt(&self.0, f)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }

        impl FromStr for $name {
            type Err = std::num::ParseIntError;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                s.parse().map($name)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(&self.0)
            }
        }

        /// Only a string of the integer (as `str::parse` reads it): a JSON number is refused, so each value has one
        /// form, the one the TypeScript type (`string`) promises.
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct V;
                impl Visitor<'_> for V {
                    type Value = $name;

                    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                        write!(f, "{} as a string, e.g. \"{}\"", stringify!($int), $example)
                    }

                    fn visit_str<E: de::Error>(self, s: &str) -> Result<$name, E> {
                        s.parse().map($name).map_err(|e| {
                            E::custom(format!("`{s}` is not a valid {}: {e}", stringify!($int)))
                        })
                    }
                }
                deserializer.deserialize_str(V)
            }
        }

        // As ts-rs 12's own `impl_primitives!`: a primitive TS type, the same named and inline.
        impl ts_rs::TS for $name {
            type WithoutGenerics = Self;
            type OptionInnerType = Self;

            fn name(_: &ts_rs::Config) -> String {
                "string".to_string()
            }

            fn inline(cfg: &ts_rs::Config) -> String {
                <Self as ts_rs::TS>::name(cfg)
            }
        }

        impl crate::shape::HasShape for $name {
            fn shape() -> crate::shape::Shape {
                crate::shape::Shape::Text
            }
        }
    };
}

string_integer!(
    /// An `i64` sent as a JSON string (`"-9007199254740993"`), `string` in TypeScript: for integers that may be
    /// larger than a JavaScript number holds exactly (2^53 − 1), such as snowflake ids. See [the module docs](self).
    ///
    /// ```
    /// use rxferrix::I64String;
    /// assert_eq!(serde_json::to_string(&I64String(-9_007_199_254_740_993)).unwrap(), r#""-9007199254740993""#);
    /// assert_eq!(serde_json::from_str::<I64String>(r#""42""#).unwrap(), I64String(42));
    /// assert!(serde_json::from_str::<I64String>("42").is_err());
    /// ```
    ///
    /// In a table it is stored as that string: an index orders it as text (`"10"` before `"9"`), and changing an
    /// existing field from `i64` to `I64String` changes its stored form (a migration).
    I64String(i64),
    "-9007199254740993"
);

string_integer!(
    /// A `u64` sent as a JSON string (`"18446744073709551615"`), `string` in TypeScript: see [`I64String`].
    U64String(u64),
    "18446744073709551615"
);

// ---------------------------------------------------------------------------------------------------------------------
// The `--dev` warning
// ---------------------------------------------------------------------------------------------------------------------

/// The first integer in `value` past [`MAX_SAFE_INTEGER`] in magnitude, as `(JSON path, number)`; the path is like
/// `.items[3].id` (empty for the value itself). Floats (JSON numbers with a fraction or an exponent, as serde_json
/// reads them) don't count: they are already what a client gets.
pub(crate) fn find_unsafe_integer(value: &Value) -> Option<(String, String)> {
    fn walk(value: &Value, path: &mut String) -> Option<String> {
        match value {
            Value::Number(n) => {
                let unsafe_int = match (n.as_u64(), n.as_i64()) {
                    (Some(u), _) => u > MAX_SAFE_INTEGER,
                    (None, Some(i)) => i.unsigned_abs() > MAX_SAFE_INTEGER,
                    (None, None) => false,
                };
                unsafe_int.then(|| n.to_string())
            }
            Value::Array(items) => items.iter().enumerate().find_map(|(i, item)| {
                let len = path.len();
                path.push_str(&format!("[{i}]"));
                let found = walk(item, path);
                if found.is_none() {
                    path.truncate(len);
                }
                found
            }),
            Value::Object(map) => map.iter().find_map(|(key, item)| {
                let len = path.len();
                path.push('.');
                path.push_str(key);
                let found = walk(item, path);
                if found.is_none() {
                    path.truncate(len);
                }
                found
            }),
            _ => None,
        }
    }
    let mut path = String::new();
    walk(value, &mut path).map(|n| (path, n))
}

/// At most one warning per function per [`WARN_EVERY`].
const WARN_EVERY: Duration = Duration::from_secs(60);

/// When each function was last warned about (per process: the apps of one process share it, and the warning is a
/// development aid, so one warning a minute for a function is enough whichever app ran it).
struct RateLimiter {
    last: Mutex<HashMap<String, Instant>>,
}

impl RateLimiter {
    fn new() -> Self {
        RateLimiter { last: Mutex::new(HashMap::new()) }
    }

    /// Whether `path` may be warned about at `now` (then it can't again until [`WARN_EVERY`] later).
    fn allow(&self, path: &str, now: Instant) -> bool {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        match last.get(path) {
            Some(at) if now.saturating_duration_since(*at) < WARN_EVERY => false,
            _ => {
                last.insert(path.to_string(), now);
                true
            }
        }
    }
}

static WARNED: LazyLock<RateLimiter> = LazyLock::new(RateLimiter::new);

/// In `--dev`, warn when a function returns a client an integer that a JavaScript number can't hold exactly: a
/// `tracing` warning, and a `[WARN]` line in the call's log lines (which reach the client's console in `--dev` and
/// the dashboard's logs). Only calls from clients (not `ctx.run_*`, the scheduler, or `_system/` functions, whose
/// outputs go to rxferrix itself and the dashboard), and at most once a minute per function.
pub(crate) fn warn_unsafe_integers(
    dev: bool,
    origin: Origin,
    path: &str,
    value: Option<&Value>,
    log_lines: &mut Vec<String>,
) {
    if !dev || origin != Origin::Client || crate::private::is_system_path(path) {
        return;
    }
    let Some((at, number)) = value.and_then(find_unsafe_integer) else { return };
    if !WARNED.allow(path, Instant::now()) {
        return;
    }
    let warning = unsafe_integer_warning(path, &at, &number);
    tracing::warn!(path, "{warning}");
    log_lines.push(format!("[WARN] {warning}"));
}

fn unsafe_integer_warning(path: &str, at: &str, number: &str) -> String {
    let at = if at.is_empty() { String::new() } else { format!(" at `{at}`") };
    format!(
        "`{path}` returned the integer {number}{at}, beyond 2^53 - 1 (Number.MAX_SAFE_INTEGER): a JavaScript client \
         reads it rounded. Send such values as strings (rxferrix::I64String / U64String). (--dev only; at most once a \
         minute per function)"
    )
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn finds_integers_past_2_pow_53() {
        let max = MAX_SAFE_INTEGER as i64;
        for fine in [json!(null), json!(max), json!(-max), json!(1.5e300), json!(9007199254740993.0), json!("123")] {
            assert_eq!(find_unsafe_integer(&fine), None, "{fine}");
        }
        assert_eq!(find_unsafe_integer(&json!(max + 1)), Some((String::new(), "9007199254740992".into())));
        assert_eq!(find_unsafe_integer(&json!(-max - 1)), Some((String::new(), "-9007199254740992".into())));
        assert_eq!(find_unsafe_integer(&json!(i64::MIN)), Some((String::new(), i64::MIN.to_string())));
        assert_eq!(find_unsafe_integer(&json!(u64::MAX)), Some((String::new(), u64::MAX.to_string())));
        let nested = json!({ "a": 1, "items": [{ "id": 2 }, { "id": u64::MAX, "other": max + 5 }] });
        assert_eq!(find_unsafe_integer(&nested), Some((".items[1].id".into(), u64::MAX.to_string())));
    }

    #[test]
    fn warns_once_a_minute_per_function() {
        let limiter = RateLimiter::new();
        let t0 = Instant::now();
        assert!(limiter.allow("m:a", t0));
        assert!(!limiter.allow("m:a", t0 + Duration::from_secs(59)));
        assert!(limiter.allow("m:b", t0 + Duration::from_secs(1)), "per function");
        assert!(limiter.allow("m:a", t0 + Duration::from_secs(60)));
    }

    #[test]
    fn only_client_calls_in_dev_and_not_system_functions() {
        let big = json!({ "id": u64::MAX });
        let lines = |dev, origin, path: &str| {
            let mut lines = Vec::new();
            warn_unsafe_integers(dev, origin, path, Some(&big), &mut lines);
            lines
        };
        assert!(lines(false, Origin::Client, "precision_tests:prod").is_empty());
        assert!(lines(true, Origin::Server, "precision_tests:server").is_empty());
        assert!(lines(true, Origin::Client, "_system/scheduler:jobs").is_empty());
        let warned = lines(true, Origin::Client, "precision_tests:dev");
        assert_eq!(warned.len(), 1);
        assert!(
            warned[0].starts_with("[WARN] `precision_tests:dev` returned the integer 18446744073709551615 at `.id`")
        );
        assert!(lines(true, Origin::Client, "precision_tests:dev").is_empty(), "rate-limited");
    }

    #[test]
    fn string_integers_round_trip_as_strings() {
        assert_eq!(serde_json::to_value(U64String(u64::MAX)).unwrap(), json!("18446744073709551615"));
        assert_eq!(serde_json::from_value::<U64String>(json!("18446744073709551615")).unwrap(), U64String(u64::MAX));
        assert_eq!(serde_json::to_value(I64String(i64::MIN)).unwrap(), json!(i64::MIN.to_string()));
        for bad in [json!(5), json!("x"), json!("-1"), json!(" 1"), json!(null)] {
            assert!(serde_json::from_value::<U64String>(bad.clone()).is_err(), "{bad}");
        }
        let err = serde_json::from_value::<I64String>(json!(5)).unwrap_err().to_string();
        assert!(err.contains("expected i64 as a string"), "{err}");
        assert_eq!(<I64String as ts_rs::TS>::inline(&ts_rs::Config::default()), "string");
        assert_eq!(<Option<U64String> as ts_rs::TS>::inline(&ts_rs::Config::default()), "string | null");
        assert_eq!(<U64String as crate::shape::HasShape>::shape(), crate::shape::Shape::Text);
    }
}
