//! The checks behind `#[validate(..)]` on a function's arguments (docs/CONTRACT.md §1.3). The macros call these on the
//! decoded arguments, before the function runs; a failed check is a [`UserError`] (`invalid_argument` unless the
//! attribute sets a `code`), with `{ "argument": "<name>" }` as its data.
//!
//! Each rule takes its value through a trait, so `Option<T>` works wherever `T` does: `None` passes every check. A
//! rule on a type it doesn't apply to is a compile error at the rule:
//!
//! ```compile_fail,E0277
//! use rxferrix::prelude::*;
//! #[mutation]
//! pub async fn f(_ctx: &MutationCtx, #[validate(trim)] n: u32) -> Result<()> { Ok(()) }   // error: `Trim` for `u32`
//! # fn main() {}
//! ```
//!
//! ```
//! use rxferrix::prelude::*;
//! #[mutation]
//! pub async fn f(_ctx: &MutationCtx, #[validate(trim, non_empty)] name: Option<String>) -> Result<()> { Ok(()) }
//! # fn main() {}
//! ```

use std::fmt::Display;
use std::ops::{Bound, RangeBounds};
use std::sync::OnceLock;

use crate::UserError;

/// The code of a failed check, unless the attribute sets its own.
pub const DEFAULT_CODE: &str = "invalid_argument";

/// Which argument a check is for, and the error it gives.
pub struct Rule {
    /// The argument's name as the client sends it (`displayName`).
    pub argument: &'static str,
    pub code: Option<&'static str>,
    pub message: Option<&'static str>,
}

impl Rule {
    fn fail(&self, default_message: impl FnOnce() -> String) -> crate::Error {
        let message = self.message.map(str::to_string).unwrap_or_else(default_message);
        UserError::new(self.code.unwrap_or(DEFAULT_CODE), message)
            .with_data(serde_json::json!({ "argument": self.argument }))
            .into()
    }
}

/// `trim`: a `String`, or an `Option<String>`.
#[diagnostic::on_unimplemented(
    message = "`#[validate(trim)]` doesn't apply to `{Self}`",
    label = "`trim` takes a `String` or an `Option<String>`"
)]
pub trait Trim {
    fn trim_in_place(&mut self);
}

impl Trim for String {
    fn trim_in_place(&mut self) {
        let end = self.trim_end().len();
        self.truncate(end);
        let start = self.len() - self.trim_start().len();
        self.drain(..start);
    }
}

impl<T: Trim> Trim for Option<T> {
    fn trim_in_place(&mut self) {
        if let Some(value) = self {
            value.trim_in_place();
        }
    }
}

pub fn trim(value: &mut impl Trim) {
    value.trim_in_place();
}

/// `non_empty` and `length(..)`: a string (counted in characters) or a list (in items), or an `Option` of one.
#[diagnostic::on_unimplemented(
    message = "`#[validate(length(..))]` / `#[validate(non_empty)]` don't apply to `{Self}`",
    label = "these take a `String` (its length in characters), a `Vec` (in items), `Bytes`, or an `Option` of one"
)]
pub trait Length {
    /// What the length counts, plural: "characters", "items".
    const UNIT: &'static str;
    /// The length, or `None` for an absent value (which passes).
    fn length(&self) -> Option<usize>;
}

impl Length for String {
    const UNIT: &'static str = "characters";
    fn length(&self) -> Option<usize> {
        Some(self.chars().count())
    }
}

impl<T> Length for Vec<T> {
    const UNIT: &'static str = "items";
    fn length(&self) -> Option<usize> {
        Some(self.len())
    }
}

impl Length for crate::Bytes {
    const UNIT: &'static str = "bytes";
    fn length(&self) -> Option<usize> {
        Some(self.0.len())
    }
}

impl<T: Length> Length for Option<T> {
    const UNIT: &'static str = T::UNIT;
    fn length(&self) -> Option<usize> {
        self.as_ref().and_then(Length::length)
    }
}

/// `non_empty`: at least one character (after `trim`, if it comes first) or item.
pub fn non_empty<V: Length>(value: &V, rule: &Rule) -> crate::Result<()> {
    match value.length() {
        Some(0) => Err(rule.fail(|| format!("{} can't be empty", rule.argument))),
        _ => Ok(()),
    }
}

/// `length(min..=max)` and the other range forms.
pub fn length<V: Length>(value: &V, range: impl RangeBounds<usize>, rule: &Rule) -> crate::Result<()> {
    let Some(len) = value.length() else { return Ok(()) };
    if range.contains(&len) {
        return Ok(());
    }
    let min = match range.start_bound() {
        Bound::Included(&n) => Some(n),
        Bound::Excluded(&n) => Some(n.saturating_add(1)),
        Bound::Unbounded => None,
    };
    let max = match range.end_bound() {
        Bound::Included(&n) => Some(n),
        Bound::Excluded(&n) => Some(n.saturating_sub(1)),
        Bound::Unbounded => None,
    };
    let unit = |n: usize| if n == 1 { V::UNIT.strip_suffix('s').unwrap_or(V::UNIT) } else { V::UNIT };
    Err(rule.fail(|| {
        let argument = rule.argument;
        match (min, max) {
            (Some(min), Some(max)) if min == max => format!("{argument} must have exactly {min} {}", unit(min)),
            (Some(min), Some(max)) => format!("{argument} must have {min} to {max} {}", unit(max)),
            (Some(min), None) => format!("{argument} must have at least {min} {}", unit(min)),
            (None, Some(max)) => format!("{argument} must have at most {max} {}", unit(max)),
            (None, None) => unreachable!("an unbounded range contains every length"),
        }
    }))
}

/// `range(..)`: a number, or an `Option` of one.
#[diagnostic::on_unimplemented(
    message = "`#[validate(range(..))]` doesn't apply to `{Self}`",
    label = "`range` takes a number, or an `Option` of one"
)]
pub trait Bounded {
    type Num: PartialOrd + Display;
    fn num(&self) -> Option<&Self::Num>;
}

macro_rules! bounded {
    ($($t:ty),*) => {$(
        impl Bounded for $t {
            type Num = $t;
            fn num(&self) -> Option<&$t> {
                Some(self)
            }
        }
    )*};
}
bounded!(i8, i16, i32, i64, i128, isize, u8, u16, u32, u64, u128, usize, f32, f64);

impl<T: Bounded> Bounded for Option<T> {
    type Num = T::Num;
    fn num(&self) -> Option<&T::Num> {
        self.as_ref().and_then(Bounded::num)
    }
}

/// `range(min..=max)` and the other range forms. A NaN is outside every range.
pub fn range<V: Bounded>(value: &V, range: impl RangeBounds<V::Num>, rule: &Rule) -> crate::Result<()> {
    let Some(n) = value.num() else { return Ok(()) };
    if range.contains(n) {
        return Ok(());
    }
    Err(rule.fail(|| {
        let bounds = match (range.start_bound(), range.end_bound()) {
            (Bound::Included(lo), Bound::Included(hi)) => format!("between {lo} and {hi}"),
            (lo, hi) => {
                let lo = match lo {
                    Bound::Included(n) => Some(format!("at least {n}")),
                    Bound::Excluded(n) => Some(format!("more than {n}")),
                    Bound::Unbounded => None,
                };
                let hi = match hi {
                    Bound::Included(n) => Some(format!("at most {n}")),
                    Bound::Excluded(n) => Some(format!("less than {n}")),
                    Bound::Unbounded => None,
                };
                lo.into_iter().chain(hi).collect::<Vec<_>>().join(" and ")
            }
        };
        match bounds.as_str() {
            "" => format!("{} must be a number", rule.argument),
            _ => format!("{} must be {bounds}", rule.argument),
        }
    }))
}

/// `pattern = ".."`: a string, or an `Option` of one.
#[diagnostic::on_unimplemented(
    message = "`#[validate(pattern = ..)]` doesn't apply to `{Self}`",
    label = "`pattern` takes a `String` or an `Option<String>`"
)]
pub trait Text {
    fn text(&self) -> Option<&str>;
}

impl Text for String {
    fn text(&self) -> Option<&str> {
        Some(self)
    }
}

impl<T: Text> Text for Option<T> {
    fn text(&self) -> Option<&str> {
        self.as_ref().and_then(Text::text)
    }
}

/// A `pattern`'s regular expression, compiled on first use (the macro has compiled it already, the same way). It must
/// match the whole value.
pub struct Pattern {
    source: &'static str,
    regex: OnceLock<regex_automata::meta::Regex>,
}

/// `source` as a regular expression that matches whole values: parsed, then anchored at both ends as a parsed
/// expression, so no text of the pattern (an unbalanced `)`, a trailing `# comment` in `(?x)` mode) can interact with
/// the anchors. The same parser, defaults and size limit as `regex::Regex::new`.
pub fn whole_value_regex(source: &str) -> Result<regex_automata::meta::Regex, String> {
    use regex_syntax::hir::{Hir, Look};
    let hir = regex_syntax::Parser::new().parse(source).map_err(|e| e.to_string())?;
    let anchored = Hir::concat(vec![Hir::look(Look::Start), hir, Hir::look(Look::End)]);
    regex_automata::meta::Regex::builder().build_from_hir(&anchored).map_err(|e| {
        // "error building NFA", then the reason ("exceeded size limit").
        let mut message = e.to_string();
        let mut source = std::error::Error::source(&e);
        while let Some(cause) = source {
            message = format!("{message}: {cause}");
            source = cause.source();
        }
        message
    })
}

impl Pattern {
    pub const fn new(source: &'static str) -> Pattern {
        Pattern { source, regex: OnceLock::new() }
    }

    fn is_match(&self, text: &str) -> bool {
        let regex = self.regex.get_or_init(|| {
            whole_value_regex(self.source).unwrap_or_else(|e| panic!("#[validate(pattern = {:?})]: {e}", self.source))
        });
        regex.is_match(text)
    }
}

pub fn pattern<V: Text>(value: &V, pattern: &Pattern, rule: &Rule) -> crate::Result<()> {
    match value.text() {
        Some(text) if !pattern.is_match(text) => {
            Err(rule.fail(|| format!("{} is not in the expected format", rule.argument)))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RULE: Rule = Rule { argument: "name", code: None, message: None };

    fn message(result: crate::Result<()>) -> (String, String, serde_json::Value) {
        let err = result.expect_err("the check fails");
        let user = UserError::of(&err).expect("a user error").clone();
        (user.code, user.message, user.data)
    }

    #[test]
    fn trims() {
        let mut s = "  hi there \n".to_string();
        trim(&mut s);
        assert_eq!(s, "hi there");
        let mut o = Some(" x ".to_string());
        trim(&mut o);
        assert_eq!(o.as_deref(), Some("x"));
        let mut none: Option<String> = None;
        trim(&mut none);
        assert_eq!(none, None);
    }

    #[test]
    fn lengths() {
        assert!(length(&"héllo".to_string(), 1..=5, &RULE).is_ok());
        let (code, msg, data) = message(length(&"héllo!".to_string(), 1..=5, &RULE));
        assert_eq!((code.as_str(), msg.as_str()), ("invalid_argument", "name must have 1 to 5 characters"));
        assert_eq!(data, serde_json::json!({ "argument": "name" }));
        assert_eq!(message(length(&String::new(), 1.., &RULE)).1, "name must have at least 1 character");
        assert_eq!(message(length(&vec![1, 2, 3], ..3, &RULE)).1, "name must have at most 2 items");
        assert_eq!(message(length(&"abc".to_string(), 2..=2, &RULE)).1, "name must have exactly 2 characters");
        assert!(length(&None::<String>, 1..=5, &RULE).is_ok());
        assert!(length(&Some(String::new()), 1..=5, &RULE).is_err());
        assert_eq!(message(non_empty(&String::new(), &RULE)).1, "name can't be empty");
        assert!(non_empty(&None::<Vec<u8>>, &RULE).is_ok());
    }

    #[test]
    fn ranges() {
        assert!(range(&5u32, 1..=10, &RULE).is_ok());
        assert_eq!(message(range(&0u32, 1..=10, &RULE)).1, "name must be between 1 and 10");
        assert_eq!(message(range(&10u32, 1..10, &RULE)).1, "name must be at least 1 and less than 10");
        assert_eq!(message(range(&100i64, ..100, &RULE)).1, "name must be less than 100");
        assert_eq!(message(range(&-1.5f64, 0.0.., &RULE)).1, "name must be at least 0");
        assert!(range(&f64::NAN, 0.0.., &RULE).is_err());
        assert!(range(&None::<u8>, 1..=2, &RULE).is_ok());
    }

    #[test]
    fn patterns() {
        static SLUG: Pattern = Pattern::new("[a-z0-9-]+");
        assert!(pattern(&"general-2".to_string(), &SLUG, &RULE).is_ok());
        // The whole value must match, not a part of it.
        assert!(pattern(&"General".to_string(), &SLUG, &RULE).is_err());
        assert!(pattern(&"a b".to_string(), &SLUG, &RULE).is_err());
        assert!(pattern(&None::<String>, &SLUG, &RULE).is_ok());
        static EITHER: Pattern = Pattern::new("a|b");
        assert!(pattern(&"ab".to_string(), &EITHER, &RULE).is_err(), "the alternation is grouped before anchoring");
        // Free-spacing mode: a trailing comment, and literals that only stay apart with their space between them.
        static SPACED: Pattern = Pattern::new("(?x)[a& &b]+  # a, & or b");
        assert!(pattern(&"a&b".to_string(), &SPACED, &RULE).is_ok());
        assert!(pattern(&"a&c".to_string(), &SPACED, &RULE).is_err());
        let custom = Rule { argument: "name", code: Some("bad_slug"), message: Some("Use a-z, 0-9 and dashes") };
        let (code, msg, _) = message(pattern(&"A".to_string(), &SLUG, &custom));
        assert_eq!((code.as_str(), msg.as_str()), ("bad_slug", "Use a-z, 0-9 and dashes"));
    }
}
