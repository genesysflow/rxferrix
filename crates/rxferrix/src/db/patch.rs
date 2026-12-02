//! Typed patches: [`Patch`] and the [`patch!`](crate::patch!) macro, for [`MutationDb::patch`](crate::MutationDb::patch).
//!
//! ```ignore
//! ctx.db.patch(member.id, patch!(Member { last_read_at: ctx.now() })).await?;
//! ```
//!
//! Field names and value types are checked at compile time against the table's field handles
//! (`Member::last_read_at: Field<Member, f64>`), and each value is written under the field's JSON name, the way the
//! table stores it.

use std::marker::PhantomData;

use serde_json::{Map, Value};

use crate::schema::Field;

/// Changes to some fields of a document of table `T`. Build it with [`patch!`](crate::patch!) or [`Patch::set`].
#[must_use = "a patch does nothing until it is passed to `ctx.db.patch`"]
pub struct Patch<T> {
    fields: Map<String, Value>,
    error: Option<String>,
    _p: PhantomData<fn() -> T>,
}

impl<T> Patch<T> {
    /// A patch that changes nothing.
    pub fn new() -> Self {
        Patch { fields: Map::new(), error: None, _p: PhantomData }
    }

    /// Sets `field` to `value`. `None` sets an `Option` field to null; a plain value is accepted for an `Option`
    /// field too (`Some` is implied), and a `&str` for a `String` field (see [`PatchValue`]).
    pub fn set<V>(mut self, field: Field<T, V>, value: impl PatchValue<V>) -> Self {
        if self.fields.contains_key(field.name()) {
            self.error.get_or_insert_with(|| format!("field `{}` is set twice", field.name()));
            return self;
        }
        // Serialized the way the table stores the field (its `#[serde(with)]` too); a field a patch can't set
        // (`#[serde(flatten)]`, `skip`) has no serializer and fails here, with an error that names it.
        match field.serialize(&value.into_field_value()) {
            Ok(value) => {
                self.fields.insert(field.name().to_owned(), value);
            }
            Err(e) => {
                self.error.get_or_insert_with(|| match field.unpatchable_reason() {
                    Some(reason) => reason.to_owned(),
                    None => format!("field `{}`: {e}", field.name()),
                });
            }
        }
        self
    }

    /// Whether the patch changes no field (and no `set` failed: a failed one surfaces in `ctx.db.patch`).
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty() && self.error.is_none()
    }
}

impl<T> Default for Patch<T> {
    fn default() -> Self {
        Patch::new()
    }
}

impl<T> Clone for Patch<T> {
    fn clone(&self) -> Self {
        Patch { fields: self.fields.clone(), error: self.error.clone(), _p: PhantomData }
    }
}

impl<T> std::fmt::Debug for Patch<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("Patch");
        debug.field("fields", &self.fields);
        if let Some(error) = &self.error {
            debug.field("error", error);
        }
        debug.finish()
    }
}

/// A value [`Patch::set`] accepts for a field of type `V`: a `V`, a plain value for an `Option` field (`Some` is
/// implied), or a `&str` for a `String` field. Narrower than `Into<V>` on purpose: an integer literal then takes the
/// field's type (`patch!(Counter { n: 0 })` on a `u32` field), as in a struct literal.
///
/// Unlike a struct literal, the field's type doesn't flow into the value: `Default::default()`, `x.into()`,
/// `iter.collect()` or `serde_json::from_value(v)?` need their type written out (`String::default()`,
/// `x.collect::<Vec<_>>()`). A `&String` or an `Option<&str>` isn't accepted either: write `s.clone()`,
/// `Some("x".to_string())`.
pub trait PatchValue<V> {
    fn into_field_value(self) -> V;
}

impl<V> PatchValue<V> for V {
    fn into_field_value(self) -> V {
        self
    }
}

impl<V> PatchValue<Option<V>> for V {
    fn into_field_value(self) -> Option<V> {
        Some(self)
    }
}

impl PatchValue<String> for &str {
    fn into_field_value(self) -> String {
        self.to_owned()
    }
}

impl PatchValue<Option<String>> for &str {
    fn into_field_value(self) -> Option<String> {
        Some(self.to_owned())
    }
}

/// What [`MutationDb::patch`](crate::MutationDb::patch) accepts for table `T`: a typed [`Patch<T>`], or a JSON object
/// keyed by the fields' JSON names (`json!({ "completedAt": null })`).
pub trait IntoPatch<T> {
    fn into_patch(self) -> crate::Result<Map<String, Value>>;
}

impl<T> IntoPatch<T> for Patch<T> {
    fn into_patch(self) -> crate::Result<Map<String, Value>> {
        match self.error {
            Some(e) => Err(anyhow::anyhow!("the patch could not be serialized ({e}); nothing was written")),
            None => Ok(self.fields),
        }
    }
}

impl<T> IntoPatch<T> for Value {
    fn into_patch(self) -> crate::Result<Map<String, Value>> {
        match self {
            Value::Object(map) => Ok(map),
            _ => Err(anyhow::anyhow!("patch must be a JSON object")),
        }
    }
}

impl<T> IntoPatch<T> for Map<String, Value> {
    fn into_patch(self) -> crate::Result<Map<String, Value>> {
        Ok(self)
    }
}

/// A typed patch for [`MutationDb::patch`](crate::MutationDb::patch): `patch!(Table { field: value, ... })`.
///
/// ```ignore
/// ctx.db.patch(id, patch!(Todo { done, completed_at: done.then(|| ctx.now()) })).await?;
/// ```
///
/// Each field must be a field of the table and each value must have that field's type (or be a [`PatchValue`] of it:
/// a plain value for an `Option`, a `&str` for a `String`), or the call doesn't compile. The system fields `_id` and
/// `_creation_time` compile but can't be written: the patch fails. So does a field named twice. `field` alone is shorthand for `field: field`. The table may be a path
/// (`patch!(model::Member { ... })`).
///
/// A field the table doesn't have is a compile error:
///
/// ```compile_fail
/// use rxferrix::prelude::*;
/// #[table(name = "todos")]
/// pub struct Todo { pub text: String, pub done: bool }
/// #[mutation]
/// pub async fn check(ctx: &MutationCtx, id: Id<Todo>) -> Result<()> {
///     ctx.db.patch(id, patch!(Todo { finished: true })).await   // error: no `Todo::finished`
/// }
/// # fn main() {}
/// ```
///
/// So is a value of the wrong type:
///
/// ```compile_fail
/// use rxferrix::prelude::*;
/// #[table(name = "todos")]
/// pub struct Todo { pub text: String, pub done: bool }
/// #[mutation]
/// pub async fn check(ctx: &MutationCtx, id: Id<Todo>) -> Result<()> {
///     ctx.db.patch(id, patch!(Todo { done: "yes" })).await   // error: `&str: PatchValue<bool>` is not satisfied
/// }
/// # fn main() {}
/// ```
///
/// And so is a patch for another table:
///
/// ```compile_fail
/// use rxferrix::prelude::*;
/// #[table(name = "todos")]
/// pub struct Todo { pub text: String, pub done: bool }
/// #[table(name = "notes")]
/// pub struct Note { pub text: String }
/// #[mutation]
/// pub async fn check(ctx: &MutationCtx, id: Id<Todo>) -> Result<()> {
///     ctx.db.patch(id, patch!(Note { text: "x" })).await   // error: `Patch<Note>: IntoPatch<Todo>` is not satisfied
/// }
/// # fn main() {}
/// ```
///
/// The same mutation with a correct patch compiles:
///
/// ```
/// use rxferrix::prelude::*;
/// #[table(name = "todos")]
/// pub struct Todo { pub text: String, pub done: bool }
/// #[mutation]
/// pub async fn check(ctx: &MutationCtx, id: Id<Todo>) -> Result<()> {
///     ctx.db.patch(id, patch!(Todo { done: true, text: "checked" })).await
/// }
/// # fn main() {}
/// ```
#[macro_export]
macro_rules! patch {
    ($table:path { $($field:ident $(: $value:expr)?),* $(,)? }) => {
        $crate::Patch::<$table>::new()
            $(.set(<$table>::$field, $crate::__patch_value!($field $(: $value)?)))*
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __patch_value {
    ($field:ident) => {
        $field
    };
    ($field:ident : $value:expr) => {
        $value
    };
}
