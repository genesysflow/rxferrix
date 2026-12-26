//! Encoding a struct's fields and an enum's variants: what the macros emit in place of `#[derive(Serialize)]`, for the
//! same reason as [`fields`](super::fields).

use serde::ser::{Serialize, SerializeStruct, Serializer};

use super::Named;

/// A field to encode: a reference to it, or [`Unless`].
#[doc(hidden)]
pub trait WriteField {
    fn skipped(&self) -> bool;
    fn write<S: SerializeStruct>(&self, name: &'static str, out: &mut S) -> Result<(), S::Error>;
}

impl<T: Serialize> WriteField for &T {
    #[inline]
    fn skipped(&self) -> bool {
        false
    }

    #[inline]
    fn write<S: SerializeStruct>(&self, name: &'static str, out: &mut S) -> Result<(), S::Error> {
        out.serialize_field(name, *self)
    }
}

/// A field with `#[serde(skip_serializing_if = "..")]`, and whether to skip it.
pub struct Unless<'a, T>(pub &'a T, pub bool);

impl<T: Serialize> WriteField for Unless<'_, T> {
    #[inline]
    fn skipped(&self) -> bool {
        self.1
    }

    #[inline]
    fn write<S: SerializeStruct>(&self, name: &'static str, out: &mut S) -> Result<(), S::Error> {
        if self.1 { out.skip_field(name) } else { out.serialize_field(name, self.0) }
    }
}

/// The fields of a struct, in declaration order: a tuple of [`WriteField`]s.
#[doc(hidden)]
pub trait WriteFields {
    fn count(&self) -> usize;
    fn write_all<N: Named, S: SerializeStruct>(&self, out: &mut S) -> Result<(), S::Error>;
}

macro_rules! write_fields {
    ($($t:ident $value:ident $index:tt),*) => {
        impl<$($t: WriteField),*> WriteFields for ($($t,)*) {
            #[inline]
            fn count(&self) -> usize {
                0 $(+ usize::from(!self.$index.skipped()))*
            }

            #[inline]
            fn write_all<N: Named, S: SerializeStruct>(&self, _out: &mut S) -> Result<(), S::Error> {
                $(self.$index.write(N::FIELDS[$index], _out)?;)*
                Ok(())
            }
        }
    };
}
each_arity!(write_fields);

/// Encodes the struct `N` from its fields, as `#[derive(Serialize)]` would. The struct itself only says which one it is:
/// without type arguments in the call, the compiler reports a field that isn't `Serialize` at that field.
#[inline]
pub fn serialize_fields<N: Named, F: WriteFields, S: Serializer>(
    _: &N,
    serializer: S,
    fields: F,
) -> Result<S::Ok, S::Error> {
    let mut out = serializer.serialize_struct(N::NAME, fields.count())?;
    fields.write_all::<N, S::SerializeStruct>(&mut out)?;
    out.end()
}

/// Encodes the variant at `index` of an enum whose variants are all units, given their JSON names.
pub fn serialize_unit_enum<S: Serializer>(
    serializer: S,
    name: &'static str,
    variants: &[&'static str],
    index: u32,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_unit_variant(name, index, variants[index as usize])
}
