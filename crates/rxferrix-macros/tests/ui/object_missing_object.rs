//! A field whose type has no `#[object]` is named at the field, not only at the macro.
#![allow(unused_imports)]
use rxferrix::prelude::*;
use rxferrix_macros::*;

pub struct Inner;

#[object]
pub struct Outer {
    pub count: u32,
    pub inner: Inner,
}

fn main() {}
