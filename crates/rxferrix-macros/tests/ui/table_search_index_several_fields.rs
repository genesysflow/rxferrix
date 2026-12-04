#![allow(unused_imports, unused_variables)]
use rxferrix::prelude::*;
use rxferrix_macros::*;

#[table]
#[search_index(search_all, search = [title, body])]
pub struct Article { pub title: String, pub body: String }

fn main() {}
