//! Snapshot tests of the expansions (reviewed against CONTRACT.md §3). Type-checking and runtime behaviour are
//! covered by `tests/expand.rs` (against the mock runtime in `tests/mock`) and `tests/ui` (compile-fail).

use proc_macro2::TokenStream;
use quote::quote;

use crate::app::{expand_app, expand_test};
use crate::function::{FnKind, expand_function};
use crate::object::expand_object;
use crate::table::expand_table;

fn pretty(tokens: TokenStream) -> String {
    let file: syn::File = syn::parse2(tokens).expect("expansion parses as a file");
    prettyplease::unparse(&file)
}

fn table(attr: TokenStream, item: TokenStream) -> String {
    pretty(expand_table(attr, item).expect("expansion succeeds"))
}

fn func(kind: FnKind, internal: bool, item: TokenStream) -> String {
    pretty(expand_function(kind, internal, TokenStream::new(), item).expect("expansion succeeds"))
}

fn table_err(attr: TokenStream, item: TokenStream) -> String {
    let err = expand_table(attr, item).expect_err("expansion fails");
    err.into_iter().map(|e| e.to_string()).collect::<Vec<_>>().join("\n")
}

fn func_err(kind: FnKind, attr: TokenStream, item: TokenStream) -> String {
    let err = expand_function(kind, false, attr, item).expect_err("expansion fails");
    err.into_iter().map(|e| e.to_string()).collect::<Vec<_>>().join("\n")
}

// ----------------------------------------------------------------------------------------------- #[table]

#[test]
fn table_contract_example() {
    insta::assert_snapshot!(table(
        quote!(name = "todos"),
        quote! {
            #[index(by_done = [done, created_by])]
            pub struct Todo { pub text: String, pub done: bool, pub created_by: Option<String> }
        }
    ));
}

#[test]
fn table_default_name_docs_renames_and_extra_attrs() {
    insta::assert_snapshot!(table(
        quote!(),
        quote! {
            /// A todo item.
            ///
            /// Second paragraph.
            #[index(by_owner = [owner_id])]
            #[derive(PartialEq)]
            #[index(by_owner_and_due = [owner_id, due_at], by_label = [r#type])]
            #[serde(deny_unknown_fields)]
            pub(crate) struct TodoItem {
                /// The owner.
                #[serde(rename = "owner")]
                pub owner_id: String,
                pub due_at: Option<f64>,
                pub r#type: String,
                #[serde(default)]
                pub tags: Vec<String>,
            }
        }
    ));
}

#[test]
fn table_existing_camel_case_rename_all_is_deduplicated() {
    insta::assert_snapshot!(table(
        quote!(),
        quote! {
            #[serde(rename_all = "camelCase", deny_unknown_fields)]
            #[ts(rename_all = "camelCase")]
            #[cfg(feature = "x")]
            struct User { name: String }
        }
    ));
}

#[test]
fn table_errors() {
    insta::assert_snapshot!(
        "table_err_enum",
        table_err(
            quote!(),
            quote!(
                enum E {
                    A,
                }
            )
        ),
    );
    insta::assert_snapshot!(
        "table_err_tuple",
        table_err(
            quote!(),
            quote!(
                struct T(u32);
            )
        )
    );
    insta::assert_snapshot!(
        "table_err_unit",
        table_err(
            quote!(),
            quote!(
                struct T;
            )
        )
    );
    insta::assert_snapshot!(
        "table_err_generic",
        table_err(
            quote!(),
            quote!(
                struct T<X> {
                    x: X,
                }
            )
        )
    );
    insta::assert_snapshot!(
        "table_err_bad_arg",
        table_err(
            quote!(nme = "x"),
            quote!(
                struct T {
                    x: u32,
                }
            )
        )
    );
    insta::assert_snapshot!(
        "table_err_indexes",
        table_err(
            quote!(),
            quote! {
                #[index(by_x = [x], by_x = [x], by_id = [x], by_creation_time = [x])]
                #[index(by_missing = [nope], by_dup = [x, x], by_empty = [], by_sys = [_creation_time], x = [x])]
                struct T { x: u32 }
            }
        )
    );
    insta::assert_snapshot!(
        "table_err_serde",
        table_err(
            quote!(),
            quote! {
                #[derive(Serialize, serde::Deserialize, Clone, PartialEq)]
                #[serde(rename_all = "snake_case")]
                #[serde(crate = "serde")]
                struct T { _id: String, #[serde(rename = "_x")] a: u32, #[serde(rename = "b")] c: u32, b: u32 }
            }
        )
    );
}

#[test]
fn table_search_and_vector_indexes() {
    insta::assert_snapshot!(table(
        quote!(name = "messages"),
        quote! {
            #[index(by_channel = [channel])]
            #[search_index(search_body, search = body, filter = [channel, author_name])]
            #[vector_index(by_embedding, field = embedding, dims = 1536, filter = [channel])]
            #[search_index(search_title, search = title)]
            #[cfg(feature = "x")]
            pub struct Message {
                pub channel: String,
                pub body: String,
                pub title: Option<String>,
                #[serde(rename = "author")]
                pub author_name: Option<String>,
                pub embedding: Option<Vec<f32>>,
            }
        }
    ));
}

#[test]
fn table_aggregates() {
    insta::assert_snapshot!(table(
        quote!(name = "orders"),
        quote! {
            #[index(by_customer = [customer])]
            #[aggregate(by_customer_day, group = [customer, day], sum = [amount, quantity])]
            #[aggregate(total, sum = [amount])]
            #[aggregate(count_only)]
            pub struct Order {
                pub customer: String,
                pub day: String,
                pub amount: f64,
                #[serde(rename = "qty")]
                pub quantity: Option<i64>,
            }
        }
    ));
}

#[test]
fn table_search_tokenizers_and_vector_kinds() {
    insta::assert_snapshot!(table(
        quote!(),
        quote! {
            #[search_index(s_porter, search = body, tokenizer = "porter", language = "english")]
            #[search_index(s_porter_keep, search = body, tokenizer = "porter", diacritics = "keep")]
            #[search_index(s_trigram, search = body, filter = [channel], tokenizer = "trigram")]
            #[search_index(s_plain, search = title, tokenizer = "unicode61", diacritics = "remove")]
            #[search_index(s_ro, search = body, tokenizer = "snowball", language = "romanian")]
            #[search_index(s_fr_keep, search = body, language = "french", tokenizer = "snowball", diacritics = "keep")]
            #[vector_index(v_hnsw, field = embedding, dims = 4, kind = "hnsw")]
            #[vector_index(v_tuned, field = embedding, dims = 4, kind = "hnsw", m = 32, ef_construction = 400, ef_search = 64)]
            #[vector_index(v_ef, field = embedding, dims = 4, ef_search = 20, kind = "hnsw")]
            #[vector_index(v_exact, field = embedding, dims = 4, filter = [channel], kind = "exact")]
            struct Doc { channel: String, body: String, title: Option<String>, embedding: Vec<f32> }
        }
    ));
}

#[test]
fn table_search_tokenizer_errors() {
    insta::assert_snapshot!(
        "table_err_search_tokenizers",
        table_err(
            quote!(),
            quote! {
                #[search_index(s1, search = text, tokenizer = "snowball")]
                #[search_index(s1b, search = text, tokenizer = "snowball", language = "klingon")]
                #[search_index(s1c, search = text, tokenizer = "trigram", language = "french")]
                #[search_index(s2, search = text, language = "english")]
                #[search_index(s3, search = text, tokenizer = "porter", language = "french")]
                #[search_index(s4, search = text, diacritics = "strip")]
                #[search_index(s5, search = text, tokenizer = "trigram", tokenizer = "porter", language = "english")]
                #[search_index(s6, search = text, tokenizer = porter)]
                #[search_index(s7, search = text, kind = "hnsw")]
                #[vector_index(v1, field = emb, dims = 2, kind = "ivf")]
                #[vector_index(v2, field = emb, dims = 2, tokenizer = "porter")]
                #[vector_index(v3, field = emb, dims = 2, kind = "hnsw", kind = "exact")]
                #[vector_index(v4, field = emb, dims = 2, m = 16)]
                #[vector_index(v5, field = emb, dims = 2, kind = "exact", ef_search = 10, ef_construction = 100)]
                #[vector_index(v6, field = emb, dims = 2, kind = "hnsw", m = 2, ef_construction = 9000, ef_search = 0)]
                #[vector_index(v7, field = emb, dims = 2, kind = "hnsw", m = 8, m = 9)]
                #[vector_index(v8, field = emb, dims = 2, kind = "hnsw", m = "8")]
                struct T { text: String, emb: Vec<f32> }
            }
        )
    );
}

#[test]
fn table_search_index_errors() {
    insta::assert_snapshot!(
        "table_err_search_indexes",
        table_err(
            quote!(),
            quote! {
                #[index(by_x = [x])]
                #[search_index(by_x, search = text)]
                #[search_index(text, search = text)]
                #[search_index(by_id, search = text)]
                #[search_index(s_missing, search = nope, filter = [x, x, gone, text, _id])]
                #[search_index(s_no_field, filter = [x])]
                #[search_index(s_wrong_type, search = x)]
                #[search_index(s_dup)]
                #[search_index(s_dup, search = text, search = text, filter = [x], filter = [x])]
                #[vector_index(v_wrong_type, field = text, dims = 3)]
                #[vector_index(v_f64, field = wide, dims = 3)]
                #[vector_index(v_no_dims, field = emb)]
                #[vector_index(v_zero, field = emb, dims = 0)]
                #[vector_index(v_huge, field = emb, dims = 100000)]
                #[vector_index(v_ok, field = emb, dims = 2, filter = [emb])]
                struct T { x: u32, text: String, emb: Vec<f32>, wide: Vec<f64> }
            }
        )
    );
    insta::assert_snapshot!(
        "table_err_search_index_syntax",
        table_err(
            quote!(),
            quote! {
                #[search_index(name = s, search = text)]
                struct T { text: String }
            }
        )
    );
    insta::assert_snapshot!(
        "table_err_search_index_unknown_arg",
        table_err(
            quote!(),
            quote! {
                #[search_index(s, search = text, dims = 3)]
                #[vector_index(v, field = emb, dims = 3, search = text)]
                #[search_index]
                struct T { text: String, emb: Vec<f32> }
            }
        )
    );
}

// ----------------------------------------------------------------------------------------------- functions

#[test]
fn query_contract_example() {
    insta::assert_snapshot!(func(
        FnKind::Query,
        false,
        quote! {
            /// Lists todos.
            pub async fn list(ctx: &QueryCtx, done: Option<bool>, limit: u32) -> Result<Vec<Doc<Todo>>> { BODY }
        }
    ));
}

#[test]
fn query_zero_params_rxferrix_result() {
    insta::assert_snapshot!(func(
        FnKind::Query,
        false,
        quote! {
            async fn count(_ctx: &rxferrix::QueryCtx) -> rxferrix::Result<u64> { Ok(0) }
        }
    ));
}

#[test]
fn mutation_one_param_anyhow_result() {
    insta::assert_snapshot!(func(
        FnKind::Mutation,
        false,
        quote! {
            /// Adds a todo.
            #[allow(unused_variables)]
            pub(crate) async fn add(ctx: &MutationCtx, mut text: String) -> anyhow::Result<Id<Todo>> { todo!() }
        }
    ));
}

#[test]
fn action_several_params_param_attrs() {
    insta::assert_snapshot!(func(
        FnKind::Action,
        false,
        quote! {
            pub async fn add_many(
                ctx: &ActionCtx,
                n: u32,
                prefix_text: Option<String>,
                #[serde(default)] dry_run: bool,
                r#type: String,
            ) -> Result<()> { Ok(()) }
        }
    ));
}

#[test]
fn dev_only_action() {
    insta::assert_snapshot!(pretty(
        expand_function(
            FnKind::Action,
            false,
            quote!(dev_only),
            quote! {
                /// The newest code emailed to `email` (dev only).
                pub async fn last_code(ctx: &ActionCtx, email: String) -> Result<Option<String>> { todo!() }
            }
        )
        .expect("expansion succeeds")
    ));
}

#[test]
fn dev_only_errors() {
    insta::assert_snapshot!(
        "fn_err_dev_only",
        [quote!(dev_only, dev_only), quote!(dev_only = true), quote!(org, org), quote!(org = true), quote!(internal)]
            .into_iter()
            .map(|attr| func_err(
                FnKind::Mutation,
                attr,
                quote!(
                    async fn f(ctx: &MutationCtx) -> Result<()> {}
                )
            ))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

fn object(attr: TokenStream, item: TokenStream) -> String {
    pretty(expand_object(attr, item).expect("expansion succeeds"))
}

fn object_err(attr: TokenStream, item: TokenStream) -> String {
    let err = expand_object(attr, item).expect_err("expansion fails");
    err.into_iter().map(|e| e.to_string()).collect::<Vec<_>>().join("\n")
}

#[test]
fn object_plain_struct() {
    insta::assert_snapshot!(pretty(
        expand_object(
            quote!(),
            quote! {
                /// A label.
                pub struct Label {
                    /// Its text.
                    pub display_name: String,
                    pub r#type: Option<Color>,
                }
            }
        )
        .unwrap()
    ));
}

/// No derive of `Serialize`, `Deserialize` or `TS`: large apps compile with far less memory without them.
#[test]
fn object_defaults_and_renames() {
    let out = object(
        quote!(),
        quote! {
            #[serde(rename_all = "snake_case")]
            #[ts(rename_all = "snake_case")]
            pub struct Filter {
                #[serde(default)]
                pub tag_list: Vec<String>,
                #[serde(default, skip_serializing_if = "Option::is_none")]
                pub nick_name: Option<String>,
                #[serde(rename = "TOTAL")]
                #[ts(optional = nullable)]
                pub total: Option<i64>,
            }
        },
    );
    assert!(!out.contains("#[derive(") && !out.contains("#[serde("), "{out}");
    insta::assert_snapshot!(out);
}

/// Another macro, or a derive that may read them, still finds the `#[serde]` attributes.
#[test]
fn object_keeps_serde_attributes_for_other_macros() {
    let field = quote! { #[serde(rename = "n")] pub name: String };
    let out = object(quote!(), quote! { #[serde_as] pub struct Label { #field } });
    assert!(out.contains("serde::Serialize,") && out.contains("serde::Deserialize,"), "{out}");
    let out = object(quote!(), quote! { #[derive(Clone, JsonSchema)] pub struct Label { #field } });
    assert!(out.contains("serde::Serialize") && !out.contains("serde::Deserialize,"), "{out}");
    assert!(out.contains("rename = \"n\""), "{out}");
}

/// The derive reports a setting given twice, instead of the last one winning.
#[test]
fn object_repeated_serde_attributes() {
    for item in [
        quote! { pub struct Label { #[serde(rename = "a")] #[serde(rename = "b")] pub name: String } },
        quote! { #[serde(default, default)] pub struct Label { pub name: String } },
        quote! { pub enum Label { #[serde(rename = "a", rename = "b")] Name } },
    ] {
        let out = object(quote!(), item);
        assert!(out.contains("serde::Serialize,") && out.contains("serde::Deserialize,"), "{out}");
    }
}

#[test]
fn object_unit_enum() {
    let out = object(quote!(), quote! { pub enum Status { Open, InProgress, #[serde(rename = "x")] Other } });
    assert!(!out.contains("#[derive(") && !out.contains("#[serde("), "{out}");
    insta::assert_snapshot!(out);
}

#[test]
fn object_struct_with_flattened_doc() {
    insta::assert_snapshot!(object(
        quote!(),
        quote! {
            /// A message as the app shows it.
            #[derive(Clone, Debug)]
            pub struct MessageView {
                #[serde(flatten)]
                pub message: Doc<Message>,
                /// The author's display name.
                pub author_name: String,
                pub reactions: Vec<ReactionGroup>,
            }
        }
    ));
}

#[test]
fn object_enum_and_own_rename_all() {
    insta::assert_snapshot!(
        "object_enum",
        object(quote!(), quote! { pub enum Status { Open, InProgress, Done { at: f64 } } })
    );
    // The type's own rename_all wins; nothing else is added.
    insta::assert_snapshot!(
        "object_own_rename_all",
        object(
            quote!(),
            quote! {
                #[serde(rename_all = "snake_case", deny_unknown_fields)]
                pub struct Raw<T> { pub some_field: T }
            }
        )
    );
}

#[test]
fn object_errors() {
    insta::assert_snapshot!(
        "object_err",
        [
            object_err(
                quote!(x),
                quote!(
                    pub struct A {}
                )
            ),
            object_err(
                quote!(),
                quote!(
                    pub fn f() {}
                )
            ),
            object_err(
                quote!(),
                quote! {
                    #[derive(Debug, serde::Serialize, TS)]
                    #[serde(crate = "serde")]
                    #[ts(crate = "ts_rs", export)]
                    pub struct A { pub a: u32 }
                }
            ),
        ]
        .join("\n")
    );
}

#[test]
fn internal_variants() {
    insta::assert_snapshot!(
        "internal_query",
        func(FnKind::Query, true, quote! { async fn iq(ctx: &QueryCtx) -> Result<()> { Ok(()) } })
    );
    insta::assert_snapshot!(
        "internal_mutation",
        func(FnKind::Mutation, true, quote! { async fn im(ctx: &MutationCtx, x: i32) -> Result<i32> { Ok(x) } })
    );
    insta::assert_snapshot!(
        "internal_action",
        func(
            FnKind::Action,
            true,
            quote! { #[cfg(feature = "x")] pub async fn ia(ctx: &ActionCtx) -> std::result::Result<String, MyError> { todo!() } }
        )
    );
}

#[test]
fn function_errors() {
    use FnKind::*;
    insta::assert_snapshot!(
        "fn_err_not_async",
        func_err(
            Query,
            quote!(),
            quote!(
                fn f(ctx: &QueryCtx) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_no_ctx",
        func_err(
            Query,
            quote!(),
            quote!(
                async fn f() -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_wrong_ctx",
        func_err(
            Query,
            quote!(),
            quote!(
                async fn f(ctx: &MutationCtx) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_ctx_by_value",
        func_err(
            Mutation,
            quote!(),
            quote!(
                async fn f(ctx: MutationCtx) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_ctx_not_ctx",
        func_err(
            Action,
            quote!(),
            quote!(
                async fn f(n: u32) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_self",
        func_err(
            Query,
            quote!(),
            quote!(
                async fn f(&self, x: u32) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_patterns",
        func_err(
            Query,
            quote!(),
            quote!(
                async fn f(ctx: &QueryCtx, (a, b): (u32, u32), ref c: u32, _: u32) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_generics",
        func_err(
            Query,
            quote!(),
            quote!(
                async fn f<T: Clone>(ctx: &QueryCtx, x: T) -> Result<()>
                where
                    T: Copy,
                {
                }
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_no_return",
        func_err(
            Query,
            quote!(),
            quote!(
                async fn f(ctx: &QueryCtx) {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_bad_return",
        func_err(
            Query,
            quote!(),
            quote!(
                async fn f(ctx: &QueryCtx) -> Option<u32> {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_borrowed",
        func_err(
            Query,
            quote!(),
            quote!(
                async fn f(
                    ctx: &QueryCtx,
                    s: &str,
                    c: Cow<'a, str>,
                    k: Cow<'static, str>,
                    i: impl Into<u32>,
                ) -> Result<&'static str> {
                }
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_args",
        func_err(
            Query,
            quote!(x),
            quote!(
                async fn f(ctx: &QueryCtx) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_dup_json",
        func_err(
            Query,
            quote!(),
            quote!(
                async fn f(ctx: &QueryCtx, foo_bar: u32, fooBar: u32) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "fn_err_not_fn",
        func_err(
            Query,
            quote!(),
            quote!(
                struct S;
            )
        )
    );
}

// ----------------------------------------------------------------------------------------------- #[migration]

fn migration(attr: TokenStream, item: TokenStream) -> String {
    pretty(crate::migration::expand_migration(attr, item).expect("expansion succeeds"))
}

fn migration_err(attr: TokenStream, item: TokenStream) -> String {
    let err = crate::migration::expand_migration(attr, item).expect_err("expansion fails");
    err.into_iter().map(|e| e.to_string()).collect::<Vec<_>>().join("\n")
}

#[test]
fn migration_contract_example() {
    insta::assert_snapshot!(migration(
        quote!(table = Todo, batch = 100),
        quote! {
            /// Adds a default priority.
            pub async fn add_priority(ctx: &MutationCtx, doc: serde_json::Value) -> Result<Option<serde_json::Value>> {
                Ok(doc.get("priority").is_none().then(|| json!({ "priority": 0 })))
            }
        }
    ));
}

#[test]
fn migration_typed_named_table_by_name() {
    insta::assert_snapshot!(migration(
        quote!(table = "todos", name = "0002_split-name", batch = 7, after = ["0001_add_priority", "todos:fix"]),
        quote! {
            #[cfg(feature = "x")]
            async fn split(_ctx: &rxferrix::MutationCtx, doc: Doc<OldTodo>) -> anyhow::Result<DocChange> {
                Ok(DocChange::Keep)
            }
        }
    ));
}

#[test]
fn migration_errors() {
    insta::assert_snapshot!(
        "migration_err_args",
        migration_err(
            quote!(batch = 0, name = "has space", tables = X, name = "x", after = "0001", after = ["a"]),
            quote!(
                async fn m(ctx: &MutationCtx, doc: Value) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "migration_err_after",
        migration_err(
            quote!(table = Todo, name = "0003_x", after = ["0001_ok", "bad name", 3, "0001_ok", "0003_x"]),
            quote!(
                async fn m(ctx: &MutationCtx, doc: Value) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "migration_err_syntax",
        migration_err(
            quote!(table),
            quote!(
                async fn m(ctx: &MutationCtx, doc: Value) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "migration_err_signature",
        migration_err(
            quote!(table = Todo),
            quote!(
                fn m<T>(ctx: &QueryCtx, doc: &Value, extra: u32) {}
            )
        )
    );
    insta::assert_snapshot!(
        "migration_err_params",
        migration_err(
            quote!(table = Todo),
            quote!(
                async fn m(ctx: MutationCtx) -> Result<()> {}
            )
        )
    );
    insta::assert_snapshot!(
        "migration_err_values",
        migration_err(
            quote!(table = 5, batch = "big", name = x),
            quote!(
                async fn m(ctx: &MutationCtx, (a, b): (u32, u32)) -> Option<()> {}
            )
        )
    );
}

// -------------------------------------------------------------------------------------------- #[workflow]

#[test]
fn workflow_expansion() {
    insta::assert_snapshot!(func(
        FnKind::Workflow,
        false,
        quote! {
            /// Onboards a user.
            pub async fn onboard(step: &WorkflowCtx, user: Id<User>, delay_days: Option<u32>) -> Result<String> { BODY }
        }
    ));
}

#[test]
fn workflow_errors() {
    let dev_only = func_err(
        FnKind::Workflow,
        quote!(dev_only),
        quote! {
            pub async fn w(step: &WorkflowCtx) -> Result<()> { BODY }
        },
    );
    assert!(dev_only.contains("#[workflow] takes no arguments"), "{dev_only}");
    let wrong_ctx = func_err(
        FnKind::Workflow,
        TokenStream::new(),
        quote! {
            pub async fn w(ctx: &MutationCtx) -> Result<()> { BODY }
        },
    );
    let expected = "#[workflow] functions take `&WorkflowCtx` as their first parameter, found `&MutationCtx`";
    assert!(wrong_ctx.contains(expected), "{wrong_ctx}");
    let no_ctx = func_err(
        FnKind::Workflow,
        TokenStream::new(),
        quote! {
            pub async fn w(user: String) -> Result<()> { BODY }
        },
    );
    assert!(no_ctx.contains("`ctx: &WorkflowCtx`"), "{no_ctx}");
}

#[test]
fn function_signed_in_parameter() {
    insta::assert_snapshot!(func(
        FnKind::Query,
        false,
        quote! {
            pub async fn mine(ctx: &QueryCtx, SignedIn(user): SignedIn, limit: u32, #[allow(unused)] _again: rxferrix::auth::SignedIn) -> Result<Vec<u32>> { BODY }
        }
    ));
}

/// Whether the macro lets the signed-in users share a query's result, by its parameter and body.
#[test]
fn queries_that_leave_the_signed_in_user_unused() {
    let shared = |kind, param: TokenStream, body: TokenStream| {
        let ctx = syn::Ident::new(&format!("{kind:?}Ctx"), proc_macro2::Span::call_site());
        let out = func(kind, false, quote! { pub async fn f(ctx: &#ctx, #param: SignedIn) -> Result<()> { #body } });
        let (unread, read) = (out.contains("::unread("), out.contains("::from_ctx("));
        assert_ne!(unread, read, "{out}");
        assert!(!unread || out.contains("_: SignedIn"), "an unread parameter binds nothing: {out}");
        unread
    };
    let ok = || quote!(Ok(()));
    for param in [quote!(_), quote!(_user), quote!(SignedIn(_)), quote!(SignedIn(_user)), quote!(SignedIn(..))] {
        assert!(shared(FnKind::Query, param.clone(), ok()), "{param}");
        // Only queries' results are shared.
        assert!(!shared(FnKind::Mutation, param.clone(), ok()), "{param}");
    }
    // Used, or possibly used.
    for body in [
        quote!(g(_user)),
        quote!(b(|| [*_user])),
        quote!(Ok(format!("{_user:?}"))),
        quote!(m! { x => { _user } }),
        quote!(paste! { [<_us er>] }),
        quote!(include!("f.rs")),
    ] {
        assert!(!shared(FnKind::Query, quote!(_user), body.clone()), "{body}");
        assert!(!shared(FnKind::Query, quote!(SignedIn(_user)), body.clone()), "{body}");
        assert!(shared(FnKind::Query, quote!(_), body.clone()), "{body}");
    }
    // Another name isn't it. And a name without the underscore keeps rustc's warning.
    assert!(shared(FnKind::Query, quote!(_user), quote!(g(user))));
    assert!(!shared(FnKind::Query, quote!(user), ok()));
    assert!(!shared(FnKind::Query, quote!(SignedIn(user)), ok()));
    assert!(!shared(FnKind::Query, quote!(_all @ SignedIn(_)), ok()));
    // Attributes can use it too. Docs only write about it.
    let unread = |attr: TokenStream| {
        let f = quote! { #attr pub async fn f(ctx: &QueryCtx, _user: SignedIn) -> Result<()> { Ok(()) } };
        func(FnKind::Query, false, f).contains("::unread(")
    };
    assert!(!unread(quote!(#[instrument(skip(_user))])));
    assert!(unread(quote!(#[instrument(skip(ctx))])));
    assert!(unread(quote!(#[doc = "For every _user."])));
}

/// `ctx.auth.require_user()?;` at the start of a query, whose result is dropped.
#[test]
fn queries_that_only_check_for_a_user() {
    let checks = |kind, body: TokenStream| {
        let ctx = syn::Ident::new(&format!("{kind:?}Ctx"), proc_macro2::Span::call_site());
        let out = func(kind, false, quote! { pub async fn f(ctx: &#ctx) -> Result<()> { #body } });
        let check = "::rxferrix::__private::check_signed_in(&ctx.auth)?;";
        (out.matches(check).count(), out.matches("require_user").count())
    };
    assert_eq!(checks(FnKind::Query, quote!(ctx.auth.require_user()?; Ok(()))), (1, 0));
    assert_eq!(checks(FnKind::Mutation, quote!(ctx.auth.require_user()?; Ok(()))), (0, 1));
    // The one whose result is used stays.
    let both = quote!(ctx.auth.require_user()?; let user = ctx.auth.require_user()?; g(user));
    assert_eq!(checks(FnKind::Query, both), (1, 1));
    for body in [
        quote!(let user = ctx.auth.require_user()?; g(user)),
        quote!(g(ctx.auth.require_user()?)),
        quote!(ctx.auth.require_user()),
        quote!(let ctx = other(); ctx.auth.require_user()?; Ok(())),
        quote!(other.auth.require_user()?; Ok(())),
        quote!(ctx.other.require_user()?; Ok(())),
        quote!(if a { ctx.auth.require_user()?; } Ok(())),
    ] {
        assert_eq!(checks(FnKind::Query, body.clone()), (0, 1), "{body}");
    }
}

#[test]
fn function_validated_arguments() {
    insta::assert_snapshot!(func(
        FnKind::Mutation,
        false,
        quote! {
            pub async fn create(
                ctx: &MutationCtx,
                #[validate(trim, length(1..=32), code = "invalid_name", message = "A name has 1 to 32 characters")]
                #[serde(default)]
                display_name: String,
                #[validate(range(..=100))] limit: u32,
                #[validate(pattern = "(?x) [a-z]+  # lowercase")] #[validate(non_empty)] tag: Option<String>,
                #[validate(non_empty)] #[serde(rename = "kind")] r#type: String,
                #[serde(rename(serialize = "s", deserialize = "d"), default)] #[validate(non_empty)] other: String,
            ) -> Result<()> { BODY }
        }
    ));
}

#[test]
fn function_without_validation_reads_the_args_immutably() {
    let out = func(FnKind::Query, false, quote! { pub async fn f(ctx: &QueryCtx, x: u32) -> Result<u32> { BODY } });
    assert!(out.contains("let __rxferrix_decoded: __rxferrix_args_f"), "{out}");
    assert!(!out.contains("validate"), "{out}");
}

#[test]
fn validate_errors() {
    let err = |param: TokenStream| {
        func_err(FnKind::Mutation, quote!(), quote! { async fn f(ctx: &MutationCtx, #param) -> Result<()> {} })
    };
    insta::assert_snapshot!(
        [
            err(quote!(#[validate] x: String)),
            err(quote!(#[validate()] x: String)),
            err(quote!(#[validate(code = "x")] x: String)),
            err(quote!(#[validate(trimmed)] x: String)),
            err(quote!(#[validate(trim = true)] x: String)),
            err(quote!(#[validate(length(5))] x: String)),
            err(quote!(#[validate(length(..))] x: String)),
            err(quote!(#[validate(length(5..=1))] x: String)),
            err(quote!(#[validate(range(3..3))] x: u32)),
            err(quote!(#[validate(pattern = "[a-z")] x: String)),
            err(quote!(#[validate(pattern = "a)|(b")] x: String)),
            err(quote!(#[validate(pattern = "a{1000}{1000}")] x: String)),
            err(quote!(#[validate(range(-1..=-5))] x: i32)),
            err(quote!(#[validate(range(1.5..1.5))] x: f64)),
            err(quote!(#[validate(length(..0))] x: String)),
            err(quote!(#[validate(length(-1..=3))] x: String)),
            err(quote!(#[validate(length(1..=32, non_empty))] x: String)),
            err(quote!(#[validate(trim, code = "a", code = "b")] x: String)),
            err(quote!(#[validate(trim)] SignedIn(user): SignedIn)),
            expand_function(
                FnKind::Workflow,
                false,
                quote!(),
                quote! { async fn w(ctx: &WorkflowCtx, #[validate(non_empty)] x: String) -> Result<()> {} },
            )
            .expect_err("expansion fails")
            .to_string(),
        ]
        .join("\n")
    );
}

// ----------------------------------------------------------------------------------------- #[app] / #[test]

fn errors(result: syn::Result<TokenStream>) -> String {
    let err = result.expect_err("expansion fails");
    err.into_iter().map(|e| e.to_string()).collect::<Vec<_>>().join("\n")
}

#[test]
fn app_registers_the_configuration_function() {
    insta::assert_snapshot!(pretty(
        expand_app(
            quote!(),
            quote! {
                /// The app.
                #[cfg(not(miri))]
                pub fn configure() -> RxFerrix {
                    RxFerrix::new().auth(AuthConfig::password())
                }
            }
        )
        .expect("expansion succeeds")
    ));
}

#[test]
fn attr_test_runs_the_body_with_a_configured_app() {
    insta::assert_snapshot!(pretty(
        expand_test(
            quote!(),
            quote! {
                /// Adds a task.
                #[ignore]
                async fn adds_a_task(mut t: TestApp) -> Result<()> {
                    t.mutation::<add>("hi".to_string()).await?;
                    Ok(())
                }
            }
        )
        .expect("expansion succeeds")
    ));
}

#[test]
fn app_with_a_raw_name() {
    let out = pretty(
        expand_app(
            quote!(),
            quote!(
                pub fn r#type() -> RxFerrix {
                    RxFerrix::new()
                }
            ),
        )
        .unwrap(),
    );
    assert!(out.contains("static __RXFERRIX_APP_TYPE"), "{out}");
    assert!(out.contains("name: \"type\""), "{out}");
    assert!(out.contains("configure: r#type"), "{out}");
}

#[test]
fn attr_test_with_should_panic_marks_its_setup() {
    let out = pretty(
        expand_test(
            quote!(),
            quote!(
                #[should_panic]
                async fn boom(t: TestApp) {
                    panic!("boom")
                }
            ),
        )
        .unwrap(),
    );
    let flat = |s: &str| s.split_whitespace().collect::<String>();
    assert!(flat(&out).contains(&flat("run_test_should_panic(::core::option::Option::None, __rxferrix_test_body")));
    assert!(!out.contains("#[should_panic]"), "the harness doesn't see it: {out}");
    for attr in [quote!(#[should_panic = "bo"]), quote!(#[should_panic(expected = "bo")])] {
        let out = pretty(expand_test(quote!(), quote!(#attr async fn boom(t: TestApp) { panic!("boom") })).unwrap());
        let call = "run_test_should_panic(::core::option::Option::Some(\"bo\"), __rxferrix_test_body";
        assert!(flat(&out).contains(&flat(call)), "{out}");
    }
}

#[test]
fn attr_test_olap_runs_the_analytics_copy() {
    let flat = |s: &str| s.split_whitespace().collect::<String>();
    let out = pretty(
        expand_test(
            quote!(olap),
            quote!(
                async fn counts(t: TestApp) {}
            ),
        )
        .unwrap(),
    );
    let setup = flat("::rxferrix::__private::TestSetup { olap: true");
    assert!(flat(&out).contains(&format!("run_test_with({setup}")), "{out}");
    let out = pretty(
        expand_test(
            quote!(olap),
            quote!(
                #[should_panic]
                async fn boom(t: TestApp) {
                    panic!("boom")
                }
            ),
        )
        .unwrap(),
    );
    assert!(flat(&out).contains(&format!("run_test_should_panic_with({setup}")), "{out}");
    assert!(flat(&out).contains("::core::option::Option::None,__rxferrix_test_body"), "{out}");
    for bad in [quote!(x), quote!(olap, x), quote!("olap")] {
        let e = expand_test(
            bad,
            quote!(
                async fn t(t: TestApp) {}
            ),
        )
        .unwrap_err();
        assert_eq!(e.to_string(), "#[rxferrix::test] takes no arguments, or `olap`");
    }
}

#[test]
fn app_and_test_errors() {
    let cases = [
        errors(expand_app(
            quote!(x),
            quote!(
                fn configure() -> RxFerrix {
                    RxFerrix::new()
                }
            ),
        )),
        errors(expand_app(
            quote!(),
            quote!(
                async fn configure() -> RxFerrix {
                    RxFerrix::new()
                }
            ),
        )),
        errors(expand_app(
            quote!(),
            quote!(
                fn configure(x: u32) -> RxFerrix {
                    RxFerrix::new()
                }
            ),
        )),
        errors(expand_app(
            quote!(),
            quote!(
                fn configure<T>() -> RxFerrix {
                    RxFerrix::new()
                }
            ),
        )),
        errors(expand_test(
            quote!(),
            quote!(
                fn sync_test(t: TestApp) {}
            ),
        )),
        errors(expand_test(
            quote!(),
            quote!(
                async fn no_app() {}
            ),
        )),
        errors(expand_test(
            quote!(),
            quote!(
                async fn two(t: TestApp, u: TestApp) {}
            ),
        )),
        errors(expand_test(
            quote!(),
            quote!(
                async fn generic<T>(t: TestApp) {}
            ),
        )),
        errors(expand_test(
            quote!(),
            quote!(
                #[cfg_attr(unix, should_panic)]
                async fn c(t: TestApp) {}
            ),
        )),
        errors(expand_test(
            quote!(),
            quote!(
                #[should_panic]
                async fn r(t: TestApp) -> Result<()> {
                    Ok(())
                }
            ),
        )),
        errors(expand_test(
            quote!(),
            quote!(
                #[should_panic(because = "x")]
                async fn b(t: TestApp) {}
            ),
        )),
        errors(expand_test(
            quote!(),
            quote!(
                #[should_panic]
                #[should_panic]
                async fn d(t: TestApp) {}
            ),
        )),
    ];
    insta::assert_snapshot!(cases.join("\n"));
}
