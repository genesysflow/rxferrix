//! Items used only by the code that `rxferrix-macros` generates. Mounted as `rxferrix::__private`; see
//! docs/CONTRACT.md §2. Not a stable API for application code.

pub use ::futures::future::BoxFuture;
pub use ::linkme;
pub use ::serde;
pub use ::serde_json;
pub use ::ts_rs;

mod args;
#[macro_use]
mod fields;
mod ser;
mod ts;
pub mod validate;

pub use fields::{Fields, Named, OrDefault, OrElse, deserialize_fields, deserialize_unit_enum};
pub use ser::{Unless, WriteField, WriteFields, serialize_fields, serialize_unit_enum};
pub use ts::{TsStructField, TsTypes, ts_decl, ts_docs, ts_literals, ts_path, ts_struct};

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::runtime::{ActionCtx, MutationCtx, QueryCtx};
use crate::schema::TableDef;

/// A function parameter filled from the context instead of the client's arguments ([`crate::auth::SignedIn`]).
/// The function macros recognize these parameters by their type's name and call `from_ctx` before decoding the
/// arguments.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be a parameter of a function with a `&{C}`",
    label = "not available in this context",
    note = "a parameter whose type is written `SignedIn` is the signed-in user (`rxferrix::auth::SignedIn`), not a client argument; for an argument of your own type of that name, write its path (`models::SignedIn`) or rename it"
)]
pub trait FromCtx<C>: Sized {
    fn from_ctx(ctx: &C) -> crate::Result<Self>;

    /// [`FromCtx::from_ctx`] for a parameter whose pattern the macro has made sure binds nothing: the function can't
    /// see the value, so a query doesn't depend on it, only on there being one. What is returned stands in for it.
    fn unread(ctx: &C) -> crate::Result<Self> {
        Self::from_ctx(ctx)
    }
}

impl FromCtx<QueryCtx> for crate::auth::SignedIn {
    fn from_ctx(ctx: &QueryCtx) -> crate::Result<Self> {
        ctx.auth.require_user().map(crate::auth::SignedIn)
    }

    fn unread(ctx: &QueryCtx) -> crate::Result<Self> {
        // Not the user's id: the query's result is shared with other users, whoever may have called this.
        ctx.auth.check_user().map(|()| crate::auth::SignedIn(crate::Id::from_doc_id(crate::id::DocId([0; 16]))))
    }
}

/// What `#[query]` makes of a `ctx.auth.require_user()?;` at the start of the function, whose result is dropped: the
/// same check, without the query depending on who the user is.
pub fn check_signed_in(auth: &crate::auth::Auth) -> crate::Result<()> {
    auth.check_user()
}

impl FromCtx<MutationCtx> for crate::auth::SignedIn {
    fn from_ctx(ctx: &MutationCtx) -> crate::Result<Self> {
        ctx.auth.require_user().map(crate::auth::SignedIn)
    }
}

impl FromCtx<ActionCtx> for crate::auth::SignedIn {
    fn from_ctx(ctx: &ActionCtx) -> crate::Result<Self> {
        ctx.auth.require_user().map(crate::auth::SignedIn)
    }
}

/// Field types `#[search_index(search = f)]` accepts. `#[table]` emits `const _: () = assert_search_field::<Ty>();`.
#[diagnostic::on_unimplemented(
    message = "the search field of a #[search_index] must be a `String` or `Option<String>`, not `{Self}`",
    label = "not a string field"
)]
pub trait SearchFieldType {}
impl SearchFieldType for String {}
impl SearchFieldType for Option<String> {}
pub const fn assert_search_field<T: SearchFieldType + ?Sized>() {}

/// Field types `#[vector_index(field = f)]` accepts. `#[table]` emits `const _: () = assert_vector_field::<Ty>();`.
#[diagnostic::on_unimplemented(
    message = "the field of a #[vector_index] must be a `Vec<f32>` or `Option<Vec<f32>>`, not `{Self}`",
    label = "not a `Vec<f32>` field"
)]
pub trait VectorFieldType {}
impl VectorFieldType for Vec<f32> {}
impl VectorFieldType for Option<Vec<f32>> {}
pub const fn assert_vector_field<T: VectorFieldType + ?Sized>() {}

/// Field types `#[aggregate(sum = [f])]` accepts. `#[table]` emits `const _: () = assert_sum_field::<Ty>();`.
#[diagnostic::on_unimplemented(
    message = "a sum field of #[aggregate] must be a number or an `Option` of one, not `{Self}`",
    label = "not a numeric field"
)]
pub trait SumFieldType {}
macro_rules! sum_fields {
    ($($t:ty),*) => {
        $(impl SumFieldType for $t {}
          impl SumFieldType for Option<$t> {})*
    };
}
sum_fields!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize, f32, f64);
pub const fn assert_sum_field<T: SumFieldType + ?Sized>() {}

/// Types a function's arguments may have: they are decoded from JSON and declared in TypeScript. The function macros
/// emit `assert_wire_arg::<Ty>()` per argument, so a type of the app's own that lacks the derives gets this hint on
/// top of the serde and ts-rs errors.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be an argument of a rxferrix function: it must deserialize from JSON and have a TS type",
    label = "missing `#[rxferrix::object]`?",
    note = "for a struct or enum of your own, add `#[rxferrix::object]` to it (it derives `Serialize`, `Deserialize` and `TS`)"
)]
pub trait WireArg {}
impl<T: DeserializeOwned + ts_rs::TS> WireArg for T {}
pub const fn assert_wire_arg<T: WireArg>() {}

/// [`WireArg`] for an argument whose type is called `SignedIn` but isn't written in a way the macros read as the
/// signed-in user (`auth::SignedIn`): when it is rxferrix's own, this says how to write it.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is taken as a client argument here, and it can't be one",
    label = "write `SignedIn` or `rxferrix::auth::SignedIn`",
    note = "the macros read a parameter as the signed-in user only when its type is written `SignedIn` or `rxferrix::auth::SignedIn`"
)]
pub trait WireArgNamedSignedIn {}
impl<T: DeserializeOwned + ts_rs::TS> WireArgNamedSignedIn for T {}
pub const fn assert_wire_arg_named_signed_in<T: WireArgNamedSignedIn>() {}

/// Types a function may return: serialized to JSON and declared in TypeScript (see [`WireArg`]).
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be returned by a rxferrix function: it must serialize to JSON and have a TS type",
    label = "missing `#[rxferrix::object]`?",
    note = "for a struct or enum of your own, add `#[rxferrix::object]` to it (it derives `Serialize`, `Deserialize` and `TS`)"
)]
pub trait WireOutput {}
impl<T: Serialize + ts_rs::TS> WireOutput for T {}
pub const fn assert_wire_output<T: WireOutput>() {}

/// Every `#[table]` registers its `table_def` here.
#[linkme::distributed_slice]
pub static TABLES: [fn() -> TableDef];

/// Every `#[query]` / `#[mutation]` / `#[action]` (and `internal_*`) registers a definition here.
#[linkme::distributed_slice]
pub static FUNCTIONS: [FunctionDef];

/// Every `#[workflow]` registers a definition here (`crate::workflow`).
#[linkme::distributed_slice]
pub static WORKFLOWS: [WorkflowDef];

/// Runs a workflow's body (replaying its journal) up to the first step that hasn't finished.
pub type WorkflowHandler =
    fn(crate::workflow::WorkflowCtx, serde_json::Value) -> BoxFuture<'static, crate::Result<serde_json::Value>>;

/// A `#[workflow]`.
pub struct WorkflowDef {
    /// `module_path!()` at the definition site.
    pub module_path: &'static str,
    /// The Rust fn name.
    pub name: &'static str,
    pub handler: WorkflowHandler,
}

impl WorkflowDef {
    /// The workflow's path, named like a function's (`"onboarding:onboard"`).
    pub fn path(&self) -> String {
        function_path(self.module_path, self.name)
    }
}

/// `#[rxferrix::app]` registers the app's configuration function here: what `#[rxferrix::test]` builds its test app
/// from.
#[linkme::distributed_slice]
pub static APPS: [AppDef];

/// An `#[rxferrix::app]` function.
pub struct AppDef {
    /// `module_path!()` at the definition site.
    pub module_path: &'static str,
    /// The Rust fn name.
    pub name: &'static str,
    pub configure: fn() -> crate::RxFerrix,
}

/// The body of an `#[rxferrix::test]`: runs `body` on a current-thread runtime with a test app built from the
/// `#[rxferrix::app]` function. Panics when there is none, or more than one, or the app doesn't open.
pub fn run_test<F, Fut, R>(body: F) -> R
where
    F: FnOnce(crate::testing::TestApp) -> Fut,
    Fut: std::future::Future<Output = R>,
{
    run_test_with(TestSetup::default(), body)
}

/// How `#[rxferrix::test(..)]` sets up its app beyond the `#[rxferrix::app]` configuration.
#[derive(Debug, Clone, Copy, Default)]
pub struct TestSetup {
    /// `#[rxferrix::test(olap)]`: the analytics copy runs (following the data in the background).
    pub olap: bool,
}

/// [`run_test`] with a [`TestSetup`].
pub fn run_test_with<F, Fut, R>(setup: TestSetup, body: F) -> R
where
    F: FnOnce(crate::testing::TestApp) -> Fut,
    Fut: std::future::Future<Output = R>,
{
    let (runtime, app) = test_setup(setup);
    runtime.block_on(body(app))
}

/// [`run_test`] for a `#[should_panic]` test: only a panic of the body counts (with `expected` in its message, when
/// given); one while setting up the app fails the test, as the body never ran.
pub fn run_test_should_panic<F, Fut>(expected: Option<&str>, body: F)
where
    F: FnOnce(crate::testing::TestApp) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    run_test_should_panic_with(TestSetup::default(), expected, body)
}

/// [`run_test_should_panic`] with a [`TestSetup`].
pub fn run_test_should_panic_with<F, Fut>(setup: TestSetup, expected: Option<&str>, body: F)
where
    F: FnOnce(crate::testing::TestApp) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let (runtime, app) = test_setup(setup);
    let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.block_on(body(app))));
    let payload = match run {
        Ok(()) => panic!("test did not panic as expected"),
        Err(payload) => payload,
    };
    let message =
        payload.downcast_ref::<String>().map(String::as_str).or_else(|| payload.downcast_ref::<&str>().copied());
    if let Some(expected) = expected {
        match message {
            Some(message) if message.contains(expected) => {}
            Some(message) => panic!(
                "panic did not contain expected string\n      panic message: {message:?}\n expected substring: {expected:?}"
            ),
            None => panic!(
                "expected panic with string value,\n found non-string value\n     expected substring: {expected:?}"
            ),
        }
    }
}

/// The runtime and app of an `#[rxferrix::test]`. `configure()` runs outside the runtime, as `main` runs it before
/// `RxFerrix::run` starts one.
fn test_setup(setup: TestSetup) -> (tokio::runtime::Runtime, crate::testing::TestApp) {
    let builder = configured_app();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("#[rxferrix::test]: building the tokio runtime");
    let app = runtime.block_on(open_test_app(builder, setup));
    (runtime, app)
}

/// The `#[rxferrix::app]` function's builder, or a panic.
fn configured_app() -> crate::RxFerrix {
    let configure = match &APPS[..] {
        [app] => app.configure,
        [] => panic!(
            "#[rxferrix::test] builds its app from the `#[rxferrix::app]` function, and this binary has none: add \
             `#[rxferrix::app] pub fn configure() -> RxFerrix {{ .. }}` (and call it from `main`), or write a \
             `#[tokio::test]` with `TestApp::new()`"
        ),
        apps => {
            let names: Vec<String> = apps.iter().map(|a| format!("{}::{}", a.module_path, a.name)).collect();
            panic!("more than one `#[rxferrix::app]` function: {}", names.join(", "))
        }
    };
    configure()
}

/// The test app of an `#[rxferrix::test]`, or a panic.
async fn open_test_app(builder: crate::RxFerrix, setup: TestSetup) -> crate::testing::TestApp {
    let opened = crate::testing::TestApp::configured_with(builder, |options| {
        if setup.olap {
            options.olap.enabled = true;
        }
    });
    match opened.await {
        Ok(app) => app,
        Err(e) => panic!("#[rxferrix::test]: opening the test app: {e:#}"),
    }
}

/// Every `#[migration]` registers a definition here (`crate::migrations`).
#[linkme::distributed_slice]
pub static MIGRATIONS: [MigrationDef];

/// Runs a migration on one document (the stored JSON, system fields included), inside a batch's transaction.
pub type MigrationHandler =
    for<'a> fn(&'a MutationCtx, serde_json::Value) -> BoxFuture<'a, crate::Result<crate::migrations::DocChange>>;

/// An `#[migration(on_read)]`'s function: the change for one stored document, computed without the database, so it
/// can also be applied in memory when a not-yet-migrated document is read.
pub type OnReadFn = fn(&serde_json::Value) -> crate::Result<crate::migrations::DocChange>;

/// A `#[migration]` (docs/CONTRACT.md §3.3).
pub struct MigrationDef {
    /// `module_path!()` at the definition site.
    pub module_path: &'static str,
    /// The Rust fn name.
    pub fn_name: &'static str,
    /// `#[migration(name = "...")]`; without it the name is the function path (`function_path`).
    pub name: Option<&'static str>,
    /// The migrated table's name (`<T as Table>::NAME` or the string given).
    pub table: &'static str,
    /// Documents per batch (one transaction each).
    pub batch_size: usize,
    /// `#[migration(after = ["0001_x", ...])]`: the names of the migrations that must be done before this one runs.
    pub after: &'static [&'static str],
    pub handler: MigrationHandler,
    /// `#[migration(on_read)]`: the same change as `handler`, applied to documents read before the migration has
    /// rewritten them (`crate::migrations::transform_on_read`).
    pub on_read: Option<OnReadFn>,
}

impl MigrationDef {
    /// The migration's stable id.
    pub fn name(&self) -> String {
        match self.name {
            Some(n) => n.to_string(),
            None => function_path(self.module_path, self.fn_name),
        }
    }
}

impl std::fmt::Debug for MigrationDef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MigrationDef")
            .field("name", &self.name())
            .field("table", &self.table)
            .field("batch_size", &self.batch_size)
            .field("after", &self.after)
            .finish()
    }
}

/// Deserialize a document for a `#[migration]` whose parameter is not `serde_json::Value` (e.g. `Doc<OldTodo>`).
pub fn decode_migration_doc<T: DeserializeOwned>(doc: serde_json::Value) -> crate::Result<T> {
    serde_json::from_value(doc)
        .map_err(|e| anyhow::anyhow!("the document does not deserialize as `{}`: {e}", std::any::type_name::<T>()))
}

/// Turn a `#[migration]`'s return value into the change to apply.
pub fn migration_output<O: crate::migrations::MigrationOutput>(out: O) -> crate::Result<crate::migrations::DocChange> {
    Ok(out.into_change())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FunctionKind {
    Query,
    Mutation,
    Action,
}

impl FunctionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            FunctionKind::Query => "query",
            FunctionKind::Mutation => "mutation",
            FunctionKind::Action => "action",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Visibility {
    Public,
    Internal,
}

impl Visibility {
    pub fn as_str(self) -> &'static str {
        match self {
            Visibility::Public => "public",
            Visibility::Internal => "internal",
        }
    }
}

pub type QueryHandler = fn(QueryCtx, serde_json::Value) -> BoxFuture<'static, crate::Result<serde_json::Value>>;
pub type MutationHandler = fn(MutationCtx, serde_json::Value) -> BoxFuture<'static, crate::Result<serde_json::Value>>;
pub type ActionHandler = fn(ActionCtx, serde_json::Value) -> BoxFuture<'static, crate::Result<serde_json::Value>>;

#[derive(Clone, Copy)]
pub enum Handler {
    Query(QueryHandler),
    Mutation(MutationHandler),
    Action(ActionHandler),
}

impl Handler {
    pub fn kind(&self) -> FunctionKind {
        match self {
            Handler::Query(_) => FunctionKind::Query,
            Handler::Mutation(_) => FunctionKind::Mutation,
            Handler::Action(_) => FunctionKind::Action,
        }
    }
}

pub struct FunctionDef {
    /// `module_path!()` at the definition site.
    pub module_path: &'static str,
    /// The Rust fn name.
    pub name: &'static str,
    pub visibility: Visibility,
    /// `#[query(dev_only)]` (etc.): refused unless the app runs in dev mode (`--dev`), and generated into `devApi`
    /// instead of `api`.
    pub dev_only: bool,
    /// `#[query(org)]` (etc.): runs in an org's database, not the main one (`crate::orgs`).
    pub org: bool,
    /// The fn's doc comment (lines joined by `\n`; empty without one): the JSDoc of its entry in the generated `api`.
    pub docs: &'static str,
    pub handler: Handler,
    /// TS signature for codegen: (args TS type, output TS type).
    pub ts: fn() -> (String, String),
}

impl FunctionDef {
    pub fn path(&self) -> String {
        function_path(self.module_path, self.name)
    }
}

impl std::fmt::Debug for FunctionDef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FunctionDef")
            .field("path", &self.path())
            .field("kind", &self.handler.kind())
            .field("visibility", &self.visibility)
            .field("dev_only", &self.dev_only)
            .finish()
    }
}

/// `"todo_server::todos"` + `"list"` → `"todos:list"`; `"todo_server"` + `"list"` → `"list"`;
/// `"a::b::c"` + `"f"` → `"b/c:f"`. The first segment (the crate name) is dropped.
///
/// Functions defined inside the `rxferrix` crate itself (auth, dashboard, ...) are namespaced under `_system`:
/// `"rxferrix::auth::api"` + `"sign_in"` → `"_system/auth/api:sign_in"`. User crates can't produce `_`-prefixed module
/// names, so these never collide with app functions.
pub fn function_path(module_path: &str, name: &str) -> String {
    let mut segments = module_path.split("::");
    let krate = segments.next().unwrap_or_default();
    let mut modules: Vec<&str> = segments.collect();
    if krate == "rxferrix" {
        modules.insert(0, SYSTEM_PREFIX);
    }
    if modules.is_empty() { name.to_string() } else { format!("{}:{name}", modules.join("/")) }
}

/// Path prefix (first module segment) of rxferrix's built-in functions.
pub const SYSTEM_PREFIX: &str = "_system";

/// True for paths of rxferrix's built-in functions (see [`function_path`]).
pub fn is_system_path(path: &str) -> bool {
    path.split(['/', ':']).next() == Some(SYSTEM_PREFIX)
}

/// Whether the system function at `path` is about what only the main database of an app with orgs has: accounts,
/// sessions, settings, environment variables and the list of orgs. The others (documents, jobs, files, migrations, the
/// audit log, and users, whose documents are copied) work in an org's too.
pub(crate) fn main_only(path: &str) -> bool {
    match path.strip_prefix(SYSTEM_PREFIX).and_then(|p| p.strip_prefix('/')).and_then(|p| p.split_once(':')) {
        Some(("auth", function)) => function != "me",
        Some(("settings" | "env" | "orgs" | "orgs/servers", _)) => true,
        Some(("dashboard", function)) => {
            matches!(function, "user_sessions" | "revoke_session" | "delete_user" | "reset_mfa" | "me" | "my_sessions")
        }
        _ => false,
    }
}

/// Deserialize args; on failure the error message starts with `"Invalid args for <name>: "`.
pub fn decode_args<A: DeserializeOwned>(name: &str, args: serde_json::Value) -> crate::Result<A> {
    let mut args = args::Args::new(args);
    A::deserialize(&mut args).map_err(|e| args.error(name, e))
}

/// A function's result, for a caller in the app (`ctx.run_query`, ...). By reference: documents in it are decoded with
/// the code that checks them when they are written ([`doc_from_value`]).
pub(crate) fn decode_output<O: DeserializeOwned>(out: &serde_json::Value) -> serde_json::Result<O> {
    O::deserialize(out)
}

pub fn encode_output<O: Serialize>(out: O) -> crate::Result<serde_json::Value> {
    Ok(serde_json::to_value(out)?)
}

/// `TableDef::validate` for table `T`: the document must deserialize as `Doc<T>`.
pub fn validate_doc<T: crate::Table>(doc: &serde_json::Value) -> Result<(), String> {
    doc_from_value::<T>(doc).map(drop).map_err(|e| e.to_string())
}

/// [`validate_doc`] for a document's fields (the system fields included).
pub(crate) fn check_fields<T: crate::Table>(
    doc: &serde_json::Map<String, serde_json::Value>,
) -> serde_json::Result<()> {
    <crate::Doc<T> as serde::Deserialize>::deserialize(doc).map(drop)
}

/// A `Doc<T>` from its JSON. Always through the map: every other `Deserializer` a table's documents are read from is
/// another copy of the table's decoder in the app.
pub(crate) fn doc_from_value<T: crate::Table>(doc: &serde_json::Value) -> serde_json::Result<crate::Doc<T>> {
    match doc {
        serde_json::Value::Object(fields) => serde::Deserialize::deserialize(fields),
        other => Err(serde::de::Error::invalid_type(args::unexpected(other), &"struct Doc")),
    }
}

/// The inline TS type of `T`, rendered with [`ts_config`]: the body of a table struct (`DataModel`) or of a
/// function's generated args struct.
///
/// While a codegen session is active on this thread (see [`crate::codegen`]), the named types `T` refers to are
/// also recorded, recursively, so that codegen can declare them.
///
/// A *generic* named type (a `#[derive(TS)] struct Page<T>`, e.g. [`crate::PaginationResult`]) is the exception: it
/// is referred to by name (`PaginationResult<Doc<"todos">>`) and declared, which reads better than its inlined body
/// and lets client-side types match on it.
pub fn ts_inline<T: ts_rs::TS + ?Sized + 'static>() -> String {
    let cfg = ts_config();
    if T::output_path().is_some() && T::name(cfg) != T::ident(cfg) {
        crate::codegen::collect_type::<T>();
        return T::name(cfg);
    }
    crate::codegen::collect_dependencies::<T>();
    T::inline(cfg)
}

/// A struct's fields as [`ts_fields`] writes them out: a tuple of their types.
pub trait TsFields {
    #[doc(hidden)]
    const FIELDS: &'static [TsField];
}

/// One field's type: the parts of its `TS` impl that are needed, as values.
#[doc(hidden)]
pub struct TsField {
    optional: bool,
    name: fn(&ts_rs::Config) -> String,
    collect: [fn(&mut crate::codegen::Collector); 2],
}

impl TsField {
    const fn of<T: ts_rs::TS + 'static>() -> TsField {
        TsField { optional: T::IS_OPTION, name: T::name, collect: crate::codegen::collectors::<T>() }
    }
}

macro_rules! ts_field_types {
    ($($t:ident $value:ident $index:tt),*) => {
        impl<$($t: ts_rs::TS + 'static),*> TsFields for ($($t,)*) {
            const FIELDS: &'static [TsField] = &[$(TsField::of::<$t>()),*];
        }
    };
}
each_arity!(ts_field_types);

/// The TS object type of a struct whose fields are called `names` and have the types `F`: what [`ts_inline`] returns
/// for one that derives `TS` with `#[ts(optional_fields = nullable)]`, like a function's args struct, without the code
/// of the derive in the app (see [`fields`]).
pub fn ts_fields<F: TsFields>(names: &[&str]) -> String {
    ts_object(names, F::FIELDS)
}

fn ts_object(names: &[&str], fields: &[TsField]) -> String {
    crate::codegen::collect(fields.iter().flat_map(|field| field.collect));
    if names.is_empty() {
        return "Record<symbol, never>".to_string();
    }
    let mut out = String::from("{ ");
    for (name, field) in names.iter().zip(fields) {
        let optional = if field.optional { "?" } else { "" };
        out += &format!("{}{optional}: {}, ", ts::field_name(name), (field.name)(ts_config()));
    }
    out.push('}');
    out.replace(" } & { ", " ")
}

/// The TS type of a function's output, rendered with [`ts_config`]: named types by name, also inside wrappers
/// (`Array<MessageView>`, `ChannelSummary | null`, `PaginationResult<MessageView>`), and declared in `dataModel.ts`
/// while a codegen session is active. Types without a name (`string`, tuples, maps) are written out.
pub fn ts_output<T: ts_rs::TS + ?Sized + 'static>() -> String {
    crate::codegen::collect_named::<T>();
    T::name(ts_config())
}

/// The one ts-rs configuration used for every generated TS type. Large integers (`u64`, `i64`, ...) are `number`,
/// because the wire format is JSON numbers, not bigints.
pub fn ts_config() -> &'static ts_rs::Config {
    static CONFIG: std::sync::LazyLock<ts_rs::Config> =
        std::sync::LazyLock::new(|| ts_rs::Config::default().with_large_int("number"));
    &CONFIG
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::InvalidArgs;

    #[test]
    fn paths() {
        assert_eq!(function_path("todo_server::todos", "list"), "todos:list");
        assert_eq!(function_path("todo_server", "list"), "list");
        assert_eq!(function_path("a::b::c", "f"), "b/c:f");
    }

    #[test]
    fn decode_args_message() {
        #[derive(serde::Deserialize, Debug)]
        #[allow(dead_code)]
        struct A {
            x: u32,
        }
        let err = decode_args::<A>("list", serde_json::json!({"x": "no"})).unwrap_err();
        assert!(err.to_string().starts_with("Invalid args for list: "), "{err}");
        let argument = |err: crate::Error| err.downcast_ref::<InvalidArgs>().unwrap().argument.clone();
        assert_eq!(argument(err), Some("x".into()));
        assert_eq!(argument(decode_args::<A>("list", serde_json::json!({})).unwrap_err()), Some("x".into()));
        assert_eq!(argument(decode_args::<A>("list", serde_json::json!(5)).unwrap_err()), None);
        #[derive(serde::Deserialize, Debug)]
        struct Empty {}
        decode_args::<Empty>("f", serde_json::Value::Null).unwrap();
    }
}

#[cfg(test)]
mod system_path_tests {
    use super::*;

    #[test]
    fn paths_of_app_and_system_functions() {
        assert_eq!(function_path("app::todos", "list"), "todos:list");
        assert_eq!(function_path("app", "list"), "list");
        assert_eq!(function_path("app::a::b", "f"), "a/b:f");
        assert_eq!(function_path("rxferrix::auth::api", "sign_in"), "_system/auth/api:sign_in");
        assert_eq!(function_path("rxferrix", "ping"), "_system:ping");
        assert!(is_system_path("_system/auth/api:sign_in"));
        assert!(is_system_path("_system:ping"));
        assert!(!is_system_path("todos:list"));
        assert!(!is_system_path("_systemx:list"));
    }

    /// The macros work inside the rxferrix crate (via `extern crate self as rxferrix`), may use `_` table names here,
    /// and produce `_system` paths.
    mod system_smoke {
        use crate::prelude::*;

        #[table(name = "_smoke")]
        pub struct Smoke {
            pub n: i64,
        }

        #[internal_query]
        pub async fn ping(_ctx: &QueryCtx) -> Result<String> {
            Ok("pong".into())
        }

        #[test]
        fn system_items_register() {
            use crate::{FunctionRef, Table};
            assert_eq!(Smoke::NAME, "_smoke");
            assert_eq!(ping::path(), "_system/private/system_path_tests/system_smoke:ping");
        }
    }
}
