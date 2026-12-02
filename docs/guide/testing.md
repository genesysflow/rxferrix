# Test backend behavior

`rxferrix::testing::TestApp` opens a fresh temporary data directory and runs the registered backend functions in-process. Use it to test validation, access checks, transactions, and delayed work without a separate server.

## Configure the app in one place

Put the app's configuration in a function marked `#[rxferrix::app]`. `main` runs it, and every test gets an app built from it, with the same auth methods, crons, guard and storage limits. Nothing leaves a test: emails go to the dev mailer (`AuthConfig::dev_mailer` when set, else the log) instead of a configured SMTP server or mailer, and files stay in the test's temporary directory:

```rust
// src/app.rs
use rxferrix::RxFerrix;
use rxferrix::auth::AuthConfig;

#[rxferrix::app]
pub fn configure() -> RxFerrix {
    RxFerrix::new().auth(AuthConfig::password())
}
```

```rust
// src/main.rs
mod app;
mod tasks;
#[cfg(test)]
mod tests;

fn main() -> rxferrix::Result<()> {
    app::configure().run()
}
```

Apps created with `rxferrix new` start this way. A binary has one `#[rxferrix::app]` function.

## Call typed functions

For the starter app's `tasks` module:

```rust
// src/tests.rs
use rxferrix::testing::*;

use crate::tasks;

#[rxferrix::test]
async fn adding_a_task(t: TestApp) {
    let id = t.mutation::<tasks::add>("Buy milk".to_string()).await.unwrap();
    let all = t.query::<tasks::list>(()).await.unwrap();
    assert_eq!(all[0].id, id);
    assert_eq!(all[0].text, "Buy milk");

    let err = t.mutation::<tasks::add>(String::new()).await.assert_user_error("empty_text");
    assert_eq!(err.message, "A task needs some text");
}
```

`#[rxferrix::test]` makes a test that runs on its own runtime: the app needs no Tokio dependency. A test may return `rxferrix::Result<()>` to use `?`, and `#[ignore]` and `#[should_panic]` work as usual (a panic while setting up the app still fails a `#[should_panic]` test: only the body's panic counts). `.assert_user_error("code")` checks that a call failed with that [user error](/guide/functions) and returns it; it fails the test on success, on another code, or on any other error.

This uses the generated starter's no-argument `list`. If you added the guide's optional filter argument, pass `None::<bool>` instead of `()`.

Arguments follow function parameter order: `()` for none, a value or `(value,)` for one, and a tuple for several. Results have their Rust types; inspect `.id` on a `Doc<T>` rather than the client's `_id`.

Outside `#[rxferrix::test]`, `TestApp::configured(app::configure()).await?` builds the same app, and `TestApp::new()` a bare one, with no auth configuration, crons or guard. Use them in a `#[tokio::test]` (add Tokio as a development dependency with the `macros` and `rt` features).

## Test as an app user

```rust
let ann = t.create_user("ann@example.com", None).await.unwrap();
let result = t.as_user(ann).query::<crate::notes::list>(()).await.unwrap();
```

`create_user` creates a verified user directly; it does not require a configured sign-in method or email delivery. Pass `Some(password)` when a test needs a password account.

Test both allowed and refused calls, including signed-out callers and another user's document IDs. A guard set in `configure` applies to `as_user` calls in a `#[rxferrix::test]`; with `TestApp::with_options`, set `AppOptions::guard`. The [chat example's tests](https://github.com/genesysflow/rxferrix/blob/master/examples/chat-react/server/src/tests.rs) show membership and ownership checks.

## Advance jobs without sleeping

The scheduler does not run automatically in a `TestApp`. Crons from `configure` are registered, and run when they become due. `t.run_due_jobs().await?` runs due work; `t.advance_time(Duration::from_secs(60)).await?` advances the test clock and runs work that becomes due.

Use these helpers for delays, expiry, crons, and retries. For code that truly requires a background scheduler, opt in with `start_scheduler()`.

## Exercise restarts and HTTP

| Helper | Purpose |
| --- | --- |
| `TestApp::configured(builder)` | The app as a `RxFerrix` builder configures it (what `#[rxferrix::test]` uses). |
| `TestApp::with_options(AppOptions { ... })` | Configure runtime options, guards, and services. |
| `TestApp::with_auth(config)` | Configure sign-in behavior for auth tests. |
| `t.restart().await?` | Reopen the same data directory and check persisted state. |
| `t.serve().await?` | Start HTTP and WebSocket handling on an available local port. |
| `t.query_run::<f>(args)` | Inspect a query run and its tracked reads. |
| `t.mutation_ts::<f>(args)` | Get a mutation result and commit timestamp. |
| `t.app()` | Access the lower-level runtime. |

`#[rxferrix::test]`, `TestApp::new()`, `configured()` and `with_auth()` enable development mode, including detailed errors and dev-only functions. `with_options()` uses the options you supply, so set `dev: true` when that is what the test needs. For JavaScript binding tests, `@rxferrix/client/testing` provides a fake sync server; the client packages use it in their test suites.
