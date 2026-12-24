//! Test helpers for applications: an [`App`] on a temporary directory, with typed calls.
//!
//! ```ignore
//! use rxferrix::testing::*;
//!
//! #[rxferrix::test]   // a TestApp configured by the app's `#[rxferrix::app]` function
//! async fn adds_a_todo(t: TestApp) {
//!     let id = t.mutation::<add>("hi".to_string()).await.unwrap();
//!     let todos = t.query::<list>(None).await.unwrap();
//!     t.mutation::<add>(String::new()).await.assert_user_error("empty_text");
//!     t.advance_time(Duration::from_secs(60)).await.unwrap();   // runs the jobs and crons due within the next minute
//! }
//! ```
//!
//! The app's configuration lives in one function, used by `main` and by the tests:
//!
//! ```ignore
//! // src/app.rs
//! #[rxferrix::app]
//! pub fn configure() -> RxFerrix {
//!     RxFerrix::new().auth(AuthConfig::password()).cron::<todos::purge>("purge", "0 0 * * * *", ())
//! }
//! // src/main.rs
//! fn main() -> rxferrix::Result<()> {
//!     app::configure().run()
//! }
//! ```
//!
//! A test app built from it ([`TestApp::configured`]) takes the builder's auth, crons, intervals, workpools, guard
//! and storage limits; its files stay in the temp directory, and the web files and `on_start` hooks are left out.
//! [`TestApp::new`] is a bare app with none of them.
//!
//! The scheduler does not run in the background in a `TestApp` (unless [`TestApp::start_scheduler`] is called):
//! scheduled jobs run when the test calls [`TestApp::run_due_jobs`] or [`TestApp::advance_time`], so tests are
//! deterministic.

use std::net::SocketAddr;
use std::time::Duration;

use crate::guard::Origin;
use crate::runtime::{App, AppOptions, Identity};
use crate::{ActionFunction, MutationFunction, QueryFunction, RxFerrix, UserError};

/// A fresh app on a temp dir (deleted on drop). Runs in dev mode so errors carry their real messages. Typed calls
/// may target internal functions too.
pub struct TestApp {
    app: App,
    dir: tempfile::TempDir,
    options: AppOptions,
}

/// What every test app runs with: dev mode (real error messages, the determinism check), and no fsync (a temporary
/// directory: waiting for the disk would only slow the tests down).
fn test_options() -> AppOptions {
    AppOptions {
        dev: true,
        determinism_check: Some(crate::runtime::DEV_DETERMINISM_CHECK),
        fsync_commits: false,
        ..Default::default()
    }
}

impl TestApp {
    /// A bare app: no auth configuration, crons or guard (see [`TestApp::configured`] for the app's own).
    pub async fn new() -> crate::Result<TestApp> {
        Self::with_options(test_options()).await
    }

    /// An app configured like `serve` runs it: `TestApp::configured(app::configure()).await`. Takes the builder's
    /// auth, crons, intervals, workpools, guard and storage limits. Nothing leaves the test: emails go to the dev
    /// mailer (`AuthConfig::dev_mailer`, else the log) instead of a configured SMTP server or mailer, files stay in the
    /// temp directory; the web files and `on_start` hooks are left out. `#[rxferrix::test]` builds its app this way from the
    /// `#[rxferrix::app]` function.
    pub async fn configured(app: RxFerrix) -> crate::Result<TestApp> {
        Self::configured_with(app, |_| {}).await
    }

    /// [`TestApp::configured`], with the options changed first: `TestApp::configured_with(app::configure(), |o| {
    /// o.olap.enabled = true; }).await` for an app whose tests use `ctx.olap` (`#[rxferrix::test(olap)]` does that).
    pub async fn configured_with(app: RxFerrix, options: impl FnOnce(&mut AppOptions)) -> crate::Result<TestApp> {
        let mut o = app.into_test_options(test_options());
        options(&mut o);
        Self::with_options(o).await
    }

    pub async fn with_options(options: AppOptions) -> crate::Result<TestApp> {
        let dir = tempfile::tempdir()?;
        let app = App::open(dir.path(), options.clone()).await?;
        // The scheduler's startup work (crons are reconciled into `_crons`), without its background loop.
        app.init_scheduler().await?;
        Ok(TestApp { app, dir, options })
    }

    /// Simulate a restart: close this app and open a new one on the same data directory with the same options (the
    /// test clock keeps its offset). Like a real restart, actions left in progress are marked failed and crons are
    /// reconciled. Anything still holding the old `App` (e.g. a server from [`TestApp::serve`]) keeps it alive.
    pub async fn restart(self) -> crate::Result<TestApp> {
        let options = self.options.clone();
        self.restart_with(options).await
    }

    /// [`TestApp::restart`] with different options, e.g. other crons (as after a redeploy).
    pub async fn restart_with(self, options: AppOptions) -> crate::Result<TestApp> {
        let TestApp { app, dir, .. } = self;
        let offset = app.db().clock().offset();
        drop(app);
        let app = App::open(dir.path(), options.clone()).await?;
        app.db().clock().advance(offset);
        app.init_scheduler().await?;
        Ok(TestApp { app, dir, options })
    }

    /// Bring the analytics copy up to the newest commit (building it first if needed), so `ctx.olap` queries see
    /// everything written so far. Panics unless the app runs with `AppOptions::olap.enabled`.
    pub async fn olap_sync(&self) -> crate::Result<()> {
        let olap = self.app.olap().expect("olap_sync needs AppOptions::olap.enabled");
        olap.sync(&self.app).await
    }

    /// Run the scheduled jobs and crons that are due now, until none are (see [`App::run_due_jobs`]). Returns how
    /// many jobs ran.
    pub async fn run_due_jobs(&self) -> crate::Result<usize> {
        self.app.run_due_jobs().await
    }

    /// Move the app's clock forward by `by` (as seen by `ctx.now()` in mutations, `run_after` and the scheduler),
    /// then run whatever became due. Returns how many jobs ran.
    pub async fn advance_time(&self, by: impl Into<Duration>) -> crate::Result<usize> {
        self.app.db().clock().advance(by.into());
        self.app.scheduler_state().notify();
        self.run_due_jobs().await
    }

    /// Run the scheduler in the background, as `rxferrix serve` does (e.g. for tests over a real socket).
    pub async fn start_scheduler(&self) -> crate::Result<()> {
        self.app.start_scheduler().await
    }

    /// A dev-mode app with this auth configuration.
    pub async fn with_auth(auth: crate::auth::AuthConfig) -> crate::Result<TestApp> {
        Self::with_options(AppOptions { auth, ..test_options() }).await
    }

    /// Run a query as `identity` (e.g. `Identity::user(id, None)`).
    pub async fn query_as<F: QueryFunction>(
        &self,
        identity: &Identity,
        args: impl Into<F::Args>,
    ) -> crate::Result<F::Output> {
        self.app.typed_query_from::<F>(args.into(), identity, Origin::Test).await
    }

    /// Run a mutation as `identity`.
    pub async fn mutation_as<F: MutationFunction>(
        &self,
        identity: &Identity,
        args: impl Into<F::Args>,
    ) -> crate::Result<F::Output> {
        Ok(self.app.typed_mutation_from::<F>(args.into(), identity, Origin::Test).await?.0)
    }

    /// Run an action as `identity`.
    pub async fn action_as<F: ActionFunction>(
        &self,
        identity: &Identity,
        args: impl Into<F::Args>,
    ) -> crate::Result<F::Output> {
        self.app.typed_action_from::<F>(args.into(), identity, Origin::Test).await
    }

    /// Create a user in `_users` (email verified), with a password credential when `password` is given (so the
    /// user can also sign in with it), without going through sign-up: no auth method needs to be configured and no
    /// email is sent. Errors if the email is taken. Call functions as the user with [`TestApp::as_user`].
    pub async fn create_user(
        &self,
        email: &str,
        password: Option<&str>,
    ) -> crate::Result<crate::Id<crate::auth::User>> {
        use crate::auth::store;
        let email = store::normalize_email(email)?;
        let user = match password {
            Some(password) => {
                let hash =
                    self.app.auth().hashing.hash(password.to_string(), crate::auth::hashing::For::Trusted).await?;
                let user = store::create_password_user(&self.app, email, hash, None).await??;
                store::mark_email_verified(&self.app, user).await?;
                user
            }
            None => {
                let lookup = email.clone();
                if store::read(&self.app, |db| async move { store::user_by_email(&db, &lookup).await }).await?.is_some()
                {
                    return Err(
                        crate::UserError::new("email_in_use", "An account with this email already exists").into()
                    );
                }
                store::passwordless_user(&self.app, email, true).await??
            }
        };
        Ok(user)
    }

    /// Typed calls as `user` (`Identity::user(user, None)`): `t.as_user(ann).mutation::<send>((..)).await`.
    pub fn as_user(&self, user: crate::Id<crate::auth::User>) -> TestUser<'_> {
        TestUser { app: self, identity: Identity::user(user, None) }
    }

    pub fn app(&self) -> &App {
        &self.app
    }

    pub fn dir(&self) -> &std::path::Path {
        self.dir.path()
    }

    pub async fn query<F: QueryFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        self.app.query::<F>(args).await
    }

    pub async fn mutation<F: MutationFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        self.app.mutation::<F>(args).await
    }

    /// Run a query (internal ones too) and return the whole run: result, read set, ts and log lines. With
    /// `read_set.overlaps(commit)` a test can check which writes invalidate it. Internal (`QueryRun` is), outside
    /// the semver contract.
    #[doc(hidden)]
    pub async fn query_run<F: QueryFunction>(
        &self,
        args: impl Into<F::Args>,
    ) -> crate::Result<crate::runtime::QueryRun> {
        let args = serde_json::to_value(args.into())?;
        Ok(self.app.call_query(&F::path(), args, &Identity::default(), Origin::Server).await)
    }

    /// Like [`TestApp::mutation`], also returning the commit ts.
    pub async fn mutation_ts<F: MutationFunction>(&self, args: impl Into<F::Args>) -> crate::Result<(F::Output, u64)> {
        self.app.typed_mutation::<F>(args.into(), &Identity::default()).await
    }

    pub async fn action<F: ActionFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        self.app.action::<F>(args).await
    }

    /// File storage as an action sees it, outside any function: `t.storage().store(bytes, Some("image/png"))`
    /// stores a file with no creator, `get_metadata` and `get` read one back. For a file a user uploaded, use
    /// [`TestUser::storage`].
    pub fn storage(&self) -> crate::storage::ActionStorage {
        crate::storage::ActionStorage::new(self.app.clone(), Identity::default())
    }

    /// Serve the app on `127.0.0.1:<random port>` in a background task; returns the address.
    pub async fn serve(&self) -> crate::Result<SocketAddr> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let app = self.app.clone();
        tokio::spawn(async move {
            if let Err(e) = crate::server::serve(listener, app).await {
                tracing::error!("test server failed: {e}");
            }
        });
        Ok(addr)
    }
}

/// Typed calls as one user; see [`TestApp::as_user`].
pub struct TestUser<'a> {
    app: &'a TestApp,
    identity: Identity,
}

impl TestUser<'_> {
    /// The identity the calls run as.
    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    pub async fn query<F: QueryFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        self.app.query_as::<F>(&self.identity, args).await
    }

    pub async fn mutation<F: MutationFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        self.app.mutation_as::<F>(&self.identity, args).await
    }

    pub async fn action<F: ActionFunction>(&self, args: impl Into<F::Args>) -> crate::Result<F::Output> {
        self.app.action_as::<F>(&self.identity, args).await
    }

    /// File storage as this user: `t.as_user(ann).storage().store(bytes, Some("image/png"))` stores a file as if
    /// Ann had uploaded it (`createdBy` is `user:<id>`), for testing a function that checks who uploaded a file.
    pub fn storage(&self) -> crate::storage::ActionStorage {
        crate::storage::ActionStorage::new(self.app.app.clone(), self.identity.clone())
    }
}

/// `result.assert_user_error("code")`: check that a call failed with a [`UserError`] of that code, and get the error.
/// Panics (at the caller's line) on success, on another code, or on an error that isn't a `UserError`.
///
/// ```ignore
/// as_bob.mutation::<channels::join>(secret).await.assert_user_error("private_channel");
/// let err = t.mutation::<add>(String::new()).await.assert_user_error("empty_text");
/// assert_eq!(err.message, "A task needs some text");
/// ```
pub trait AssertUserError {
    /// The [`UserError`] with code `code`, or a panic.
    #[track_caller]
    fn assert_user_error(self, code: &str) -> UserError;
}

impl<T> AssertUserError for crate::Result<T> {
    #[track_caller]
    fn assert_user_error(self, code: &str) -> UserError {
        let err = match self {
            Ok(_) => panic!("expected the user error `{code}`, but the call succeeded"),
            Err(err) => err,
        };
        match UserError::of(&err) {
            Some(user) if user.code == code => user.clone(),
            Some(user) => panic!("expected the user error `{code}`, got `{}`: {}", user.code, user.message),
            None => panic!("expected the user error `{code}`, got an error that isn't a user error: {err:#}"),
        }
    }
}
