//! `#[rxferrix::app]` and `#[rxferrix::test]`: tests get a `TestApp` configured by the app's own function. This is
//! the one `#[rxferrix::app]` of the test binary.

use std::time::Duration;

use rxferrix::auth::{AuthConfig, Mailer, MemoryMailer, SmtpConfig};
use rxferrix::testing::*;
use rxferrix::{Identity, RxFerrix, UserError};

pub mod counter {
    use rxferrix::prelude::*;

    #[table(name = "test_attr_ticks")]
    pub struct Tick {
        pub n: u32,
    }

    /// Run by the configured cron.
    #[internal_mutation]
    pub async fn tick(ctx: &MutationCtx) -> Result<()> {
        ctx.db.insert(Tick { n: 1 }).await?;
        Ok(())
    }

    #[query]
    pub async fn ticks(ctx: &QueryCtx) -> Result<usize> {
        Ok(ctx.db.query::<Tick>().collect().await?.len())
    }

    /// Refused by the configured guard.
    #[query]
    pub async fn closed(_ctx: &QueryCtx) -> Result<()> {
        Ok(())
    }

    #[mutation]
    pub async fn add(_ctx: &MutationCtx, text: String) -> Result<String> {
        ensure_user!(!text.is_empty(), "empty_text", "A task needs some text");
        Ok(text)
    }
}

/// The test app's dev mailer.
static INBOX: std::sync::LazyLock<std::sync::Arc<MemoryMailer>> = std::sync::LazyLock::new(MemoryMailer::new);

#[rxferrix::app]
pub fn configure() -> RxFerrix {
    // Runs outside the test's runtime, as in `main`: it may start one of its own (e.g. to load settings).
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    assert_eq!(rt.block_on(async { 1 }), 1);
    // A real mail server (unreachable here): a test app must not use it.
    let auth = AuthConfig::password()
        .signups(false)
        .smtp(SmtpConfig::new("smtp://mail.invalid:25", "app <app@example.com>"))
        .dev_mailer(INBOX.clone());
    RxFerrix::new().auth(auth).cron::<counter::tick>("tick", "0 * * * * *", ()).guard(|_ctx, function| async move {
        if function.is::<counter::closed>() {
            return Err(UserError::new("closed", "Closed for the test").into());
        }
        Ok(())
    })
}

#[rxferrix::test]
async fn the_test_app_is_configured_by_the_app_function(t: TestApp) {
    // The cron: due every minute.
    assert_eq!(t.query::<counter::ticks>(()).await.unwrap(), 0);
    t.advance_time(Duration::from_secs(61)).await.unwrap();
    assert!(t.query::<counter::ticks>(()).await.unwrap() >= 1);
    // The guard, for calls made as a caller.
    t.query_as::<counter::closed>(&Identity::anonymous(), ()).await.assert_user_error("closed");
    // The auth configuration, minus its way out: the dev mailer replaces the configured SMTP server.
    assert!(!t.app().auth().signups_allowed());
    let mailer = t.app().auth().mailer().expect("a test app has a mailer");
    let inbox: std::sync::Arc<dyn Mailer> = INBOX.clone();
    assert!(std::ptr::addr_eq(std::sync::Arc::as_ptr(&mailer), std::sync::Arc::as_ptr(&inbox)));
}

#[rxferrix::test]
async fn a_test_may_return_a_result(mut t: TestApp) -> rxferrix::Result<()> {
    let text = t.mutation::<counter::add>("hi".to_string()).await?;
    assert_eq!(text, "hi");
    t = t.restart().await?;
    assert_eq!(t.query::<counter::ticks>(()).await?, 0);
    Ok(())
}

#[rxferrix::test]
async fn assert_user_error_returns_the_error(t: TestApp) {
    let err = t.mutation::<counter::add>(String::new()).await.assert_user_error("empty_text");
    assert_eq!(err.message, "A task needs some text");
}

#[rxferrix::test]
#[should_panic(expected = "expected the user error `empty_text`, but the call succeeded")]
async fn assert_user_error_panics_on_success(t: TestApp) {
    t.mutation::<counter::add>("hi".to_string()).await.assert_user_error("empty_text");
}

#[rxferrix::test]
#[should_panic(expected = "expected the user error `other`, got `empty_text`: A task needs some text")]
async fn assert_user_error_panics_on_another_code(t: TestApp) {
    t.mutation::<counter::add>(String::new()).await.assert_user_error("other");
}

/// `#[rxferrix::test(olap)]`: the configured app, with the analytics copy following the data (so `latest()` works).
#[cfg(feature = "olap")]
#[rxferrix::test(olap)]
async fn olap_tests_get_the_analytics_copy(t: TestApp) {
    use rxferrix::olap::OlapValue;
    assert!(!t.app().auth().signups_allowed(), "still the app's configuration");
    t.advance_time(Duration::from_secs(61)).await.unwrap();
    let olap = t.app().olap().expect("analytics on").clone();
    t.olap_sync().await.unwrap();
    let r = olap.admin_query("SELECT count(*) AS n FROM test_attr_ticks", Vec::<OlapValue>::new()).await.unwrap();
    assert!(r.rows[0]["n"].as_i64().unwrap() >= 1, "{r:?}");
}

/// `#[should_panic]` is checked around the body: it must panic, with the expected text.
#[test]
fn should_panic_is_checked_around_the_body() {
    use rxferrix::__private::run_test_should_panic;
    let message = |run: Box<dyn FnOnce() + std::panic::UnwindSafe>| {
        let payload = std::panic::catch_unwind(run).expect_err("the run panics");
        let text = payload.downcast_ref::<String>().cloned();
        text.or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string())).unwrap_or_default()
    };
    let quiet = message(Box::new(|| run_test_should_panic(None, |_t: TestApp| async {})));
    assert_eq!(quiet, "test did not panic as expected");
    let other = message(Box::new(|| run_test_should_panic(Some("boom"), |_t: TestApp| async { panic!("bang") })));
    assert!(other.contains("panic did not contain expected string"), "{other}");
    run_test_should_panic(Some("boo"), |_t: TestApp| async { panic!("boom") });
}

#[test]
#[should_panic(expected = "got an error that isn't a user error: boom")]
fn assert_user_error_panics_on_other_errors() {
    let result: rxferrix::Result<()> = Err(anyhow::anyhow!("boom"));
    result.assert_user_error("empty_text");
}

/// The bare app has none of the configuration.
#[tokio::test]
async fn test_app_new_is_bare() {
    let t = TestApp::new().await.unwrap();
    t.query_as::<counter::closed>(&Identity::anonymous(), ()).await.unwrap();
    t.advance_time(Duration::from_secs(61)).await.unwrap();
    assert_eq!(t.query::<counter::ticks>(()).await.unwrap(), 0);
    assert!(t.app().auth().signups_allowed());
}
