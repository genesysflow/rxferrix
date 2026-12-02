//! `#[validate(..)]` on function arguments: checked (and trimmed) after decoding, before the function runs, on every
//! way a function is called.

use rxferrix::scheduler::JobState;
use rxferrix::testing::*;
use rxferrix::{FunctionRef, Identity, UserError};
use serde_json::json;

pub mod forms {
    use rxferrix::prelude::*;
    use rxferrix::scheduler::ScheduledJob;

    pub const MAX_TAGS: usize = 3;

    /// Trimmed, then checked; the error's code and message are the attribute's own.
    #[mutation]
    pub async fn rename(
        _ctx: &MutationCtx,
        #[validate(trim, length(1..=8), code = "invalid_name", message = "A name has 1 to 8 characters")]
        display_name: String,
    ) -> Result<String> {
        Ok(display_name)
    }

    /// The default code and messages, several arguments (checked in order), and an `Option` (`None` passes).
    #[mutation]
    pub async fn create(
        _ctx: &MutationCtx,
        #[validate(pattern = "[a-z0-9-]+")] slug: String,
        #[validate(range(1..=100))] seats: u32,
        #[validate(non_empty, length(..=MAX_TAGS))] tags: Vec<String>,
        #[validate(trim, length(..=5))] topic: Option<String>,
    ) -> Result<String> {
        Ok(format!("{slug} {seats} {tags:?} {topic:?}"))
    }

    /// Several attributes on one argument, each with its own code: the first failing rule wins.
    #[query]
    pub async fn code_of(
        _ctx: &QueryCtx,
        #[validate(trim, non_empty, code = "empty")]
        #[validate(length(..=4), code = "too_long")]
        #[validate(pattern = "(?x) [A-Z]+  # capitals only", code = "not_upper")]
        code: String,
    ) -> Result<String> {
        Ok(code)
    }

    /// Run from an action: the checks apply to `ctx.run_mutation` too.
    #[action]
    pub async fn rename_twice(ctx: &ActionCtx, first: String, second: String) -> Result<(String, String)> {
        let first = ctx.run_mutation::<rename>(first).await?;
        let second = ctx.run_mutation::<rename>(second).await?;
        Ok((first, second))
    }

    /// A renamed argument: errors name it as the client sends it.
    #[query]
    pub async fn titled(
        _ctx: &QueryCtx,
        #[serde(rename = "title")]
        #[validate(non_empty)]
        heading: String,
    ) -> Result<String> {
        Ok(heading)
    }

    #[internal_mutation]
    pub async fn record(ctx: &MutationCtx, #[validate(range(..10))] n: u32) -> Result<()> {
        let _ = (ctx, n);
        Ok(())
    }

    /// Schedules `record`: the args are only stored, and checked when the job runs.
    #[mutation]
    pub async fn record_later(ctx: &MutationCtx, n: u32) -> Result<Id<ScheduledJob>> {
        ctx.scheduler.run_after::<record>(TimeSpan::ZERO, n).await
    }

    #[query]
    pub async fn job(ctx: &QueryCtx, id: Id<ScheduledJob>) -> Result<Option<Doc<ScheduledJob>>> {
        ctx.db.get(id).await
    }
}

use forms::*;

fn user_error(result: rxferrix::Result<impl std::fmt::Debug>) -> UserError {
    let err = result.expect_err("the call fails");
    UserError::of(&err).unwrap_or_else(|| panic!("a user error, got {err:#}")).clone()
}

#[tokio::test]
async fn arguments_are_trimmed_and_checked() {
    let t = TestApp::new().await.unwrap();
    assert_eq!(t.mutation::<rename>("  Ada  ".to_string()).await.unwrap(), "Ada");
    let err = user_error(t.mutation::<rename>("   ".to_string()).await);
    assert_eq!((err.code.as_str(), err.message.as_str()), ("invalid_name", "A name has 1 to 8 characters"));
    assert_eq!(err.data, json!({ "argument": "displayName" }));
    // Trimmed first: 8 characters inside the spaces pass.
    assert_eq!(t.mutation::<rename>(" Ada Byrn ".to_string()).await.unwrap(), "Ada Byrn");
    t.mutation::<rename>("Ada Byron".to_string()).await.assert_user_error("invalid_name");
}

#[tokio::test]
async fn default_codes_and_messages() {
    let t = TestApp::new().await.unwrap();
    let ok = t.mutation::<create>(("general".to_string(), 10, vec!["a".to_string()], None)).await.unwrap();
    assert_eq!(ok, r#"general 10 ["a"] None"#);
    let ok = t.mutation::<create>(("x".to_string(), 1, vec!["a".to_string()], Some("  hi ".to_string()))).await;
    assert_eq!(ok.unwrap(), r#"x 1 ["a"] Some("hi")"#);

    let cases: Vec<(rxferrix::Result<String>, &str, &str)> = vec![
        (
            t.mutation::<create>(("General".to_string(), 10, vec!["a".to_string()], None)).await,
            "slug",
            "slug is not in the expected format",
        ),
        (
            t.mutation::<create>(("g".to_string(), 0, vec!["a".to_string()], None)).await,
            "seats",
            "seats must be between 1 and 100",
        ),
        (t.mutation::<create>(("g".to_string(), 5, vec![], None)).await, "tags", "tags can't be empty"),
        (
            t.mutation::<create>(("g".to_string(), 5, vec!["a".to_string(); 4], None)).await,
            "tags",
            "tags must have at most 3 items",
        ),
        (
            t.mutation::<create>(("g".to_string(), 5, vec!["a".to_string()], Some("toolong".to_string()))).await,
            "topic",
            "topic must have at most 5 characters",
        ),
        // Several failures: the first argument's.
        (t.mutation::<create>(("G".to_string(), 0, vec![], None)).await, "slug", "slug is not in the expected format"),
    ];
    for (result, argument, message) in cases {
        let err = user_error(result);
        assert_eq!(err.code, "invalid_argument");
        assert_eq!(err.message, message);
        assert_eq!(err.data, json!({ "argument": argument }));
    }
}

#[tokio::test]
async fn a_renamed_argument_is_named_as_sent() {
    let t = TestApp::new().await.unwrap();
    let err = user_error(t.query::<titled>(String::new()).await);
    assert_eq!((err.message.as_str(), &err.data), ("title can't be empty", &json!({ "argument": "title" })));
}

#[tokio::test]
async fn rules_run_in_order() {
    let t = TestApp::new().await.unwrap();
    assert_eq!(t.query::<code_of>(" AB ".to_string()).await.unwrap(), "AB");
    t.query::<code_of>("  ".to_string()).await.assert_user_error("empty");
    t.query::<code_of>("ABCDE".to_string()).await.assert_user_error("too_long");
    t.query::<code_of>("ab".to_string()).await.assert_user_error("not_upper");
}

#[tokio::test]
async fn every_caller_gets_the_checks() {
    let t = TestApp::new().await.unwrap();
    // A client call with JSON arguments.
    let app = t.app();
    let err = app
        .run_mutation(&rename::path(), json!({ "displayName": "  " }), &Identity::anonymous())
        .await
        .expect_err("refused");
    assert_eq!(UserError::of(&err).unwrap().code, "invalid_name");
    // `ctx.run_mutation` from an action.
    let pair = t.action::<rename_twice>(("a ".to_string(), " b".to_string())).await.unwrap();
    assert_eq!(pair, ("a".to_string(), "b".to_string()));
    t.action::<rename_twice>(("a".to_string(), "".to_string())).await.assert_user_error("invalid_name");
    // An internal function.
    t.mutation::<record>(9).await.unwrap();
    t.mutation::<record>(10).await.assert_user_error("invalid_argument");
    // A scheduled job: scheduling succeeds, the job fails when it runs.
    let (ok, bad) = (t.mutation::<record_later>(9).await.unwrap(), t.mutation::<record_later>(10).await.unwrap());
    assert_eq!(t.run_due_jobs().await.unwrap(), 2);
    let (ok, bad) = (t.query::<job>(ok).await.unwrap().unwrap(), t.query::<job>(bad).await.unwrap().unwrap());
    assert_eq!((ok.state, bad.state), (JobState::Success, JobState::Failed));
    assert!(bad.error.as_deref().unwrap().contains("n must be less than 10"), "{:?}", bad.error);
}
