//! `SignedIn` parameters: the signed-in user, filled from `ctx.auth` instead of the client's arguments.

use rxferrix::auth::User;
use rxferrix::testing::TestApp;
use rxferrix::{Id, Identity, UserError};
use serde_json::json;

pub mod greetings {
    use rxferrix::auth::User;
    use rxferrix::prelude::*;

    /// The injected parameter between two arguments, destructured.
    #[query]
    pub async fn greet(
        ctx: &QueryCtx,
        greeting: String,
        SignedIn(user): SignedIn,
        punctuation: String,
    ) -> Result<String> {
        let _ = ctx;
        Ok(format!("{greeting}, {user}{punctuation}"))
    }

    /// Bound whole, and the only parameter: the function takes no arguments.
    #[mutation]
    pub async fn whoami(_ctx: &MutationCtx, me: SignedIn) -> Result<Id<User>> {
        Ok(*me)
    }

    /// An action passes its identity on to the functions it runs.
    #[action]
    pub async fn whoami_twice(ctx: &ActionCtx, me: rxferrix::auth::SignedIn) -> Result<(Id<User>, Id<User>)> {
        let inner = ctx.run_mutation::<whoami>(()).await?;
        Ok((me.0, inner))
    }
}

/// App types that happen to be called `SignedIn`: written with their path, they are ordinary arguments (also under an
/// `auth` module of the app's own).
pub mod badges {
    use rxferrix::prelude::*;

    pub mod models {
        use rxferrix::prelude::*;

        #[object]
        #[derive(Clone, Debug)]
        pub struct SignedIn {
            pub days: u32,
        }
    }

    pub mod auth {
        use rxferrix::prelude::*;

        #[object]
        #[derive(Clone, Debug)]
        #[ts(rename = "LastSignIn")]
        pub struct SignedIn {
            pub at: f64,
        }
    }

    #[query]
    pub async fn streak(_ctx: &QueryCtx, record: models::SignedIn, me: rxferrix::auth::SignedIn) -> Result<String> {
        Ok(format!("{} days for {}", record.days, *me))
    }

    #[query]
    pub async fn last_seen(_ctx: &QueryCtx, seen: self::auth::SignedIn) -> Result<f64> {
        Ok(seen.at)
    }

    /// A `SignedIn` forwarded by a `macro_rules!` `$ty`: still the signed-in user.
    macro_rules! user_query {
        ($name:ident, $user:ty) => {
            #[query]
            pub async fn $name(_ctx: &QueryCtx, user: $user) -> Result<Id<rxferrix::auth::User>> {
                Ok(*user)
            }
        };
    }
    user_query!(via_macro, SignedIn);
}

fn code(err: rxferrix::Error) -> Option<String> {
    UserError::of(&err).map(|e| e.code.clone())
}

#[tokio::test]
async fn signed_in_parameters_come_from_the_caller() {
    let t = TestApp::new().await.unwrap();
    let ann: Id<User> = t.create_user("ann@example.com", None).await.unwrap();
    let bob: Id<User> = t.create_user("bob@example.com", None).await.unwrap();

    // The args are only the client's arguments.
    let hi = t.as_user(ann).query::<greetings::greet>(("Hi".to_string(), "!".to_string())).await.unwrap();
    assert_eq!(hi, format!("Hi, {ann}!"));
    // A query that takes it is per user: same args, another caller, another result.
    let hi = t.as_user(bob).query::<greetings::greet>(("Hi".to_string(), "!".to_string())).await.unwrap();
    assert_eq!(hi, format!("Hi, {bob}!"));

    assert_eq!(t.as_user(ann).mutation::<greetings::whoami>(()).await.unwrap(), ann);
    assert_eq!(t.as_user(bob).action::<greetings::whoami_twice>(()).await.unwrap(), (bob, bob));
    let record = badges::models::SignedIn { days: 3 };
    assert_eq!(t.as_user(ann).query::<badges::streak>(record).await.unwrap(), format!("3 days for {ann}"));
    assert_eq!(t.as_user(bob).query::<badges::via_macro>(()).await.unwrap(), bob);
    assert_eq!(t.query::<badges::last_seen>(badges::auth::SignedIn { at: 5.0 }).await.unwrap(), 5.0);

    // Signed out: unauthenticated, for every kind of function.
    assert_eq!(
        code(t.query::<greetings::greet>(("Hi".to_string(), "!".to_string())).await.unwrap_err()).as_deref(),
        Some("unauthenticated")
    );
    assert_eq!(code(t.mutation::<greetings::whoami>(()).await.unwrap_err()).as_deref(), Some("unauthenticated"));
    assert_eq!(code(t.action::<greetings::whoami_twice>(()).await.unwrap_err()).as_deref(), Some("unauthenticated"));
}

#[tokio::test]
async fn a_signed_out_caller_is_refused_before_the_arguments_are_read() {
    let t = TestApp::new().await.unwrap();
    let ann = t.create_user("ann@example.com", None).await.unwrap();
    let bad_args = json!({ "greeting": 5 });

    let run = t.app().run_query("signed_in/greetings:greet", bad_args.clone(), &Identity::anonymous()).await;
    assert_eq!(code(run.result.unwrap_err()).as_deref(), Some("unauthenticated"));
    // Signed in, the same args are rejected as args.
    let run = t.app().run_query("signed_in/greetings:greet", bad_args, &Identity::user(ann, None)).await;
    let err = run.result.unwrap_err();
    assert_ne!(code(err).as_deref(), Some("unauthenticated"));
}

#[test]
fn signed_in_is_not_in_the_generated_api() {
    let files =
        rxferrix::codegen::generate(rxferrix::registry().unwrap(), &rxferrix::runtime::registered_tables()).unwrap();
    let api = &files.api_ts;
    for expected in [
        "greet: makeFunctionReference<\"query\", { greeting: string, punctuation: string, }, string>(\"query\", \"signed_in/greetings:greet\")",
        "whoami: makeFunctionReference<\"mutation\", Record<string, never>, Id<\"_users\">>(\"mutation\", \"signed_in/greetings:whoami\")",
        "streak: makeFunctionReference<\"query\", { record: SignedIn, }, string>(\"query\", \"signed_in/badges:streak\")",
        "via_macro: makeFunctionReference<\"query\", Record<string, never>, Id<\"_users\">>(\"query\", \"signed_in/badges:via_macro\")",
    ] {
        assert!(api.contains(expected), "missing {expected:?} in\n{api}");
    }
}
