//! Who shares a query's result, by what the query reads of `ctx.auth`, and first runs of the same query by many
//! sessions at once. How many runs those take, whichever finishes first, is tested in
//! `sync::subscriptions::manager::runs`.

use std::collections::BTreeMap;
use std::time::Duration;

use rxferrix::auth::{AuthConfig, User};
use rxferrix::testing::TestApp;
use rxferrix::{App, FunctionRef, Id, Identity};
use serde_json::{Value, json};

use crate::common::todos;
use crate::shared::{Client, assert_manager_empty, executions, sign_up, total_executions};

/// Queries that count the todos (so that a commit reruns them), after different looks at the caller.
pub mod fns {
    use rxferrix::prelude::*;

    use crate::common::todos::Todo;

    async fn todos(ctx: &QueryCtx) -> Result<usize> {
        Ok(ctx.db.query::<Todo>().collect().await?.len())
    }

    #[query]
    pub async fn for_anyone(ctx: &QueryCtx) -> Result<usize> {
        todos(ctx).await
    }

    // Four ways to only ask that someone is signed in.
    #[query]
    pub async fn members_wild(ctx: &QueryCtx, _: SignedIn) -> Result<usize> {
        todos(ctx).await
    }

    #[query]
    pub async fn members_named(ctx: &QueryCtx, _user: SignedIn) -> Result<usize> {
        todos(ctx).await
    }

    #[query]
    pub async fn members_pattern(ctx: &QueryCtx, SignedIn(_user): SignedIn) -> Result<usize> {
        todos(ctx).await
    }

    #[query]
    pub async fn members_check(ctx: &QueryCtx) -> Result<usize> {
        ctx.auth.require_user()?;
        todos(ctx).await
    }

    /// Named as if unused, but used.
    #[query]
    pub async fn underscored(ctx: &QueryCtx, _user: SignedIn) -> Result<String> {
        let n = todos(ctx).await?;
        Ok(format!("{}:{n}", *_user))
    }

    /// The same, where only the text of a macro says so.
    #[query]
    pub async fn in_format(ctx: &QueryCtx, SignedIn(_user): SignedIn) -> Result<String> {
        let n = todos(ctx).await?;
        Ok(format!("{_user}:{n}"))
    }

    /// What the macros pass for a parameter that the function can't read.
    #[query]
    pub async fn stand_in(ctx: &QueryCtx) -> Result<String> {
        let user = <SignedIn as rxferrix::__private::FromCtx<QueryCtx>>::unread(ctx)?;
        Ok(user.to_string())
    }

    /// Starts to depend on who the user is once there is a todo.
    #[query]
    pub async fn who_later(ctx: &QueryCtx) -> Result<String> {
        ctx.auth.require_user()?;
        match todos(ctx).await? {
            0 => Ok("nothing".into()),
            n => Ok(format!("{}:{n}", ctx.auth.require_user()?)),
        }
    }

    /// `ctx.auth` as text shows who it is.
    #[query]
    pub async fn as_text(ctx: &QueryCtx) -> Result<String> {
        todos(ctx).await?;
        Ok(format!("{:?}", ctx.auth))
    }

    /// Depends on nothing, the role, the principal or the session, by `round`.
    #[query]
    pub async fn by_round(ctx: &QueryCtx, round: u32) -> Result<String> {
        todos(ctx).await?;
        let or_none = |id: Option<String>| id.unwrap_or_else(|| "none".into());
        Ok(match round % 4 {
            0 => "anyone".into(),
            1 => ctx.auth.is_admin().to_string(),
            2 => or_none(ctx.auth.user_id().map(|id| id.to_string())),
            _ => or_none(ctx.auth.session_id().map(|id| id.to_string())),
        })
    }
}

/// Two sessions of Ann's, one of Bob's.
struct Users {
    ann: String,
    bob: String,
    tokens: [String; 3],
}

async fn users(app: &App) -> Users {
    let (ann, first) = sign_up(app, "ann@example.com").await;
    let second = app.auth().sign_in_as(app, ann.parse().unwrap()).await.unwrap().access_token;
    let (bob, third) = sign_up(app, "bob@example.com").await;
    Users { ann, bob, tokens: [first, second, third] }
}

fn runs(by: &[(Option<&str>, usize)]) -> BTreeMap<Option<String>, usize> {
    by.iter().map(|(user, n)| (user.map(|id| format!("user:{id}")), *n)).collect()
}

/// Signed-in users share the result of a query that only asks for one, so it can't get at who it is.
#[tokio::test]
async fn a_user_that_is_not_read_is_nobody() {
    let t = TestApp::with_auth(AuthConfig::password().rate_limits(None)).await.unwrap();
    let users = users(t.app()).await;
    for id in [&users.ann, &users.bob] {
        let seen = t.as_user(id.parse::<Id<User>>().unwrap()).query::<fns::stand_in>(()).await.unwrap();
        assert!(![&users.ann, &users.bob].contains(&&seen), "{seen}");
    }
    t.query::<fns::stand_in>(()).await.expect_err("nobody is signed in");
}

/// An anonymous client, two sessions of one user and another user subscribe one after the other, and then a commit
/// reruns the queries. The results are each caller's own, and a query runs once for those who are the same to it.
#[tokio::test]
async fn a_query_runs_once_for_everyone_it_is_the_same_for() {
    let t = TestApp::with_auth(AuthConfig::password().rate_limits(None)).await.unwrap();
    let app = t.app().clone();
    let users = users(&app).await;
    let (ann, bob) = (users.ann.as_str(), users.bob.as_str());
    let members = [
        fns::members_wild::path(),
        fns::members_named::path(),
        fns::members_pattern::path(),
        fns::members_check::path(),
    ];
    let personal = [fns::underscored::path(), fns::in_format::path()];

    let mut clients = Vec::new();
    for (token, id) in [None, Some(0), Some(1), Some(2)].into_iter().zip([None, Some(ann), Some(ann), Some(bob)]) {
        let mut c = Client::new(&app).await;
        if let Some(i) = token {
            c.authenticate(Some(&users.tokens[i])).await;
        }
        // What a signed-in user gets; anyone else is refused.
        let member = |value: Value| match id {
            Some(_) => Ok(value),
            None => Err("You must be signed in".to_string()),
        };
        assert_eq!(c.subscribe(0, &fns::for_anyone::path(), json!({})).await, Ok(json!(0)));
        for (qid, path) in (1..).zip(&members) {
            assert_eq!(c.subscribe(qid, path, json!({})).await, member(json!(0)), "{path}");
        }
        for (qid, path) in (5..).zip(&personal) {
            let own = json!(format!("{}:0", id.unwrap_or_default()));
            assert_eq!(c.subscribe(qid, path, json!({})).await, member(own), "{path}");
        }
        assert_eq!(c.subscribe(7, &fns::who_later::path(), json!({})).await, member(json!("nothing")));
        let text = c.subscribe(8, &fns::as_text::path(), json!({})).await.unwrap();
        assert_eq!(
            (text.as_str().unwrap().contains(ann), text.as_str().unwrap().contains(bob)),
            (id == Some(ann), id == Some(bob))
        );
        clients.push(c);
    }
    assert_eq!(total_executions(&app, &fns::for_anyone::path()).await, 1);
    for path in members.iter().chain([&fns::who_later::path()]) {
        assert_eq!(executions(&app, path).await, runs(&[(None, 1), (Some(ann), 1)]), "{path}");
    }
    for path in &personal {
        assert_eq!(executions(&app, path).await, runs(&[(None, 1), (Some(ann), 1), (Some(bob), 1)]), "{path}");
    }
    assert_eq!(
        executions(&app, &fns::as_text::path()).await,
        runs(&[(None, 1), (Some(ann), 2), (Some(bob), 1)]),
        "it shows the session"
    );

    // Calls from outside find the shared result, if it is theirs.
    let as_bob = t.as_user(bob.parse::<Id<User>>().unwrap());
    assert_eq!(as_bob.query::<fns::members_check>(()).await.unwrap(), 0);
    assert_eq!(executions(&app, &members[3]).await, runs(&[(None, 1), (Some(ann), 1)]), "from the cache");
    t.query::<fns::members_check>(()).await.expect_err("signed-in users' result isn't for the anonymous");
    assert_eq!(as_bob.query::<fns::in_format>(()).await.unwrap(), format!("{bob}:0"));

    let before = executions(&app, &members[0]).await;
    t.mutation::<todos::add>(("x".to_string(),)).await.unwrap();
    for (c, id) in clients.iter_mut().zip([None, Some(ann), Some(ann), Some(bob)]) {
        c.until(|c| c.value(0) == json!(1)).await;
        let Some(id) = id else {
            assert!((1..=7).all(|qid| c.results[&qid].is_err()));
            continue;
        };
        // All of it is from the same commit, so nothing is left to wait for.
        assert!((1..=4).all(|qid| c.value(qid) == json!(1)));
        assert!((5..=7).all(|qid| c.value(qid) == json!(format!("{id}:1"))), "{:?}", c.results);
    }
    assert_eq!(executions(&app, &members[0]).await.values().sum::<usize>(), before.values().sum::<usize>() + 1);

    // The socket's user changes: what only asks for a user stays, what shows one follows.
    let bobs = &mut clients[3];
    bobs.authenticate(Some(&users.tokens[0])).await;
    assert!((1..=4).all(|qid| bobs.value(qid) == json!(1)));
    assert!((5..=7).all(|qid| bobs.value(qid) == json!(format!("{ann}:1"))), "{:?}", bobs.results);
    bobs.authenticate(None).await;
    assert_eq!(bobs.value(0), json!(1));
    assert!((1..=7).all(|qid| bobs.results[&qid].is_err()), "{:?}", bobs.results);

    drop(clients);
    assert_manager_empty(&app).await;
}

/// Many sockets start the same queries at the same time, change users in between, leave with runs under way, and
/// commits land all along: whatever a socket holds is what its user of the moment would get.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sockets_that_start_the_same_queries_at_once_only_get_their_own_results() {
    const ROUNDS: u64 = 24;
    let t = TestApp::with_auth(AuthConfig::password().rate_limits(None)).await.unwrap();
    let app = t.app().clone();
    let users = users(&app).await;
    // Each token with the user and session it stands for.
    let mut callers: Vec<(Option<String>, Identity)> = vec![(None, Identity::anonymous())];
    for token in &users.tokens {
        callers.push((Some(token.clone()), app.auth().authenticate(&app, token).await.unwrap().identity));
    }
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(12));
    let mut sockets = Vec::new();
    for socket in 0..12u64 {
        let (app, callers, start) = (app.clone(), callers.clone(), start.clone());
        sockets.push(tokio::spawn(async move {
            let caller = |round: u64| &callers[((socket + round / 3) % 4) as usize];
            let holds = |c: &Client, identity: &Identity, qid: u64| {
                let id = |id: &Option<String>| json!(id.clone().unwrap_or_else(|| "none".into()));
                let own = match qid % 4 {
                    0 => json!("anyone"),
                    1 => json!("false"),
                    2 => id(&identity.user_id),
                    _ => id(&identity.session_id),
                };
                assert_eq!(c.value(qid), own, "socket {socket}, round {qid}, as {identity:?}");
            };
            let mut c = Client::new(&app).await;
            for round in 0..ROUNDS {
                // Not for good, should one of them have failed.
                let _ = tokio::time::timeout(Duration::from_secs(2), start.wait()).await;
                let (token, identity) = caller(round);
                if round % 3 == 0 {
                    c.authenticate(token.as_deref()).await;
                    let held: Vec<u64> = c.results.keys().copied().collect();
                    held.into_iter().for_each(|qid| holds(&c, identity, qid));
                }
                c.subscribe(round, &fns::by_round::path(), json!({ "round": round })).await.unwrap();
                (0..=round).for_each(|qid| holds(&c, identity, qid));
                if round % 5 == socket % 5 {
                    let add = json!({ "text": "x" });
                    app.run_mutation(&todos::add::path(), add, &Identity::default()).await.unwrap();
                }
                if socket % 3 == 0 {
                    // One that is gone before it is answered.
                    let gone = Client::new(&app).await;
                    let add = rxferrix::sync::protocol::QuerySetModification::Add {
                        query_id: 0,
                        udf_path: fns::by_round::path(),
                        args: json!({ "round": round + 1 }),
                        have: None,
                    };
                    gone.send(rxferrix::sync::protocol::ClientMessage::ModifyQuerySet {
                        base_version: 0,
                        new_version: 1,
                        modifications: vec![add],
                    })
                    .await;
                }
            }
        }));
    }
    for socket in sockets {
        socket.await.unwrap();
    }
    assert_manager_empty(&app).await;
}
