//! Clients' mutations and actions on a follower: run by the primary, answered once the follower has their commits.
//!
//! **Wire.** One connection per follower ([`Wants::Calls`]); then frames both ways (a `u64` id, then JSON): a
//! [`Request`] per call, a [`Reply`] per answer, in any order, matched by id. The id is
//! outside the JSON so that JSON the other side can't read fails its own call, not the connection all calls share.
//! The primary starts calls in the order they arrive and runs them to their end even if the connection is lost.
//!
//! **Lost connections.** A mutation with an idempotency key (every one a client sends over a WebSocket) is sent again
//! once the primary is back: it runs at most once, since the primary answers a repeat with the recorded response
//! ([`dedup`]). That ends well before those responses expire ([`RESEND_FOR`]). Actions, and mutations over HTTP, have
//! no such key: one the primary may have received is answered with `primary_lost`, as unknown to have run or not. One
//! that wasn't sent waits for a primary, but not for long ([`RECONNECT`]): then it is answered with
//! `primary_unavailable`, and never sent. Nor is one whose caller is gone: nobody would know that it ran after all.
//!
//! **Read-your-writes.** Each reply names a ts whose commits include the call's. The follower holds the reply until it
//! has replayed them, at most [`CATCH_UP`]: the call succeeded either way, and saying otherwise would make clients
//! repeat it.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use super::http::RECONNECT;
use super::link::{self, Backoff, Frames, Protocol, Tls};
use super::{FollowOptions, UpToDate, Wants, greet, http, lock, send_frames, session};
use crate::auth::tokens::TokenError;
use crate::db::dedup::{self, IdempotencyKey, StoredResponse};
use crate::guard::Origin;
use crate::runtime::{ActionRun, App, Identity, MutationRun};
use crate::{Error, UserError};

/// How long a mutation is sent again for. A repeat after its response expired would run it a second time.
const RESEND_FOR: Duration = Duration::from_secs(5 * 60);
/// The same for a first sign-in: its client is waiting to connect.
const RESEND_SIGN_IN_FOR: Duration = Duration::from_secs(10);
const _: () = assert!(RESEND_FOR.as_secs() * 2 <= dedup::RETENTION.as_secs());
/// The longest a reply waits for the follower to have its commits.
pub(super) const CATCH_UP: Duration = Duration::from_secs(30);
/// Frames waiting to be written go out together, up to about this many bytes.
const WRITE_BYTES: usize = 64 << 10;

#[derive(Serialize, Deserialize)]
struct Request {
    path: String,
    args: Value,
    user: Option<String>,
    admin: Option<String>,
    session: Option<String>,
    call: Kind,
}

#[derive(Serialize, Deserialize)]
enum Kind {
    /// Its idempotency key, not scoped to the caller yet: the primary does that.
    Mutation(Option<(String, u64)>),
    Action,
    /// `app.mutation::<F>()` and `app.action::<F>()` in the app's own code, which may call internal functions.
    ServerMutation,
    ServerAction,
    /// The external JWT in `args` is of a user the follower doesn't know: the primary creates them.
    FirstSignIn,
}

#[derive(Serialize, Deserialize)]
struct Reply {
    /// `ts`: a mutation's commit; an action's is the primary's latest commit at its end.
    response: StoredResponse,
    log_lines: Vec<String>,
    /// The commits a client may expect to see once it has the answer.
    seen: u64,
}

fn frame(id: u64, message: &impl Serialize, out: &mut Vec<u8>) -> crate::Result<()> {
    link::frame(out, |out| {
        out.extend(id.to_be_bytes());
        Ok(serde_json::to_writer(out, message)?)
    })
}

/// The next frame: its id and what it holds, if that can be read.
async fn read_frame<T: serde::de::DeserializeOwned>(read: &mut Frames) -> crate::Result<(u64, serde_json::Result<T>)> {
    let frame = read.next().await?;
    let (id, message) = frame.split_first_chunk().context("a malformed call")?;
    Ok((u64::from_be_bytes(*id), serde_json::from_slice(message)))
}

// ---------------------------------------------------------------------------------------------------------------------
// The primary's side
// ---------------------------------------------------------------------------------------------------------------------

/// Run a follower's calls until its connection ends.
pub(super) async fn serve(app: &App, mut read: Frames, out: mpsc::Sender<Vec<u8>>) -> crate::Result<()> {
    let (tx, mut rx) = mpsc::unbounded_channel::<(u64, Option<Reply>)>();
    let requests = async {
        loop {
            let (id, request) = read_frame::<Request>(&mut read).await?;
            let (app, tx) = (app.clone(), tx.clone());
            // On its own, like a socket's (`crate::sync::worker`): it ends even if this connection doesn't last.
            tokio::spawn(async move {
                let reply = match request {
                    Ok(request) => run(&app, request).await,
                    Err(e) => Some(Reply::error(&Error::new(e).context("reading a call"), Vec::new(), 0)),
                };
                let _ = tx.send((id, reply));
            });
        }
        #[allow(unreachable_code)]
        Ok::<_, Error>(())
    };
    let replies = async {
        while let Some(first) = rx.recv().await {
            let (mut frames, mut next, mut lost) = (Vec::new(), Some(first), false);
            while let Some((id, reply)) = next {
                match reply {
                    Some(reply) => frame(id, &reply, &mut frames)?,
                    None => lost = true,
                }
                next = if frames.len() < WRITE_BYTES { rx.try_recv().ok() } else { None };
            }
            send_frames(&out, frames).await?;
            // The follower takes it for lost with the connection, and asks the next primary.
            anyhow::ensure!(!lost, "this server isn't the primary any more");
        }
        Ok(())
    };
    tokio::select! {
        r = requests => r,
        r = replies => r,
    }
}

/// `None`: what became of it isn't known here.
async fn run(app: &App, request: Request) -> Option<Reply> {
    let Request { path, args, user, admin, session, call } = request;
    let identity = Identity { user_id: user, admin_id: admin, session_id: session };
    let latest = || app.db().write_log().latest();
    let (result, log_lines) = match call {
        Kind::Mutation(key) => {
            let key = key.map(|(session_id, request_id)| IdempotencyKey { session_id, request_id });
            let run = app.execute_mutation(&path, args, &identity, key.as_ref()).await;
            (run.result, run.log_lines)
        }
        Kind::Action => {
            let run = app.execute_action(&path, args, &identity).await;
            (run.result.map(|value| (value, latest())), run.log_lines)
        }
        Kind::ServerMutation => {
            let run = app.call_mutation(&path, args, &identity, Origin::Server, None).await;
            (run.result, run.log_lines)
        }
        Kind::ServerAction => {
            let run = app.call_action(&path, args, &identity, Origin::Server).await;
            (run.result.map(|value| (value, latest())), run.log_lines)
        }
        Kind::FirstSignIn => {
            // The primary checks the token itself.
            let signed_in = app.auth().authenticate(app, args.as_str().unwrap_or_default()).await;
            let result = signed_in.map(|_| (Value::Null, latest()));
            let refused = |e| match e {
                TokenError::Unavailable => crate::error::Unconfirmed.into(),
                _ => UserError::new("invalid_token", e.to_string()).into(),
            };
            (result.map_err(refused), Vec::new())
        }
    };
    match result {
        Ok((value, ts)) => Some(Reply { response: StoredResponse::Success { value, ts }, log_lines, seen: ts }),
        Err(e) if e.is::<crate::error::Unconfirmed>() || app.db().is_sealed() => None,
        // It wrote nothing (a mutation), but why it failed may be a commit the follower lacks.
        Err(e) => Some(Reply::error(&e, log_lines, latest())),
    }
}

impl Reply {
    fn error(e: &Error, log_lines: Vec<String>, seen: u64) -> Reply {
        Reply { response: StoredResponse::from_error(e), log_lines, seen }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The follower's side
// ---------------------------------------------------------------------------------------------------------------------

/// The server that runs this follower's calls.
pub(crate) struct Primary {
    calls: mpsc::UnboundedSender<Pending>,
    /// For the requests it answers ([`http::forward`]).
    pub(super) http: http::Connection,
    up_to_date: Arc<UpToDate>,
    stale_after: Option<Duration>,
}

struct Pending {
    request: Request,
    since: Instant,
    way: Arc<Way>,
    reply: oneshot::Sender<Result<Reply, UserError>>,
}

/// How far a call has come. Whoever waits for it gives it up only if it hasn't been sent, and it isn't sent after that.
#[derive(Default)]
struct Way(AtomicU8);

impl Way {
    const HERE: u8 = 0;
    /// Written to a connection, whole or in part: the primary may have it.
    const SENT: u8 = 1;
    const GIVEN_UP: u8 = 2;

    /// Whether it is `to` now: it was still here, or that already.
    fn goes(&self, to: u8) -> bool {
        let was = self.0.compare_exchange(Self::HERE, to, Ordering::AcqRel, Ordering::Acquire);
        was.is_ok() || was == Err(to)
    }

    fn is(&self, what: u8) -> bool {
        self.0.load(Ordering::Acquire) == what
    }
}

impl Pending {
    /// How long it may be sent again for.
    fn repeats_for(&self) -> Option<Duration> {
        match self.request.call {
            Kind::Mutation(Some(_)) => Some(RESEND_FOR),
            Kind::FirstSignIn => Some(RESEND_SIGN_IN_FOR),
            _ => None,
        }
    }

    /// Whether it is kept while there is no connection. (Whoever asked gives up what hasn't been sent.)
    fn may_wait(&self) -> bool {
        match self.repeats_for() {
            Some(most) => self.since.elapsed() < most,
            None => self.way.is(Way::HERE) && !self.reply.is_closed(),
        }
    }

    /// Whether to send it now. From here on, the primary may have it.
    fn goes(&self) -> bool {
        (self.repeats_for().is_some() || !self.reply.is_closed()) && self.way.goes(Way::SENT)
    }

    fn fail(self) {
        let _ = self.reply.send(Err(if self.way.is(Way::SENT) {
            UserError::new("primary_lost", "The connection to the primary was lost: the call may or may not have run")
        } else {
            unavailable()
        }));
    }
}

pub(super) fn unavailable() -> UserError {
    UserError::new("primary_unavailable", "The primary can't be reached: the call did not run")
}

impl Primary {
    /// How long ago this follower last had everything the primary had (`Some(None)`: never since it started), if that
    /// is too long to go on serving what there is here.
    pub(crate) fn stale(&self) -> Option<Option<Duration>> {
        let since = lock(&self.up_to_date).map(|at| at.elapsed());
        self.stale_after.is_some_and(|most| since.is_none_or(|since| since > most)).then_some(since)
    }

    pub(crate) async fn mutation(
        &self,
        app: &App,
        path: &str,
        args: Value,
        identity: &Identity,
        key: Option<&IdempotencyKey>,
    ) -> MutationRun {
        let key = key.map(|k| (k.session_id.clone(), k.request_id));
        let (result, log_lines) = self.call(app, path, args, identity, Kind::Mutation(key)).await;
        MutationRun { result, log_lines }
    }

    pub(crate) async fn action(&self, app: &App, path: &str, args: Value, identity: &Identity) -> ActionRun {
        let (result, log_lines) = self.call(app, path, args, identity, Kind::Action).await;
        ActionRun { result: result.map(|(value, _)| value), log_lines }
    }

    /// The same for the app's own code; a mutation's ts too.
    pub(crate) async fn server_call(
        &self,
        app: &App,
        path: &str,
        args: Value,
        identity: &Identity,
        mutation: bool,
    ) -> crate::Result<(Value, u64)> {
        let kind = if mutation { Kind::ServerMutation } else { Kind::ServerAction };
        self.call(app, path, args, identity, kind).await.0
    }

    /// Have the primary create the user of an external JWT.
    pub(crate) async fn first_sign_in(&self, app: &App, token: &str) -> crate::Result<()> {
        let args = Value::String(token.to_string());
        self.call(app, "", args, &Identity::default(), Kind::FirstSignIn).await.0.map(|_| ())
    }

    async fn call(
        &self,
        app: &App,
        path: &str,
        args: Value,
        identity: &Identity,
        call: Kind,
    ) -> (crate::Result<(Value, u64)>, Vec<String>) {
        let request = Request {
            path: path.to_string(),
            args,
            user: identity.user_id.clone(),
            admin: identity.admin_id.clone(),
            session: identity.session_id.clone(),
            call,
        };
        let repeats = matches!(request.call, Kind::Mutation(Some(_)));
        let (tx, mut rx) = oneshot::channel();
        let way = Arc::new(Way::default());
        let pending = Pending { request, since: Instant::now(), way: way.clone(), reply: tx };
        let waits = pending.repeats_for().is_some();
        if self.calls.send(pending).is_err() {
            // (This server closes. What is said below of a client that asks again goes for this call too.)
            let e = if repeats { crate::error::Unconfirmed.into() } else { unavailable().into() };
            return (Err(e), Vec::new());
        }
        let answer = tokio::select! {
            answer = &mut rx => answer,
            () = tokio::time::sleep(RECONNECT), if !waits => {
                if way.goes(Way::GIVEN_UP) {
                    return (Err(unavailable().into()), Vec::new());
                }
                rx.await
            }
        };
        let reply = match answer {
            Ok(Ok(reply)) => reply,
            Ok(Err(e)) => return (Err(e.into()), Vec::new()),
            // Dropped with the connection, as this server closes.
            // (The client's socket ends too, and it asks again, maybe another server: the primary finds out whether it ran.)
            Err(_) if repeats => return (Err(crate::error::Unconfirmed.into()), Vec::new()),
            Err(_) if way.goes(Way::GIVEN_UP) => return (Err(unavailable().into()), Vec::new()),
            Err(_) => {
                let e = UserError::new("primary_lost", "This server is closing: the call may or may not have run");
                return (Err(e.into()), Vec::new());
            }
        };
        tokio::select! {
            _ = app.db().write_log().wait_for(reply.seen) => {}
            _ = app.closed() => {}
            _ = tokio::time::sleep(CATCH_UP) => {
                tracing::warn!(path, ts = reply.seen, "answering a call whose commits haven't arrived here yet");
            }
        }
        (reply.response.into_result(), reply.log_lines)
    }
}

type Unanswered = Mutex<BTreeMap<u64, Pending>>;

/// Send `app`'s client calls to the primary for as long as the returned future runs. `there`: told when the primary can
/// be reached again, so that calls don't go on failing until the next attempt.
pub(super) fn forward(
    app: &App,
    options: &FollowOptions,
    tls: Tls,
    http: http::Connection,
    up_to_date: Arc<UpToDate>,
    there: Arc<tokio::sync::Notify>,
) -> crate::Result<impl Future<Output = Infallible> + use<>> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let primary = Primary { calls: tx, http, up_to_date, stale_after: options.stale_after };
    anyhow::ensure!(app.primary().set(primary).is_ok(), "this app follows a primary already");
    let options = options.clone();
    Ok(async move {
        let (unanswered, mut next_id, mut backoff) = (Unanswered::default(), 0, Backoff::default());
        loop {
            let started = Instant::now();
            // (Until there is a primary, calls wait like those below.)
            let (address, term) = tokio::select! {
                to = options.primary() => to,
                () = waiting(&unanswered, &mut next_id, &mut rx) => unreachable!(),
            };
            let connection = connected(&options, &tls, (&address, term), &unanswered, &mut next_id, &mut rx);
            let Err(e) = options.while_primary(term, connection).await;
            tracing::warn!("no connection to the primary for calls, connecting again: {e:#}");
            fail_expired(&unanswered);
            if started.elapsed() > Backoff::MOST * 2 {
                backoff.reset();
            }
            tokio::select! {
                () = options.pause(&mut backoff, term) => {}
                _ = there.notified() => {}
                () = waiting(&unanswered, &mut next_id, &mut rx) => unreachable!(),
            }
        }
    })
}

/// Those that may not wait any longer are answered, and not sent.
fn fail_expired(unanswered: &Unanswered) {
    for (_, call) in lock(unanswered).extract_if(.., |_, call| !call.may_wait()) {
        call.fail();
    }
}

/// While there is no connection: calls wait to be sent, but not for longer than they may. Never ends.
async fn waiting(unanswered: &Unanswered, next_id: &mut u64, rx: &mut mpsc::UnboundedReceiver<Pending>) {
    let mut sweep = tokio::time::interval(Duration::from_secs(1));
    let mut open = true;
    loop {
        tokio::select! {
            call = rx.recv(), if open => match call {
                Some(call) => {
                    *next_id += 1;
                    lock(unanswered).insert(*next_id, call);
                }
                None => open = false,
            },
            _ = sweep.tick() => fail_expired(unanswered),
        }
    }
}

/// Connect, repeat what is unanswered in its order, and send calls and take replies until the connection fails.
async fn connected(
    options: &FollowOptions,
    tls: &Tls,
    (address, term): (&str, u64),
    unanswered: &Unanswered,
    next_id: &mut u64,
    rx: &mut mpsc::UnboundedReceiver<Pending>,
) -> crate::Result<Infallible> {
    let stream = tls.connect(address, Protocol::Frames, options.timing).await?;
    session(stream, options.timing, async |mut read, tx| {
        greet(&mut read, &tx, &options.hello(Wants::Calls, term)).await?;
        let mut out = Vec::new();
        // (Connecting took a while, too.)
        fail_expired(unanswered);
        lock(unanswered).retain(|_, call| call.goes());
        for (id, call) in lock(unanswered).iter() {
            frame(*id, &call.request, &mut out)?;
        }
        let requests = async {
            loop {
                if !out.is_empty() {
                    send_frames(&tx, std::mem::take(&mut out)).await?;
                }
                let mut next = rx.recv().await;
                while let Some(call) = next {
                    if call.goes() {
                        *next_id += 1;
                        let framed = frame(*next_id, &call.request, &mut out);
                        // Before it is written: its reply finds it.
                        lock(unanswered).insert(*next_id, call);
                        framed?;
                    }
                    next = if out.len() < WRITE_BYTES { rx.try_recv().ok() } else { None };
                }
            }
        };
        let replies = async {
            loop {
                let (id, reply) = read_frame::<Reply>(&mut read).await?;
                if let Some(call) = lock(unanswered).remove(&id) {
                    let reply = reply.unwrap_or_else(|e| {
                        Reply::error(&Error::new(e).context("the call ran; reading its reply"), Vec::new(), 0)
                    });
                    let _ = call.reply.send(Ok(reply));
                }
            }
        };
        tokio::select! {
            r = requests => r,
            r = replies => r,
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// There may be no primary for longer than one remembers what it answered: sent after that, a mutation would run a
    /// second time.
    #[tokio::test]
    async fn calls_dont_wait_for_a_primary_for_good() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let call = |call: Kind, age: Duration, sent: bool| {
            let request = Request { path: "f".into(), args: Value::Null, user: None, admin: None, session: None, call };
            let (reply, answer) = oneshot::channel();
            let way = Arc::new(Way::default());
            assert!(!sent || way.goes(Way::SENT));
            assert!(tx.send(Pending { request, since: Instant::now() - age, way, reply }).is_ok());
            answer
        };
        let keyed = || Kind::Mutation(Some(("s".into(), 1)));
        let (old, old_unsent) = (call(keyed(), RESEND_FOR, true), call(keyed(), RESEND_FOR, false));
        let (mut young, mut action) = (call(keyed(), RESEND_FOR / 2, true), call(Kind::Action, Duration::ZERO, false));
        let (unanswered, mut next_id) = (Unanswered::default(), 0);
        let code =
            async |answer: oneshot::Receiver<Result<Reply, UserError>>| answer.await.unwrap().err().unwrap().code;
        tokio::select! {
            () = waiting(&unanswered, &mut next_id, &mut rx) => unreachable!(),
            codes = async { (code(old).await, code(old_unsent).await) } => {
                assert_eq!(codes, ("primary_lost".into(), "primary_unavailable".into()));
            }
        }
        assert_eq!(lock(&unanswered).len(), 2);
        assert!(young.try_recv().is_err() && action.try_recv().is_err());
    }
}
