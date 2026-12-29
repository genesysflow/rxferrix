//! Clients' mutations and actions on a follower: run by the primary, answered once the follower has their commits.
//!
//! **Wire.** One connection per follower, opened with a [`Hello`] whose `calls` is set; then frames both ways (`u32`
//! length, `u64` id, then JSON): a [`Request`] per call, a [`Reply`] per answer, in any order, matched by id. The id is
//! outside the JSON so that JSON the other side can't read fails its own call, not the connection all calls share.
//! The primary starts calls in the order they arrive and runs them to their end even if the connection is lost.
//!
//! **Lost connections.** A mutation with an idempotency key (every one a client sends over a WebSocket) is sent again
//! once the primary is back: it runs at most once, since the primary answers a repeat with the recorded response
//! ([`dedup`]). That ends well before those responses expire ([`RESEND_FOR`]). Actions, and mutations over HTTP, have
//! no such key: one the primary may have received is answered with `primary_lost`, as unknown to have run or not, and
//! one that was never sent with `primary_unavailable`.
//!
//! **Read-your-writes.** Each reply names a ts whose commits include the call's. The follower holds the reply until it
//! has replayed them, at most [`CATCH_UP`]: the call succeeded either way, and saying otherwise would make clients
//! repeat it.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{mpsc, oneshot};

use super::{Hello, RECONNECT_AFTER};
use crate::db::dedup::{self, IdempotencyKey, StoredResponse};
use crate::runtime::{ActionRun, App, Identity, MutationRun};
use crate::{Error, UserError};

/// How long a mutation is sent again for. A repeat after its response expired would run it a second time.
const RESEND_FOR: Duration = Duration::from_secs(5 * 60);
const _: () = assert!(RESEND_FOR.as_secs() * 2 <= dedup::RETENTION.as_secs());
/// The longest a reply waits for the follower to have its commits.
const CATCH_UP: Duration = Duration::from_secs(30);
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
    let start = out.len();
    out.extend([0; 4]);
    out.extend(id.to_be_bytes());
    serde_json::to_writer(&mut *out, message)?;
    let len = u32::try_from(out.len() - start - 12).context("a call over 4 GiB")?;
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
    Ok(())
}

/// The next frame: its id and what it holds, if that can be read.
async fn read_frame<T: serde::de::DeserializeOwned>(
    read: &mut BufReader<OwnedReadHalf>,
) -> std::io::Result<(u64, serde_json::Result<T>)> {
    let len = read.read_u32().await?;
    let id = read.read_u64().await?;
    let mut frame = vec![0; len as usize];
    read.read_exact(&mut frame).await?;
    Ok((id, serde_json::from_slice(&frame)))
}

// ---------------------------------------------------------------------------------------------------------------------
// The primary's side
// ---------------------------------------------------------------------------------------------------------------------

/// Run a follower's calls until its connection ends.
pub(super) async fn serve(
    app: &App,
    mut read: BufReader<OwnedReadHalf>,
    mut write: OwnedWriteHalf,
) -> crate::Result<()> {
    let (tx, mut rx) = mpsc::unbounded_channel::<(u64, Reply)>();
    let requests = async {
        loop {
            let (id, request) = read_frame::<Request>(&mut read).await?;
            let (app, tx) = (app.clone(), tx.clone());
            // On its own, like a socket's (`crate::sync::worker`): it ends even if this connection doesn't last.
            tokio::spawn(async move {
                let reply = match request {
                    Ok(request) => run(&app, request).await,
                    Err(e) => Reply::error(&Error::new(e).context("reading a call"), Vec::new(), 0),
                };
                let _ = tx.send((id, reply));
            });
        }
        #[allow(unreachable_code)]
        Ok::<_, Error>(())
    };
    let replies = async {
        let mut out = Vec::new();
        while let Some((id, reply)) = rx.recv().await {
            out.clear();
            frame(id, &reply, &mut out)?;
            while out.len() < WRITE_BYTES
                && let Ok((id, reply)) = rx.try_recv()
            {
                frame(id, &reply, &mut out)?;
            }
            write.write_all(&out).await?;
        }
        Ok(())
    };
    tokio::select! {
        r = requests => r,
        r = replies => r,
    }
}

async fn run(app: &App, request: Request) -> Reply {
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
    };
    match result {
        Ok((value, ts)) => Reply { response: StoredResponse::Success { value, ts }, log_lines, seen: ts },
        // It wrote nothing (a mutation), but why it failed may be a commit the follower lacks.
        Err(e) => Reply::error(&e, log_lines, latest()),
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
}

struct Pending {
    request: Request,
    since: Instant,
    /// Written to a connection, whole or in part: the primary may have it.
    sent: bool,
    reply: oneshot::Sender<Result<Reply, UserError>>,
}

impl Pending {
    fn may_repeat(&self) -> bool {
        matches!(self.request.call, Kind::Mutation(Some(_))) && self.since.elapsed() < RESEND_FOR
    }

    fn fail(self) {
        let _ = self.reply.send(Err(if self.sent {
            UserError::new("primary_lost", "The connection to the primary was lost: the call may or may not have run")
        } else {
            unavailable()
        }));
    }
}

fn unavailable() -> UserError {
    UserError::new("primary_unavailable", "The primary can't be reached: the call did not run")
}

impl Primary {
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
        let (tx, rx) = oneshot::channel();
        let pending = Pending { request, since: Instant::now(), sent: false, reply: tx };
        if self.calls.send(pending).is_err() {
            return (Err(unavailable().into()), Vec::new());
        }
        let reply = match rx.await {
            Ok(Ok(reply)) => reply,
            Ok(Err(e)) => return (Err(e.into()), Vec::new()),
            // Dropped with the connection, as this server closes.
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

/// Send `app`'s client calls to `primary` for as long as the returned future runs.
pub(super) fn forward(
    app: &App,
    name: String,
    primary: SocketAddr,
) -> crate::Result<impl Future<Output = Infallible> + use<>> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    anyhow::ensure!(app.primary().set(Primary { calls: tx }).is_ok(), "this app follows a primary already");
    Ok(async move {
        let (unanswered, mut next_id) = (Arc::new(Unanswered::default()), 0);
        loop {
            let e = match connected(&name, primary, &unanswered, &mut next_id, &mut rx).await {
                Ok(never) => match never {},
                Err(e) => e,
            };
            tracing::warn!("no connection to the primary for calls, connecting again: {e:#}");
            {
                let mut calls = unanswered.lock().unwrap_or_else(|e| e.into_inner());
                while let Ok(call) = rx.try_recv() {
                    next_id += 1;
                    calls.insert(next_id, call);
                }
                for (_, call) in calls.extract_if(.., |_, call| !call.may_repeat()) {
                    call.fail();
                }
            }
            tokio::time::sleep(RECONNECT_AFTER).await;
        }
    })
}

/// Connect, repeat what is unanswered in its order, and send calls and take replies until the connection fails.
async fn connected(
    name: &str,
    primary: SocketAddr,
    unanswered: &Unanswered,
    next_id: &mut u64,
    rx: &mut mpsc::UnboundedReceiver<Pending>,
) -> crate::Result<Infallible> {
    let lock = || unanswered.lock().unwrap_or_else(|e| e.into_inner());
    let stream = TcpStream::connect(primary).await?;
    stream.set_nodelay(true)?;
    let (read, mut write) = stream.into_split();
    let mut read = BufReader::with_capacity(WRITE_BYTES, read);
    let hello = Hello { follower: name.into(), at: None, calls: true };
    let mut out = format!("{}\n", serde_json::to_string(&hello)?).into_bytes();
    for (id, call) in lock().iter_mut() {
        call.sent = true;
        frame(*id, &call.request, &mut out)?;
    }
    let requests = async {
        loop {
            write.write_all(&out).await?;
            out.clear();
            let mut next = rx.recv().await;
            while let Some(mut call) = next {
                *next_id += 1;
                call.sent = true;
                let framed = frame(*next_id, &call.request, &mut out);
                // Before it is written: its reply finds it.
                lock().insert(*next_id, call);
                framed?;
                next = if out.len() < WRITE_BYTES { rx.try_recv().ok() } else { None };
            }
        }
    };
    let replies = async {
        loop {
            let (id, reply) = read_frame::<Reply>(&mut read).await?;
            if let Some(call) = lock().remove(&id) {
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
}
