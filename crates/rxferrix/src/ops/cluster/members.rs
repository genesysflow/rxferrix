//! Servers join and leave while the others go on: what is asked for ([`Request`]), and what the primary does about it, one
//! thing after another ([`keep`]). What is to become of a server is in the list itself, so that the next primary goes
//! on where one ends.
//!
//! A new one (`serve --join`) asks to be one of the servers before it has anything ([`join`]). It is *joining* from then
//! on: it gets a copy and follows, while nothing waits for it. Once it is as far as the others, and enough of them are
//! there, it is a member. One that is to go gives its orgs to others, then stops being the primary if it is that, and is
//! then taken off the list. When that is settled it knows, and stops.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_rustls::TlsStream;

use super::list::{Part, ServerList};
use super::votes::{Ballot, Role, Standing};
use super::{Cluster, Kept, Options, lock, read, write};
use crate::auth::keyfile::KeyIds;
use crate::ops::follow::link::{Backoff, Frames, Protocol, Timing, Tls};
use crate::ops::follow::{self, WrongKey};
use crate::ops::key::online::{self, Own, Step};
use crate::runtime::App;

/// This many commits behind, a server has nearly everything: the rest comes while it is waited for.
pub(crate) const NEAR: u64 = 1000;
/// Fewer than this can't do without one of them.
pub(crate) const FEWEST: usize = 3;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Request {
    List,
    /// A server with nothing yet wants to be one of them.
    Join {
        name: String,
        address: String,
        id: String,
        build: String,
    },
    Remove {
        name: String,
    },
    /// It isn't to go any more.
    Keep {
        name: String,
    },
    /// Of the server that is asked, whether it is the primary or not, and so are the next two: which keys it has.
    Key,
    /// Change its key file (`crate::ops::key::online`). There is no request for a key, or to make one: whoever has the
    /// old one could ask.
    KeyStep {
        step: Step,
        from: KeyIds,
    },
    /// Start again, with the keys that are in the file.
    KeyRestart,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Reply {
    /// Ask the primary: there it is, as far as is known here.
    Elsewhere(Option<String>),
    Servers(Vec<Status>),
    /// As a server that is joining, or (if it votes in this list) one that has lost its disk.
    Joined {
        primary: String,
        term: u64,
        list: ServerList,
    },
    /// To one that wants to join: with that id it was one of them, and was removed. Another id is another server.
    Removed,
    /// To one that wants to join, without a primary: they begin anew with the server that says this, it is one of them, and
    /// its vote may be needed.
    Begins(ServerList),
    Key(Own),
    Done,
    Refused(String),
}

/// One of the servers, as the primary knows it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Status {
    pub(crate) name: String,
    pub(crate) address: String,
    pub(crate) part: Part,
    pub(crate) primary: bool,
    pub(crate) connected: bool,
    /// By how many commits; `None`: it doesn't follow at the moment.
    pub(crate) behind: Option<u64>,
    /// What there is to wait for before it joins or leaves.
    pub(crate) waits: Option<String>,
    /// Which keys it goes by, if it is connected.
    pub(crate) key: Option<KeyIds>,
}

/// Why a server that was removed doesn't start.
pub(super) fn removed(name: &str) -> String {
    format!(
        "`{name}` was removed from the servers, and its data is no longer kept up to date. To have a server here again, \
         start it with an empty --dir (with the others' auth_secret.key) and --join"
    )
}

// ---------------------------------------------------------------------------------------------------------------------
// Asking
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn ask_one(tls: &Tls, address: &str, request: &Request) -> crate::Result<Reply> {
    // (The primary answers once a majority has what is asked for.)
    let timing = Timing { silence: Duration::from_secs(20), ..Timing::default() };
    let stream = tls.connect(address, Protocol::Servers, timing).await?;
    follow::session(stream, timing, async |mut read, tx| {
        follow::send(&tx, request).await?;
        read.next_json().await
    })
    .await
}

/// Ask the primary, which one of the servers at `addresses` knows.
pub(crate) async fn ask(tls: &Tls, addresses: &[String], request: &Request) -> crate::Result<Reply> {
    let mut why = anyhow::anyhow!("no server to ask");
    for address in addresses {
        let mut address = address.clone();
        // (Which one is the primary may change meanwhile.)
        for _ in 0..3 {
            match ask_one(tls, &address, request).await {
                Ok(Reply::Elsewhere(Some(primary))) => address = primary,
                Ok(Reply::Elsewhere(None)) => {
                    why = anyhow::anyhow!("the servers have no primary at the moment");
                    break;
                }
                Ok(reply) => return Ok(reply),
                Err(e) if e.is::<WrongKey>() => return Err(e),
                Err(e) => {
                    why = e.context(format!("asking {address}"));
                    break;
                }
            }
        }
    }
    Err(why)
}

/// For a command: with the key in `dir`, by which the servers know each other, ask those at `at`, or that the data
/// directory knows of.
pub(crate) async fn ask_from(dir: &Path, at: &[String], request: &Request) -> crate::Result<Reply> {
    let secret = dir.join(crate::auth::tokens::SECRET_FILE);
    anyhow::ensure!(secret.exists(), "{} is needed: the servers answer only who has it", secret.display());
    let tls = Tls::new(&crate::auth::tokens::Keys::load_or_create(dir)?.follow_keys())?;
    let mut addresses = at.to_vec();
    if addresses.is_empty() {
        let list = read(dir)?.and_then(|kept| kept.list);
        let list = list.with_context(|| {
            format!("{} isn't the data directory of one of several servers: say where one is with --at", dir.display())
        })?;
        addresses.extend(list.servers.into_iter().map(|s| s.address));
    }
    ask(&tls, &addresses, request).await
}

/// Before a server started with `--join` takes part: be one of the servers, unless it is already.
pub(crate) async fn join(dir: &Path, options: &Options) -> crate::Result<()> {
    if options.join.is_empty() {
        return Ok(());
    }
    let mut kept = match read(dir)? {
        Some(kept) if kept.list.is_some() || kept.ballot.is_some() || kept.removed => return Ok(()),
        Some(kept) => kept,
        None => {
            let copy = dir.join(follow::MARKER).exists();
            anyhow::ensure!(
                copy || !dir.join("data.db").exists(),
                "{} holds a database that isn't a copy of the others': it would be replaced. Use another --dir",
                dir.display()
            );
            let kept = Kept::new(false);
            // (Should the answer not arrive, it asks again as the same one.)
            write(dir, &kept)?;
            kept
        }
    };
    let tls = Tls::new(&crate::auth::tokens::Keys::load_or_create(dir)?.follow_keys())?;
    let mut backoff = Backoff::default();
    loop {
        let request = Request::Join {
            name: options.name.clone(),
            address: options.address.clone(),
            id: kept.id.clone(),
            build: follow::build().into(),
        };
        match ask(&tls, &options.join, &request).await {
            Ok(Reply::Joined { primary, term, list }) => {
                // One that votes in it may have done so, and forgotten: it asks the others what they know.
                let ballot = Ballot { term, vote: Some(primary), standing: Standing::Lost };
                kept.ballot = (!list.votes(&options.name)).then_some(ballot);
                tracing::info!(servers = list.names(), "one of the servers now: it votes once it has everything");
                kept.list = Some(list);
                return write(dir, &kept);
            }
            // (As if it had been started with this list: it asks the others what they know, and votes for that one.)
            Ok(Reply::Begins(list)) => {
                tracing::info!(servers = list.names(), "one of the servers, which begin anew");
                kept.list = Some(list);
                return write(dir, &kept);
            }
            // (It had lost its disk, asked, and was removed before it heard the answer.)
            Ok(Reply::Removed) => {
                kept = Kept::new(false);
                write(dir, &kept)?;
            }
            Ok(Reply::Refused(why)) => anyhow::bail!("the other servers don't take this one: {why}"),
            Ok(other) => anyhow::bail!("an answer to something else: {other:?}"),
            Err(e) if e.is::<WrongKey>() => return Err(e),
            Err(e) => tracing::warn!("not one of the servers yet, asking again: {e:#}"),
        }
        tokio::time::sleep(backoff.next()).await;
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Answering
// ---------------------------------------------------------------------------------------------------------------------

async fn answer(read: Frames, tx: mpsc::Sender<Vec<u8>>, reply: &Reply) -> crate::Result<()> {
    follow::send(&tx, reply).await?;
    follow::read_out(read, tx).await
}

/// Of a server that isn't the primary.
pub(super) async fn elsewhere(cluster: &Cluster, stream: TlsStream<TcpStream>) -> crate::Result<()> {
    follow::session(stream, Timing::default(), async |mut read, tx| {
        let request: Request = read.next_json().await?;
        if let Request::Key | Request::KeyStep { .. } | Request::KeyRestart = request {
            return answer(read, tx, &cluster.about_key(&request)?).await;
        }
        if let Request::Join { name, .. } = &request
            && let Some(list) = cluster.begins_with(name)
        {
            return answer(read, tx, &Reply::Begins(list)).await;
        }
        let known = matches!(cluster.view.borrow().role, Role::Following(_));
        let primary = if known { Some(cluster.primary().await.0) } else { None };
        answer(read, tx, &Reply::Elsewhere(primary)).await
    })
    .await
}

/// As the primary of `term`.
pub(crate) async fn serve(
    app: &App,
    cluster: &Arc<Cluster>,
    term: u64,
    stream: TlsStream<TcpStream>,
) -> crate::Result<()> {
    follow::session(stream, Timing::default(), async |mut read, tx| {
        let request: Request = read.next_json().await?;
        let reply = reply_to(app, cluster, term, request).await?;
        answer(read, tx, &reply).await
    })
    .await
}

async fn reply_to(app: &App, cluster: &Arc<Cluster>, term: u64, request: Request) -> crate::Result<Reply> {
    let reply = match request {
        Request::List => Ok(Reply::Servers(cluster.status())),
        Request::Join { name, address, id, build } => add(app, cluster, term, name, address, id, build).await,
        Request::Remove { name } => remove(app, cluster, term, name).await,
        Request::Keep { name } => stay(app, cluster, term, name).await,
        Request::Key | Request::KeyStep { .. } | Request::KeyRestart => cluster.about_key(&request),
    };
    reply.or_else(|e| match e.downcast::<Refused>() {
        Ok(Refused(why)) => Ok(Reply::Refused(why)),
        Err(e) => Err(e),
    })
}

/// What the app of a primary knows of the servers that elected it, for as long as it is the primary.
#[derive(Clone)]
pub(crate) struct Leads {
    pub(super) cluster: std::sync::Weak<Cluster>,
    pub(super) term: u64,
}

impl Leads {
    pub(crate) fn cluster(&self) -> Option<Arc<Cluster>> {
        self.cluster.upgrade()
    }

    /// For an administrator, on the primary. An error may pass: another server is becoming the primary.
    pub(crate) async fn ask(&self, app: &App, request: Request) -> crate::Result<Reply> {
        let cluster = self.cluster.upgrade().context("the server stops")?;
        reply_to(app, &cluster, self.term, request).await
    }
}

/// Whoever asked is told why not.
#[derive(Debug)]
struct Refused(String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

fn refuse<T>(why: impl Into<String>) -> crate::Result<T> {
    Err(Refused(why.into()).into())
}

async fn add(
    app: &App,
    cluster: &Arc<Cluster>,
    term: u64,
    name: String,
    address: String,
    id: String,
    build: String,
) -> crate::Result<Reply> {
    if build != follow::build() {
        return refuse(format!(
            "it runs another version of the app ({build}, and the primary {}): start it with the same one",
            follow::build()
        ));
    }
    if !crate::orgs::valid_name(&name) || name == crate::orgs::servers::PRIMARY {
        return refuse(format!("`{name}` can't be the name of a server"));
    }
    if cluster.list().has_removed(&id) {
        return Ok(Reply::Removed);
    }
    let there = cluster.caller(&name).is_some_and(|caller| caller != id) || name == cluster.options.name;
    let list = cluster.change(app, term, move |list| {
        let Some(known) = list.get(&name) else { return Ok(Some(list.joined_by(&name, &address, &id))) };
        if known.id.as_ref() != Some(&id) && there {
            return refuse(format!(
                "there is a server called `{name}`, and it runs: give this one another --server-name"
            ));
        }
        let same = known.id.as_ref() == Some(&id) && known.address == address;
        // (If it is a member: another disk, and all else as it was.)
        Ok((!same).then(|| {
            list.with(&name, |known| {
                known.id = Some(id);
                known.address = address;
            })
        }))
    });
    Ok(Reply::Joined { primary: cluster.options.name.clone(), term, list: list.await? })
}

fn unknown<T>(list: &ServerList, name: &str) -> crate::Result<T> {
    let all: Vec<&str> = list.servers.iter().map(|s| s.name.as_str()).collect();
    refuse(format!("there is no server `{name}`, only {}", all.join(", ")))
}

async fn remove(app: &App, cluster: &Arc<Cluster>, term: u64, name: String) -> crate::Result<Reply> {
    let change = move |list: &ServerList| {
        let part = match list.get(&name) {
            Some(server) => server.part,
            None if list.removed.iter().any(|r| r.name == name) => return Ok(None),
            None => return unknown(list, &name),
        };
        let stay = list.servers.iter().filter(|s| s.part == Part::Member && s.name != name).count();
        match part {
            Part::Joining => Ok(Some(list.without(&name))),
            Part::Leaving => Ok(None),
            Part::Member if stay < FEWEST => refuse(format!(
                "without `{name}` there would be {stay} (one that is still joining doesn't count), and it takes {FEWEST} \
                 to go on when one is gone: add another one first (serve --join)"
            )),
            Part::Member => Ok(Some(list.with(&name, |s| s.part = Part::Leaving))),
        }
    };
    cluster.change(app, term, change).await?;
    Ok(Reply::Done)
}

async fn stay(app: &App, cluster: &Arc<Cluster>, term: u64, name: String) -> crate::Result<Reply> {
    let stays = name.clone();
    let change = move |list: &ServerList| match list.get(&name).map(|s| s.part) {
        None => unknown(list, &name),
        Some(Part::Leaving) => Ok(Some(list.with(&name, |s| s.part = Part::Member))),
        Some(_) => Ok(None),
    };
    cluster.change(app, term, change).await?;
    if app.org_registry().is_some() {
        crate::orgs::servers::set_draining(app, &stays, false).await?;
    }
    Ok(Reply::Done)
}

impl Cluster {
    /// The answer about this server's own key.
    pub(crate) fn about_key(&self, request: &Request) -> crate::Result<Reply> {
        let restarts = super::serve::can_start_again();
        match request {
            Request::Key => Ok(Reply::Key(online::own(&self.dir, &self.key, restarts)?)),
            Request::KeyStep { step, from } => {
                let taken = online::take(&self.dir, &self.key, *step, from);
                Ok(taken.map_or_else(|e| Reply::Refused(format!("{e:#}")), |()| Reply::Done))
            }
            Request::KeyRestart if !restarts => Ok(Reply::Refused("it can't start again by itself".into())),
            Request::KeyRestart if online::own(&self.dir, &self.key, restarts)?.is_in_use() => {
                Ok(Reply::Refused("it goes by the keys in its file already".into()))
            }
            Request::KeyRestart => {
                tracing::warn!("asked to start again, with the keys in the file");
                let Some(cluster) = self.myself.upgrade() else { return Ok(Reply::Done) };
                // (Whoever asked gets an answer first.)
                self.runtime.spawn(async move {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    cluster.again.send_replace(true);
                });
                Ok(Reply::Done)
            }
            _ => anyhow::bail!("not about a key"),
        }
    }

    /// A person chose this server to begin with, it isn't the primary yet, and `name` is one of those that vote on that.
    fn begins_with(&self, name: &str) -> Option<ServerList> {
        let state = lock(&self.state);
        let chosen = state.node.ballot().is_some_and(|b| matches!(b.standing, Standing::Chosen { .. }));
        let list = state.node.list();
        (chosen && state.node.role() == Role::Waiting && list.votes(name)).then(|| list.clone())
    }

    /// Which data directory is connected as the server `name`.
    fn caller(&self, name: &str) -> Option<String> {
        lock(&self.state).callers.get(name).map(|caller| caller.id.clone())
    }

    fn status(&self) -> Vec<Status> {
        let state = lock(&self.state);
        let latest = state.leading.as_ref().map_or(0, |leading| leading.gate.latest());
        let waits = lock(&self.waits);
        let status = |s: &super::list::ListedServer| {
            let primary = s.name == self.options.name;
            let acked = state.leading.as_ref().and_then(|leading| leading.acked.get(&s.name));
            Status {
                name: s.name.clone(),
                address: s.address.clone(),
                part: s.part,
                primary,
                connected: primary || state.callers.contains_key(&s.name),
                behind: if primary { Some(0) } else { acked.map(|ts| latest.saturating_sub(*ts)) },
                waits: waits.get(&s.name).cloned(),
                key: match primary {
                    true => Some(self.key.clone()),
                    false => state.callers.get(&s.name).map(|caller| caller.key.clone()),
                },
            }
        };
        state.node.list().servers.iter().map(status).collect()
    }

    /// Whether writes go on at once when the servers are these: a majority of them is there, with nearly everything.
    fn works(&self, list: &ServerList) -> bool {
        let state = lock(&self.state);
        let Some(leading) = &state.leading else { return false };
        let latest = leading.gate.latest();
        let near = |name: &str| {
            let there = state.callers.contains_key(name);
            there && leading.acked.get(name).is_some_and(|ts| ts + NEAR >= latest)
        };
        list.quorum(|name| name == self.options.name || near(name))
    }

    fn waits(&self, name: &str, what: String) {
        if lock(&self.waits).insert(name.to_string(), what.clone()).as_ref() != Some(&what) {
            tracing::info!(server = name, "waiting: {what}");
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// What the primary does about it
// ---------------------------------------------------------------------------------------------------------------------

/// As the primary of `term`: have servers join that have everything, and those leave that are to go. Never ends.
pub(crate) async fn keep(app: &App, cluster: &Arc<Cluster>, term: u64) {
    let since = Instant::now();
    let every = (cluster.options.after / 5).clamp(Duration::from_millis(50), Duration::from_secs(1));
    loop {
        tokio::time::sleep(every).await;
        if let Err(e) = next(app, cluster, term, since).await
            && !e.is::<crate::error::Unconfirmed>()
        {
            tracing::warn!("a server is to join, or to leave: {e:#}");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

/// The next thing to do, if there is one.
async fn next(app: &App, cluster: &Arc<Cluster>, term: u64, since: Instant) -> crate::Result<()> {
    let list = cluster.list();
    lock(&cluster.waits).retain(|name, _| list.get(name).is_some_and(|s| s.part != Part::Member));
    if list.get(&cluster.options.name).is_none() {
        // It was the only one that had that commit, and now others have it too.
        if cluster.works(&list) {
            cluster.is_removed()?;
            cluster.resign();
        }
        return Ok(());
    }
    // Where a server says it is, and which directory it has.
    let says: Vec<_> = {
        let state = lock(&cluster.state);
        let me = (cluster.options.name.clone(), state.kept.id.clone(), cluster.options.address.clone());
        let others = state.callers.iter().map(|(name, c)| (name.clone(), c.id.clone(), c.address.clone()));
        std::iter::once(me).chain(others).collect()
    };
    if list.telling(&says).is_some() {
        cluster.change(app, term, move |list| Ok(list.telling(&says))).await?;
        return Ok(());
    }
    for server in list.servers.iter().filter(|s| s.part == Part::Joining) {
        let name = server.name.clone();
        let next = list.with(&name, |s| s.part = Part::Member);
        let behind = cluster.status().into_iter().find(|s| s.name == name).and_then(|s| s.behind);
        match behind {
            None => {
                let there = cluster.caller(&name).is_some();
                cluster.waits(&name, if there { "it gets its copy" } else { "it isn't there" }.into());
            }
            Some(behind) if behind > NEAR => cluster.waits(&name, "it doesn't have everything yet".into()),
            Some(_) if !cluster.works(&next) => {
                cluster.waits(&name, "too few of the other servers are there, with everything".into());
            }
            Some(_) => {
                let member = move |list: &ServerList| {
                    let joining = list.get(&name).is_some_and(|s| s.part == Part::Joining);
                    Ok(joining.then(|| list.with(&name, |s| s.part = Part::Member)))
                };
                cluster.change(app, term, member).await?;
                return Ok(());
            }
        }
    }
    for server in list.servers.iter().filter(|s| s.part == Part::Leaving) {
        let name = server.name.clone();
        if app.org_registry().is_some() {
            let left = crate::orgs::servers::set_draining(app, &name, true).await?;
            if left > 0 {
                let there = name == cluster.options.name || cluster.caller(&name).is_some();
                cluster.waits(
                    &name,
                    match there {
                        true => format!("organizations that have yet to move to another server: {left}"),
                        false => format!("it isn't there, and has organizations ({left}): start it, for them to move"),
                    },
                );
                continue;
            }
            let copies = crate::orgs::servers::copies_on(app, &name).await?;
            // (Those of one that is gone are made again without it.)
            if copies > 0 && (name == cluster.options.name || cluster.caller(&name).is_some()) {
                cluster.waits(
                    &name,
                    format!("copies of organizations that have yet to be made on another server: {copies}"),
                );
                continue;
            }
        }
        if !cluster.works(&list.without(&name)) {
            cluster.waits(&name, "too few of the other servers are there, with everything".into());
            continue;
        }
        if name == cluster.options.name {
            // (Not again and again, should none of the others take over.)
            if since.elapsed() > cluster.options.after * 3 {
                tracing::info!("this server is to go: another one is to be the primary");
                cluster.resign();
            }
            return Ok(());
        }
        let gone = name.clone();
        let without = move |list: &ServerList| Ok(list.is_leaving(&name).then(|| list.without(&name)));
        cluster.change(app, term, without).await?;
        tracing::info!(server = gone, "a server was removed");
        return Ok(());
    }
    if app.org_registry().is_some() {
        let there = list.servers.iter().map(|s| s.name.clone()).collect();
        crate::orgs::servers::forget_others(app, there).await?;
    }
    Ok(())
}
