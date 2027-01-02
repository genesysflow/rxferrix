//! A server among several that elect their primary, from its start to its end ([`Server::run`]): it is one thing after
//! another, a *round* each. In a round the app is open as the primary's or as a follower's, on a runtime of its own, of
//! which nothing is left when the next one begins: the database is opened by one at a time, and replaced by none that is
//! open. A follower's round goes on when another server becomes the primary; it ends when this one does, or needs a new
//! copy.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use futures::future::BoxFuture;
use tokio::sync::watch;

use super::list::ServerList;
use super::votes::Role as Voted;
use super::{Cluster, Options};
use crate::ops::follow::{self, Elected, Feed, FeedOptions, FollowOptions, Incoming, NeedsCopy, Role};
use crate::ops::{WebOptions, tls};
use crate::runtime::{Api, App, AppOptions};

/// At the end of a round, clients whose request is under way get their answer.
const DRAIN: Duration = Duration::from_millis(100);
/// How long background tasks and running actions may take to end.
const SERVICES: Duration = Duration::from_secs(5);
/// After a copy that didn't come to its end, and between two copies.
const COPY_AGAIN: Duration = Duration::from_secs(5);

pub(crate) type StartHook = Box<dyn FnOnce(App) -> BoxFuture<'static, crate::Result<()>> + Send>;

pub(crate) struct Server {
    pub(crate) dir: PathBuf,
    pub(crate) cluster: Options,
    /// Where the other servers' connections come in.
    pub(crate) peers: SocketAddr,
    /// But for its role and what it is to the others.
    pub(crate) options: AppOptions,
    pub(crate) listen: tls::Listen,
    pub(crate) web: WebOptions,
    pub(crate) hsts: bool,
    /// Of an app with orgs: this server among those that have them, but for its id and address.
    pub(crate) org_server: Option<crate::orgs::servers::ServerOptions>,
    pub(crate) stale_after: Option<Duration>,
    pub(crate) feed: FeedOptions,
    pub(crate) migrate: bool,
    pub(crate) on_start: Vec<StartHook>,
    pub(crate) threads: Option<usize>,
}

/// Whether the process can take its own place ([`Ended::StartAgain`], [`Ended::Restarts`]). Not with a new version in place of the program it
/// runs, say.
pub(crate) fn can_start_again() -> bool {
    cfg!(unix) && std::env::current_exe().is_ok_and(|program| program.exists())
}

/// Why it came to an end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ended {
    Stopped,
    /// It isn't the primary any more, and its start hooks have run: they can't once more in this process.
    StartAgain,
    /// It was asked to, to have another key.
    Restarts,
    /// It isn't one of the servers any more.
    Removed,
}

enum Round {
    Stopped,
    Removed,
    Next,
    NeedsCopy,
    /// The database is another one, from a backup, with which the others are to go on.
    Restored,
}

/// How a round as the primary ends.
#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    /// Another server is the primary, or may be.
    Lost,
    Stopping,
    /// For a staged restore.
    Restoring,
}

/// The end of `app`, whose HTTP server takes no connections any more.
async fn close_orgs(app: &App, stopping: bool) {
    let closing = app.close_orgs();
    tokio::pin!(closing);
    if stopping {
        tokio::time::sleep(DRAIN).await;
        // First: the primary is told of each, through what ends with the app.
        if tokio::time::timeout(SERVICES, &mut closing).await.is_ok() {
            return app.begin_close();
        }
    }
    // There is no primary to tell, and there won't be one before this has ended. Nor will there be a word on whether
    // the last commits here count, which reading them waits for.
    app.db().gate().fail();
    app.begin_close();
    closing.await;
}

impl Server {
    /// Until `told` to stop. Blocks: not to be called on a runtime.
    pub(crate) fn run(mut self, told: watch::Receiver<bool>) -> crate::Result<Ended> {
        anyhow::ensure!(
            self.options.fsync_commits,
            "--servers: a server that says it has a commit must have it after a power loss too (no --fsync-commits=false)"
        );
        // For the votes: it lives as long as the server does, whatever the app does.
        let outer = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
        // By a person, or to start again.
        let (stop, mut stopped) = watch::channel(false);
        let stop = Arc::new(stop);
        let stops = |mut when: watch::Receiver<bool>| {
            let stop = stop.clone();
            outer.spawn(async move {
                if when.wait_for(|when| *when).await.is_ok() {
                    stop.send_replace(true);
                }
            });
        };
        stops(told.clone());
        let listener = outer.block_on(tokio::net::TcpListener::bind(self.peers));
        let listener = listener.with_context(|| format!("listening for other servers on {}", self.peers))?;
        let joined = outer.block_on(async {
            tokio::select! {
                joined = super::members::join(&self.dir, &self.cluster) => joined.map(|()| true),
                _ = stopped.wait_for(|s| *s) => Ok(false),
            }
        });
        if !joined? {
            return Ok(Ended::Stopped);
        }
        let cluster = outer.block_on(Cluster::start(&self.dir, self.cluster.clone(), listener))?;
        stops(cluster.again.subscribe());
        self.options.elects = true;
        if let Some(mut server) = self.org_server.take().filter(|_| self.options.orgs.is_some()) {
            server.name = self.cluster.name.clone();
            // (Not the id itself: administrators can read this one.)
            let id = blake3::hash(format!("server {}", cluster.id()).as_bytes()).to_hex();
            server.id = id[..16].to_string();
            server.listed = true;
            server.address = Some(self.cluster.address.clone());
            self.options.org_server = Some(server);
        }
        let had_hooks = !self.on_start.is_empty();
        let mut needs_copy = false;
        let mut resigns = true;
        let ended = loop {
            let runtime = crate::cli::serve_runtime(self.threads)?;
            let round = runtime.block_on(self.round(&cluster, needs_copy, &mut stopped));
            // Waits for its blocking tasks and drops all others: no connection to the database is left.
            tracing::debug!("a round has ended");
            drop(runtime);
            tracing::debug!("nothing is left of it");
            match round {
                Ok(Round::Stopped) => {
                    break Ok(if *cluster.again.borrow() && !*told.borrow() {
                        Ended::Restarts
                    } else {
                        Ended::Stopped
                    });
                }
                Ok(Round::Removed) => {
                    tracing::warn!("{}", super::members::removed(&self.cluster.name));
                    break Ok(Ended::Removed);
                }
                Ok(Round::Next) if had_hooks && self.on_start.is_empty() => break Ok(Ended::StartAgain),
                // (They don't look for another one before this one is back.)
                Ok(Round::Restored) if had_hooks && self.on_start.is_empty() => {
                    resigns = false;
                    break Ok(Ended::StartAgain);
                }
                Ok(Round::Restored) => {
                    needs_copy = false;
                    outer.block_on(async { cluster.choose() });
                }
                Ok(Round::Next) => needs_copy = false,
                Ok(Round::NeedsCopy) => needs_copy = true,
                Err(e) => break Err(e),
            }
        };
        // (Also after an error: the others need not wait to find out.)
        if resigns {
            cluster.resign();
        }
        outer.block_on(async {
            tokio::time::sleep(DRAIN).await;
            cluster.stop().await;
        });
        ended
    }

    async fn round(
        &mut self,
        cluster: &Arc<Cluster>,
        needs_copy: bool,
        stopped: &mut watch::Receiver<bool>,
    ) -> crate::Result<Round> {
        {
            let cluster = cluster.clone();
            tokio::task::spawn_blocking(move || cluster.look()).await??;
        }
        let mut view = cluster.view();
        let files = follow::files::place(&self.dir, &self.options);
        if let Some(files) = files.clone() {
            tokio::task::spawn_blocking(move || follow::files::tidy(&files)).await??;
        }
        let known = {
            // (systemd: a unit with `Type=notify` has a time limit for starting.)
            let status = "STATUS=waiting for a primary\nEXTEND_TIMEOUT_USEC=60000000";
            crate::ops::takeover::sd_notify(status);
            tokio::select! {
                known = view.wait_for(|view| view.role != Voted::Waiting) => known?.clone(),
                () = cluster.removed() => return Ok(Round::Removed),
                _ = stopped.wait_for(|s| *s) => return Ok(Round::Stopped),
            }
        };
        if known.role == Voted::Primary {
            return self.lead(cluster, known.term, stopped).await;
        }
        if needs_copy || !cluster.has_copy() || !self.dir.join("data.db").exists() {
            cluster.may_copy()?;
            let options = FollowOptions::elected(cluster.clone());
            crate::ops::takeover::sd_notify("STATUS=copying the database\nEXTEND_TIMEOUT_USEC=60000000");
            let copied = tokio::select! {
                copied = follow::copy_from_elected(&self.dir, files.as_deref(), &options, cluster) => copied,
                () = cluster.removed() => return Ok(Round::Removed),
                _ = stopped.wait_for(|s| *s) => return Ok(Round::Stopped),
            };
            if let Err(e) = copied {
                anyhow::ensure!(!e.is::<follow::WrongKey>(), e);
                tracing::warn!("no copy of the primary's database yet: {e:#}");
                return Ok(tokio::select! {
                    _ = tokio::time::sleep(COPY_AGAIN.min(cluster.options.after)) => {
                        if needs_copy { Round::NeedsCopy } else { Round::Next }
                    }
                    _ = stopped.wait_for(|s| *s) => Round::Stopped,
                });
            }
        }
        self.follow(cluster, stopped).await
    }

    async fn listen(&self, app: &App) -> crate::Result<tls::RunningServer> {
        let mut router = crate::ops::web::router(app.clone(), &self.web);
        if self.listen.is_tls() && self.hsts {
            router = tls::with_hsts(router);
        }
        let server = tls::start_with(router, &self.listen, Vec::new()).await?;
        let scheme = if server.https { "https" } else { "http" };
        tracing::info!("rxferrix listening on {scheme}://{} (data: {})", server.addr, self.dir.display());
        crate::ops::takeover::sd_notify(&format!("READY=1\nSTATUS=serving\nMAINPID={}", std::process::id()));
        Ok(server)
    }

    /// As the primary of `term`.
    async fn lead(
        &mut self,
        cluster: &Arc<Cluster>,
        term: u64,
        stopped: &mut watch::Receiver<bool>,
    ) -> crate::Result<Round> {
        let started = Instant::now();
        // (Kept until the end: whoever connects waits for the app.)
        let handed = cluster.serve();
        let begins = {
            let cluster = cluster.clone();
            tokio::task::spawn_blocking(move || cluster.begin(term)).await??
        };
        let mut options = self.options.clone();
        options.role = Role::Primary;
        // (An administrator may ask for it, whatever starts this process.)
        let asked = cluster.clone();
        let restart = crate::ops::RestartHandle::new(Some(0)).if_ok(move || asked.may_restore(1000));
        options.ops.restart = restart.clone();
        let app = App::open(&self.dir, options).await?;
        cluster.opened()?;
        let leads = super::members::Leads { cluster: Arc::downgrade(cluster), term };
        let _ = app.leads().set(leads);
        // What has committed so far no one has seen; from here on nobody will before a majority has it.
        let shut = |_: &rusqlite::Connection| {
            app.db().gate().shut(0);
            Ok(())
        };
        app.db().with_writer(shut).await?;
        let Some(settled) = cluster.lead(term, app.db().shared_gate()) else {
            return self.close(cluster, app, None, None, End::Lost).await;
        };
        let ready = watch::Sender::new(false);
        let elected = Elected { cluster: cluster.clone(), term, settled, ready: ready.subscribe() };
        let feed = Feed::serve_from(&app, self.peers, Incoming::Handed(handed), self.feed, Some(elected));
        let feed = feed.await?;
        let lost = async {
            let mut view = cluster.view();
            let _ = view.wait_for(|view| view.role != Voted::Primary || view.term != term).await;
        };
        tokio::pin!(lost);
        // Earlier commits, whose servers may all be gone, are settled by one of this term.
        let first = async {
            if begins {
                let begin = |list: &ServerList| Ok(Some(list.clone()));
                return cluster.change(&app, term, begin).await.map(|_| ());
            }
            app.db().commit_nothing().await.map(|_| ())
        };
        let confirmed = tokio::select! {
            first = first => match first {
                Ok(()) => true,
                Err(e) if e.is::<crate::error::Unconfirmed>() => false,
                Err(e) => return Err(e),
            },
            () = &mut lost => false,
            _ = stopped.wait_for(|s| *s) => return self.close(cluster, app, None, Some(feed), End::Stopping).await,
        };
        if !confirmed {
            return self.close(cluster, app, None, Some(feed), End::Lost).await;
        }
        let serving = async {
            crate::auth::warn_without_mailer(&app);
            crate::server::warn_without_socket_limit_per_ip(&app);
            if app.org_registry().is_some() {
                // Orgs from before there were several servers.
                let first = cluster.list().servers.first().map(|s| s.name.clone());
                crate::orgs::servers::adopt(&app, &first.unwrap_or_default()).await?;
            }
            let pending = if self.migrate { Vec::new() } else { app.complete_empty_migrations().await? };
            for hook in std::mem::take(&mut self.on_start) {
                hook(app.clone()).await.context("an on_start hook failed")?;
            }
            app.start_scheduler().await?;
            if self.migrate {
                crate::cli::migrate_in_background(&app);
            } else if !pending.is_empty() {
                tracing::warn!(
                    ?pending,
                    "migrations are waiting; run them with `serve --migrate`, `migrate` or the dashboard"
                );
            }
            let setup = match self.options.api {
                Api::Full => app.auth().create_setup_token(&app).await?,
                _ => None,
            };
            ready.send_replace(true);
            Ok::<_, crate::Error>(setup)
        };
        let setup = tokio::select! {
            served = serving => match served {
                Err(e) if e.is::<crate::error::Unconfirmed>() => {
                    return self.close(cluster, app, None, Some(feed), End::Lost).await;
                }
                served => served?,
            },
            () = &mut lost => return self.close(cluster, app, None, Some(feed), End::Lost).await,
            _ = stopped.wait_for(|s| *s) => return self.close(cluster, app, None, Some(feed), End::Stopping).await,
        };
        let server = self.listen(&app).await?;
        if let Some(token) = setup {
            let public_url = self.options.auth.public_url.as_deref().unwrap_or_default();
            let until = "until another server is the primary, which then prints its own";
            crate::cli::print_setup_link(public_url, &token, until);
        }
        tracing::info!(term, took = ?started.elapsed(), "serving as the primary");
        let end = tokio::select! {
            () = &mut lost => End::Lost,
            _ = stopped.wait_for(|s| *s) => End::Stopping,
            _ = restart.requested() => End::Restoring,
            () = super::members::keep(&app, cluster, term) => unreachable!("it never ends"),
        };
        let closed = self.close(cluster, app, Some(server), Some(feed), end).await?;
        if end != End::Restoring {
            return Ok(closed);
        }
        let may = matches!(closed, Round::Restored);
        let storage_dir = crate::ops::backup::local_storage_dir(&self.dir, &self.options.storage.backend);
        if may && cluster.restore(term, storage_dir).await? {
            tracing::warn!("a backup was restored: the other servers get copies of it");
            return Ok(Round::Restored);
        }
        tracing::error!("the staged restore wasn't applied: the servers go on with the database they have");
        // (Else this one would go on as the primary of a term that has begun already.)
        cluster.resign();
        Ok(Round::Next)
    }

    /// The end of a round as the primary. [`Round::Restored`]: the staged restore may be applied now.
    async fn close(
        &self,
        cluster: &Arc<Cluster>,
        app: App,
        server: Option<tls::RunningServer>,
        feed: Option<Feed>,
        end: End,
    ) -> crate::Result<Round> {
        let stopping = end != End::Lost;
        let mut next = if end == End::Stopping { Round::Stopped } else { Round::Next };
        match end {
            End::Lost => tracing::warn!("this server isn't the primary any more"),
            End::Stopping => {
                tracing::info!("shutting down");
                crate::ops::takeover::sd_notify("STOPPING=1");
            }
            End::Restoring => tracing::warn!("closing the database, to restore the staged backup"),
        }
        let closing = async {
            app.begin_drain();
            close_orgs(&app, stopping).await;
            crate::ops::backup::interrupt_snapshots();
        };
        match server {
            Some(server) => {
                let pauser = server.pauser();
                let closing = async {
                    pauser.close();
                    closing.await;
                };
                server.run_until_for(closing, cluster.options.after.min(tls::DRAIN_TIMEOUT)).await?;
            }
            None => closing.await,
        }
        let grace = if stopping { SERVICES } else { cluster.options.after.min(SERVICES) };
        tokio::join!(app.stop_tasks(grace), app.finish_running_actions(grace));
        let ts = app.db().seal().await?;
        if stopping {
            // The others get the last commits, so that whoever is elected next has them, and at once.
            let _ = tokio::time::timeout(cluster.options.after, app.db().write_log().wait_for(ts)).await;
            crate::ops::replicate::flush(&app, Duration::from_secs(15)).await;
            if end == End::Stopping {
                cluster.resign();
            } else {
                let until = Instant::now() + SERVICES;
                loop {
                    match cluster.may_restore(0) {
                        Ok(()) => next = Round::Restored,
                        Err(_) if Instant::now() < until => {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            continue;
                        }
                        Err(e) => tracing::error!("{e:#}"),
                    }
                    break;
                }
            }
        }
        if let Some(feed) = feed {
            feed.stop().await;
        }
        app.logs().flush().await?;
        tracing::info!(ts, "stopped being the primary");
        Ok(next)
    }

    /// As one of the others.
    async fn follow(&self, cluster: &Arc<Cluster>, stopped: &mut watch::Receiver<bool>) -> crate::Result<Round> {
        let handed = cluster.serve();
        let mut options = self.options.clone();
        options.role = Role::Follower;
        let app = App::open(&self.dir, options).await?;
        cluster.opened()?;
        let mut follow = FollowOptions::elected(cluster.clone());
        follow.stale_after = self.stale_after;
        let confirmed = watch::Sender::new(false);
        let mut confirms = confirmed.subscribe();
        let mut following = tokio::spawn(follow::follow_from(app.clone(), follow, Default::default(), confirmed));
        let elected = async {
            let mut view = cluster.view();
            let _ = view.wait_for(|view| view.role == Voted::Primary).await;
        };
        tokio::pin!(elected);
        let mut ended = None;
        let (mut stopping, mut removed) = (false, false);
        // Until then what is here may be commits that nobody else has.
        let ready = tokio::select! {
            r = confirms.wait_for(|c| *c) => r.is_ok(),
            r = &mut following => { ended = Some(r); false }
            () = &mut elected => false,
            () = cluster.removed() => { (stopping, removed) = (true, true); false }
            _ = stopped.wait_for(|s| *s) => { stopping = true; false }
        };
        if ready {
            crate::server::warn_without_socket_limit_per_ip(&app);
            let _peers = match app.org_registry() {
                Some(_) => {
                    let incoming = Incoming::Handed(handed);
                    Some(crate::orgs::proxy::Listener::serve_from(&app, self.peers, incoming)?)
                }
                None => None,
            };
            let server = self.listen(&app).await?;
            let pauser = server.pauser();
            let closing = async {
                tokio::select! {
                    _ = stopped.wait_for(|s| *s) => {
                        tracing::info!("shutting down");
                        crate::ops::takeover::sd_notify("STOPPING=1");
                        stopping = true;
                    }
                    () = &mut elected => {}
                    () = cluster.removed() => {
                        tracing::info!("this server isn't one of the servers any more");
                        crate::ops::takeover::sd_notify("STOPPING=1");
                        (stopping, removed) = (true, true);
                    }
                    r = &mut following => ended = Some(r),
                }
                app.begin_drain();
                pauser.close();
                close_orgs(&app, stopping).await;
            };
            let drain = cluster.options.after.min(tls::DRAIN_TIMEOUT);
            let serving = async {
                let served = server.run_until_for(closing, drain).await;
                // (It may have ended by itself.)
                app.begin_close();
                served
            };
            // The other servers' requests get as long to finish as those of this one's clients.
            let (served, ()) = tokio::join!(serving, crate::orgs::proxy::answered(&app, drain));
            served?;
        } else {
            app.db().gate().fail();
            app.begin_close();
        }
        tracing::debug!("no clients are left");
        let ended = match ended {
            Some(r) => r,
            None => following.await,
        };
        tracing::debug!("not following any more");
        app.logs().flush().await?;
        app.db().seal().await?;
        match ended? {
            _ if removed => Ok(Round::Removed),
            _ if stopping => Ok(Round::Stopped),
            Ok(()) => Ok(Round::Next),
            Err(e) if e.is::<NeedsCopy>() => {
                tracing::warn!("{e:#}");
                Ok(Round::NeedsCopy)
            }
            Err(e) => Err(e),
        }
    }
}
