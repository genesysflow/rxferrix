//! Several servers, each with some of the orgs.
//!
//! **Who is there.** The *primary* has the main database. The others follow it (`crate::ops::follow`): each has a copy
//! of the main database, from which it checks sign-ins and access, and orgs of its own, which it alone reads and
//! writes. A server says every few seconds that it is there and how busy it is ([`OrgServer`]).
//!
//! **One owner.** An org's row names the server that has it. Whoever wants to open the org's database asks the main
//! database first ([`claim`]): one transaction, which checks the name and counts [`super::Org::epoch`] up. An org
//! changes hands in one too ([`arrived`]), which goes through only while the epoch is what it was when the old server
//! sealed the database. So of an old server that opens the org again, after a move that seemed to have failed, and a
//! new one that takes it over, exactly one gets it, whatever messages were lost and whoever was restarted.
//!
//! A server that is cut off from the primary goes on with the orgs it has open, and opens no others. Orgs of a server
//! that is gone stay with it until it is back, unless another has a copy with every write ([`super::failover`]).

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use serde::{Deserialize, Serialize};

use super::{Org, keep, row, valid_name};
use crate::db::query::MutationDb;
use crate::ops::follow::Role;
use crate::prelude::*;
use crate::runtime::App;

/// The primary's name.
pub const PRIMARY: &str = "main";
/// The group of servers and orgs that aren't in another.
pub const DEFAULT_GROUP: &str = "default";
/// A server that hasn't been heard of for this long gets no orgs.
pub(super) const SILENT_MS: f64 = 30_000.0;

/// What this server is among those that share the orgs ([`crate::AppOptions::next_server`]).
#[derive(Debug, Clone)]
pub struct ServerOptions {
    /// Its name; [`PRIMARY`] for the primary.
    pub name: String,
    /// Tells it from another server that was given the same name.
    pub id: String,
    /// Where the other servers reach it, `host:port`. The primary's is what they follow.
    pub address: Option<String>,
    /// Orgs are placed by group ([`super::Orgs::set_group`]).
    pub group: String,
    /// The most orgs it gets.
    pub max_orgs: Option<u32>,
    /// How often it says that it is there, and how busy.
    pub report_every: Duration,
    /// The name is this server's by a list that all have (`serve --servers`): another id than before is a new disk.
    pub listed: bool,
}

impl ServerOptions {
    pub fn new(name: impl Into<String>, id: impl Into<String>) -> ServerOptions {
        ServerOptions {
            name: name.into(),
            id: id.into(),
            address: None,
            group: DEFAULT_GROUP.into(),
            max_orgs: None,
            report_every: Duration::from_secs(5),
            listed: false,
        }
    }
}

/// The name of the server that runs with these options; empty for one that has no orgs of its own.
pub(crate) fn me(options: &crate::AppOptions) -> String {
    match (&options.org_server, options.role) {
        (Some(server), _) => server.name.clone(),
        (None, Role::Follower) => String::new(),
        (None, Role::Alone | Role::Primary) => PRIMARY.to_string(),
    }
}

/// The same as options; `None` if there are no others, or this one may have no orgs.
pub(super) fn mine(options: &crate::AppOptions) -> Option<ServerOptions> {
    match (&options.org_server, options.role) {
        (Some(server), _) => Some(server.clone()),
        (None, Role::Primary) => Some(ServerOptions::new(PRIMARY, PRIMARY)),
        (None, Role::Alone | Role::Follower) => None,
    }
}

impl ServerOptions {
    pub(super) fn report(&self, cpu: f64, open: u32, busiest: Vec<OrgLoad>) -> Report {
        Report {
            name: self.name.clone(),
            server_id: self.id.clone(),
            address: self.address.clone(),
            group: self.group.clone(),
            max_orgs: self.max_orgs,
            listed: self.listed,
            build: crate::ops::follow::build().to_string(),
            cpu,
            open,
            busiest,
        }
    }
}

/// How busy an org keeps its server: the part of all its processors it uses.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[ts(crate = "::rxferrix::__private::ts_rs")]
pub struct OrgLoad {
    pub name: String,
    pub load: f64,
}

/// A server that has orgs, or may get some (in the main database).
#[table(name = "_servers")]
#[index(by_name = [name])]
#[index(by_server_id = [server_id])]
pub struct OrgServer {
    pub name: String,
    // [`ServerOptions::id`].
    pub server_id: String,
    pub address: Option<String>,
    pub group: String,
    pub max_orgs: Option<u32>,
    // Orgs move only between servers of the same build.
    pub build: String,
    // Its orgs are moved elsewhere, and it gets no others.
    pub draining: bool,
    // It isn't a member yet of the servers that elect their primary: it gets no orgs, and no copies.
    pub joining: bool,
    // When it was last heard of (ms since the epoch, by the primary's clock).
    pub seen: f64,
    // The part of its processors in use, 0 to 1, averaged over about 20 seconds.
    pub cpu: f64,
    // Org databases open.
    pub open: u32,
    // Those that use the most of it.
    pub busiest: Vec<OrgLoad>,
}

/// What a server reports of itself ([`report`]).
#[derive(Debug, Clone, Serialize, Deserialize, ts_rs::TS)]
#[ts(crate = "::rxferrix::__private::ts_rs")]
pub struct Report {
    pub name: String,
    pub server_id: String,
    pub address: Option<String>,
    pub group: String,
    pub max_orgs: Option<u32>,
    pub listed: bool,
    pub build: String,
    pub cpu: f64,
    pub open: u32,
    pub busiest: Vec<OrgLoad>,
}

impl OrgServer {
    /// Whether orgs, and copies of them, may be given to it.
    pub(super) fn is_open(&self) -> bool {
        !self.draining && !self.joining
    }
}

pub(super) async fn server(db: &crate::QueryDb, name: &str) -> crate::Result<Option<Doc<OrgServer>>> {
    db.query::<OrgServer>().with_index(OrgServer::by_name, |q| q.eq(OrgServer::name, name.to_string())).first().await
}

async fn report_in(db: &MutationDb, r: Report, now: f64) -> crate::Result<()> {
    let of_id = db
        .query::<OrgServer>()
        .with_index(OrgServer::by_server_id, |q| q.eq(OrgServer::server_id, r.server_id.clone()));
    // (Under another name it would have none of its orgs, and take their directories for left-overs.)
    if let Some(before) = of_id.collect().await?.into_iter().find(|s| s.name != r.name) {
        let message = format!("this server is known as `{}`: start it with that name", before.name);
        return Err(UserError::new("server_renamed", message).into());
    }
    let known = server(db, &r.name).await?;
    let another = known.as_ref().is_some_and(|known| known.server_id != r.server_id);
    if another && r.listed {
        // It has nothing of what it had. The orgs it was the standby of get another copy, there or elsewhere; its own
        // go to where their copies are as they are opened (`super::Registry::open`), or say that their data is gone.
        no_standby(db, &r.name).await?;
    } else if another {
        let message = format!(
            "there is another server called `{}`: give this one a name of its own, or remove the other in the \
             dashboard if it is gone for good",
            r.name
        );
        return Err(UserError::new("server_name_taken", message).into());
    }
    let next = OrgServer {
        joining: r.listed && crate::ops::cluster::list::is_joining(db, &r.name).await?,
        // (Not one that was drained to be removed, and is back with another disk.)
        draining: !another && known.as_ref().is_some_and(|known| known.draining),
        name: r.name,
        server_id: r.server_id,
        address: r.address,
        group: r.group,
        max_orgs: r.max_orgs,
        build: r.build,
        seen: now,
        cpu: r.cpu,
        open: r.open,
        busiest: r.busiest,
    };
    match known {
        Some(known) => db.replace(known.id, next).await,
        None => db.insert(next).await.map(|_| ()),
    }
}

/// `name` is about to be opened by `server`: if it is that server's, its epoch goes up. The row as it is then; `None`
/// if there is no such org.
async fn claim_in(db: &MutationDb, name: &str, server: &str) -> crate::Result<Option<Org>> {
    let Some(org) = row(db, name).await?.filter(|org| !org.deleted) else { return Ok(None) };
    if org.server != server {
        return Ok(Some(org.value));
    }
    let claimed = Org { open: true, next_wake: None, epoch: org.epoch + 1, sync_turn: 0, ..org.value };
    db.replace(org.id, claimed.clone()).await?;
    Ok(Some(claimed))
}

/// The org's database is there.
async fn made_in(db: &MutationDb, name: &str, epoch: i64) -> crate::Result<()> {
    if let Some(org) = row(db, name).await?.filter(|org| org.epoch == epoch && !org.used) {
        db.replace(org.id, Org { used: true, ..org.value }).await?;
    }
    Ok(())
}

/// The server that claimed it at `epoch` has closed it.
async fn closed_in(db: &MutationDb, name: &str, epoch: i64, next_wake: Option<f64>) -> crate::Result<()> {
    if let Some(org) = row(db, name).await?.filter(|org| org.epoch == epoch && org.open) {
        db.replace(org.id, Org { open: false, next_wake, ..org.value }).await?;
    }
    Ok(())
}

/// `server` couldn't open it for its jobs: again at `at`.
async fn wake_later_in(db: &MutationDb, name: &str, server: &str, at: f64) -> crate::Result<()> {
    if let Some(org) = row(db, name).await?.filter(|org| org.server == server && !org.deleted) {
        db.replace(org.id, Org { open: false, next_wake: Some(at), ..org.value }).await?;
    }
    Ok(())
}

/// `to` has everything of the org up to where `epoch` ended. True: it has the org now. (Also if it asks again, the
/// answer having been lost.)
async fn arrived_in(db: &MutationDb, name: &str, to: &str, epoch: i64, now: f64) -> crate::Result<bool> {
    let Some(org) = row(db, name).await?.filter(|org| !org.deleted) else { return Ok(false) };
    if org.server == to {
        return Ok(org.epoch == epoch + 1);
    }
    if org.moving_to.as_deref() != Some(to) || org.epoch != epoch {
        return Ok(false);
    }
    // The copy goes on with the org: it is of the same history ([`super::moving::Part::End`]).
    let next = org.next_standby.clone().filter(|next| next != to);
    let (standby, next_standby, in_sync) = match org.standby.clone() {
        Some(standby) if standby != to => (Some(standby), next, org.in_sync),
        _ => (next, None, false),
    };
    let moved = Org {
        server: to.to_string(),
        moving_to: None,
        move_error: None,
        moved_at: Some(now),
        epoch: epoch + 1,
        open: true,
        standby,
        in_sync,
        next_standby,
        sync_turn: 0,
        from_standby: false,
        ..org.value
    };
    db.replace(org.id, moved).await?;
    Ok(true)
}

/// What the server that claimed the org at `epoch` says of its copies: that `standby` has everything, which is the
/// standby from then on if it was to be the next one, or that this server goes on without any. The later `turn` counts,
/// whatever arrives last. The row as it is then; `None`: it has the org no more.
async fn synced_in(
    db: &MutationDb,
    name: &str,
    epoch: i64,
    turn: i64,
    standby: Option<String>,
) -> crate::Result<Option<Org>> {
    let Some(org) = row(db, name).await?.filter(|org| !org.deleted && org.epoch == epoch) else { return Ok(None) };
    if org.sync_turn >= turn {
        return Ok(Some(org.value));
    }
    let org_id = org.id;
    let mut next = Org { sync_turn: turn, ..org.value };
    if standby.is_none() {
        next.in_sync = false;
        // (That one was to go.)
        next.standby = next.next_standby.take().or(next.standby);
    } else if standby == next.standby {
        next.in_sync = true;
    } else if standby == next.next_standby {
        (next.standby, next.next_standby, next.in_sync) = (standby, None, true);
    }
    db.replace(org_id, next.clone()).await?;
    Ok(Some(next))
}

/// The server of the org is gone, or lacks commits that its standby has: the org is the standby's. Only with a copy that
/// has everything, and while the org is where it was. Returns whose it is now.
pub(super) async fn fail_over_in(db: &MutationDb, name: &str, epoch: i64, now: f64) -> crate::Result<Option<String>> {
    let Some(org) = row(db, name).await?.filter(|org| org.epoch == epoch && org.in_sync) else { return Ok(None) };
    let Some(to) = org.standby.clone().filter(|to| *to != org.server) else { return Ok(None) };
    let next = Org {
        server: to.clone(),
        epoch: epoch + 1,
        // Opened at once: its clients are waiting, and when it has jobs isn't known.
        open: false,
        next_wake: Some(0.0),
        moving_to: None,
        moved_at: Some(now),
        // (Not where it was put.)
        pinned: false,
        standby: org.next_standby.clone().filter(|next| *next != to),
        in_sync: false,
        next_standby: None,
        sync_turn: 0,
        from_standby: true,
        ..org.value
    };
    db.replace(org.id, next).await?;
    Ok(Some(to))
}

/// The standby has put its copy in place.
async fn took_over_in(db: &MutationDb, name: &str, epoch: i64) -> crate::Result<()> {
    if let Some(org) = row(db, name).await?.filter(|org| org.epoch == epoch && org.from_standby) {
        db.replace(org.id, Org { from_standby: false, ..org.value }).await?;
    }
    Ok(())
}

/// `to` couldn't fetch the org.
async fn gave_up_in(db: &MutationDb, name: &str, to: &str, error: String, now: f64) -> crate::Result<()> {
    if let Some(org) = row(db, name).await?.filter(|org| org.moving_to.as_deref() == Some(to)) {
        db.replace(org.id, Org { moving_to: None, move_error: Some(error), move_failed_at: Some(now), ..org.value })
            .await?;
    }
    Ok(())
}

/// The files of a deleted org are gone.
async fn purged_in(db: &MutationDb, name: &str, remains: keep::OrgRemains) -> crate::Result<()> {
    if let Some(org) = row(db, name).await?.filter(|org| org.deleted && org.dir == remains.dir) {
        db.insert(remains).await?;
        db.delete(org.id).await?;
    }
    Ok(())
}

// The same for the other servers: they run on the primary.

#[internal_mutation]
#[doc(hidden)]
pub async fn report(ctx: &MutationCtx, report: Report) -> Result<()> {
    report_in(&ctx.db, report, ctx.now()).await
}

#[internal_action]
#[doc(hidden)]
pub async fn claim(ctx: &ActionCtx, name: String, server: String) -> Result<Option<Org>> {
    book(&ctx.app).claim(&name, &server).await
}

#[internal_mutation]
#[doc(hidden)]
pub async fn made(ctx: &MutationCtx, name: String, epoch: i64) -> Result<()> {
    made_in(&ctx.db, &name, epoch).await
}

#[internal_mutation]
#[doc(hidden)]
pub async fn closed(ctx: &MutationCtx, name: String, epoch: i64, next_wake: Option<f64>) -> Result<()> {
    closed_in(&ctx.db, &name, epoch, next_wake).await
}

#[internal_mutation]
#[doc(hidden)]
pub async fn wake_later(ctx: &MutationCtx, name: String, server: String, at: f64) -> Result<()> {
    wake_later_in(&ctx.db, &name, &server, at).await
}

#[internal_action]
#[doc(hidden)]
pub async fn arrived(ctx: &ActionCtx, name: String, to: String, epoch: i64) -> Result<bool> {
    book(&ctx.app).arrived(&name, &to, epoch).await
}

#[internal_action]
#[doc(hidden)]
pub async fn synced(
    ctx: &ActionCtx,
    name: String,
    epoch: i64,
    turn: i64,
    standby: Option<String>,
) -> Result<Option<Org>> {
    book(&ctx.app).synced(&name, epoch, turn, standby).await
}

#[internal_action]
#[doc(hidden)]
pub async fn fail_over(ctx: &ActionCtx, name: String, epoch: i64) -> Result<Option<String>> {
    book(&ctx.app).fail_over(&name, epoch).await
}

#[internal_mutation]
#[doc(hidden)]
pub async fn took_over(ctx: &MutationCtx, name: String, epoch: i64) -> Result<()> {
    took_over_in(&ctx.db, &name, epoch).await
}

#[internal_mutation]
#[doc(hidden)]
pub async fn gave_up(ctx: &MutationCtx, name: String, to: String, error: String) -> Result<()> {
    gave_up_in(&ctx.db, &name, &to, error, ctx.now()).await
}

#[internal_mutation]
#[doc(hidden)]
pub async fn purged(ctx: &MutationCtx, name: String, dir: String, deleted_at: f64, at: f64) -> Result<()> {
    purged_in(&ctx.db, &name, keep::OrgRemains { dir, deleted_at, at: Some(at) }).await
}

/// Of these directories, those whose orgs another server than `server` has. A mutation, so that the primary answers.
#[internal_mutation]
#[doc(hidden)]
pub async fn strays(ctx: &MutationCtx, dirs: Vec<String>, server: String) -> Result<Vec<String>> {
    let mut strays = Vec::new();
    for dir in dirs {
        let name = dir.split_once('.').map_or("", |(name, _)| name);
        let org = row(&ctx.db, name).await?.filter(|org| org.dir == dir);
        if org.is_some_and(|org| org.server != server) {
            strays.push(dir);
        }
    }
    Ok(strays)
}

/// Of these directories, those that hold no copy `server` is to keep for another. A mutation, as [`strays`].
#[internal_mutation]
#[doc(hidden)]
pub async fn unneeded(ctx: &MutationCtx, dirs: Vec<String>, server: String) -> Result<Vec<String>> {
    let mut unneeded = Vec::new();
    for dir in dirs {
        let name = dir.split_once('.').map_or("", |(name, _)| name);
        let org = row(&ctx.db, name).await?.filter(|org| org.dir == dir);
        let needed = org.is_some_and(|org| org.keeps_copy(&server) || (org.server == server && org.from_standby));
        if !needed {
            unneeded.push(dir);
        }
    }
    Ok(unneeded)
}

/// The main database's part of what this server does with its orgs: here on the primary, else sent to it.
pub(super) struct Book {
    main: App,
    away: bool,
}

pub(super) fn book(main: &App) -> Book {
    Book { main: main.clone(), away: main.options().role == Role::Follower }
}

impl Book {
    /// Whose an org is must outlive a power loss, also where other commits may not: two servers would have it.
    pub(super) async fn on_disk(&self) -> crate::Result<()> {
        if self.main.options().fsync_commits {
            return Ok(());
        }
        // (What a checkpoint has moved to the database file meanwhile, it has synced.)
        let wal = self.main.dir().join("data.db-wal");
        tokio::task::spawn_blocking(move || std::fs::File::open(wal)?.sync_all()).await?.context("syncing data.db-wal")
    }

    fn now(&self) -> f64 {
        self.main.db().clock().now_ms()
    }

    pub(super) async fn report(&self, r: Report) -> crate::Result<()> {
        if self.away {
            return self.main.mutation::<report>((r,)).await;
        }
        let now = self.now();
        self.main.write(|db| async move { report_in(&db, r, now).await }).await
    }

    pub(super) async fn claim(&self, name: &str, server: &str) -> crate::Result<Option<Org>> {
        let (name, server) = (name.to_string(), server.to_string());
        if self.away {
            return self.main.action::<claim>((name, server)).await;
        }
        let org = self.main.write(|db| async move { claim_in(&db, &name, &server).await }).await?;
        if org.as_ref().is_some_and(|org| org.moving_to.is_some()) {
            self.on_disk().await?;
        }
        Ok(org)
    }

    pub(super) async fn made(&self, name: &str, epoch: i64) -> crate::Result<()> {
        let name = name.to_string();
        if self.away {
            return self.main.mutation::<made>((name, epoch)).await;
        }
        self.main.write(|db| async move { made_in(&db, &name, epoch).await }).await
    }

    pub(super) async fn closed(&self, name: &str, epoch: i64, next_wake: Option<f64>) -> crate::Result<()> {
        let name = name.to_string();
        if self.away {
            return self.main.mutation::<closed>((name, epoch, next_wake)).await;
        }
        self.main.write(|db| async move { closed_in(&db, &name, epoch, next_wake).await }).await
    }

    pub(super) async fn wake_later(&self, name: &str, server: &str, at: f64) -> crate::Result<()> {
        let (name, server) = (name.to_string(), server.to_string());
        if self.away {
            return self.main.mutation::<wake_later>((name, server, at)).await;
        }
        self.main.write(|db| async move { wake_later_in(&db, &name, &server, at).await }).await
    }

    pub(super) async fn arrived(&self, name: &str, to: &str, epoch: i64) -> crate::Result<bool> {
        let (name, to, now) = (name.to_string(), to.to_string(), self.now());
        if self.away {
            return self.main.action::<arrived>((name, to, epoch)).await;
        }
        let arrived = self.main.write(|db| async move { arrived_in(&db, &name, &to, epoch, now).await }).await?;
        self.on_disk().await?;
        Ok(arrived)
    }

    /// [`synced_in`].
    pub(super) async fn synced(
        &self,
        name: &str,
        epoch: i64,
        turn: i64,
        standby: Option<String>,
    ) -> crate::Result<Option<Org>> {
        let name = name.to_string();
        if self.away {
            return self.main.action::<synced>((name, epoch, turn, standby)).await;
        }
        let org = self.main.write(|db| async move { synced_in(&db, &name, epoch, turn, standby).await }).await?;
        // Forgotten, that there is no copy with everything any more would lose what was written since.
        self.on_disk().await?;
        Ok(org)
    }

    /// [`fail_over_in`].
    pub(super) async fn fail_over(&self, name: &str, epoch: i64) -> crate::Result<Option<String>> {
        let (name, now) = (name.to_string(), self.now());
        if self.away {
            return self.main.action::<fail_over>((name, epoch)).await;
        }
        let to = self.main.write(|db| async move { fail_over_in(&db, &name, epoch, now).await }).await?;
        self.on_disk().await?;
        Ok(to)
    }

    pub(super) async fn took_over(&self, name: &str, epoch: i64) -> crate::Result<()> {
        let name = name.to_string();
        if self.away {
            return self.main.mutation::<took_over>((name, epoch)).await;
        }
        self.main.write(|db| async move { took_over_in(&db, &name, epoch).await }).await
    }

    pub(super) async fn unneeded(&self, dirs: Vec<String>, server: &str) -> crate::Result<Vec<String>> {
        self.main.mutation::<unneeded>((dirs, server.to_string())).await
    }

    pub(super) async fn gave_up(&self, name: &str, to: &str, error: String) -> crate::Result<()> {
        let (name, to, now) = (name.to_string(), to.to_string(), self.now());
        if self.away {
            return self.main.mutation::<gave_up>((name, to, error)).await;
        }
        self.main.write(|db| async move { gave_up_in(&db, &name, &to, error, now).await }).await
    }

    pub(super) async fn purged(&self, name: &str, remains: keep::OrgRemains) -> crate::Result<()> {
        let name = name.to_string();
        if self.away {
            let keep::OrgRemains { dir, deleted_at, at } = remains;
            return self.main.mutation::<purged>((name, dir, deleted_at, at.unwrap_or(deleted_at))).await;
        }
        self.main.write(|db| async move { purged_in(&db, &name, remains).await }).await
    }

    pub(super) async fn strays(&self, dirs: Vec<String>, server: &str) -> crate::Result<Vec<String>> {
        self.main.mutation::<strays>((dirs, server.to_string())).await
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Administrators
// ---------------------------------------------------------------------------------------------------------------------

/// A server in the dashboard's list.
#[derive(Debug, Clone, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
#[ts(crate = "::rxferrix::__private::ts_rs", rename_all = "camelCase")]
pub struct ServerSummary {
    pub name: String,
    pub group: String,
    pub address: Option<String>,
    pub max_orgs: Option<u32>,
    pub draining: bool,
    /// When it was last heard of (ms since the epoch).
    pub seen: f64,
    /// The part of its processors in use, 0 to 1.
    pub cpu: f64,
    /// Orgs it has, and how many of them are open.
    pub orgs: u32,
    pub open: u32,
    pub busiest: Vec<OrgLoad>,
}

/// The servers that share the orgs (administrators only); none while there is only one.
#[query]
pub async fn list_servers(ctx: &QueryCtx) -> Result<Vec<ServerSummary>> {
    ctx.auth.require_admin()?;
    let mut all = Vec::new();
    for s in ctx.db.query::<OrgServer>().collect().await? {
        let name = s.name.clone();
        let orgs = ctx.db.query::<Org>().with_index(Org::by_server, |q| q.eq(Org::server, name)).count().await?;
        let s = s.value;
        all.push(ServerSummary {
            name: s.name,
            group: s.group,
            address: s.address,
            max_orgs: s.max_orgs,
            draining: s.draining,
            seen: s.seen,
            cpu: s.cpu,
            orgs: orgs as u32,
            open: s.open,
            busiest: s.busiest,
        });
    }
    all.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(all)
}

/// Move the org `name` to the server `to`, while it goes on being used (administrators only). It is in that server's
/// group from then on, and stays there unless the server is drained: it isn't moved to spread the load.
#[mutation]
pub async fn move_to(ctx: &MutationCtx, name: String, to: String) -> Result<()> {
    ctx.auth.require_admin()?;
    start_move(&ctx.db, &name, &to, true, ctx.now()).await
}

/// Put the org `name` in the group `group` of servers ([`super::Orgs::set_group`]; administrators only).
#[mutation]
pub async fn set_group(ctx: &MutationCtx, name: String, group: Option<String>) -> Result<()> {
    ctx.auth.require_admin()?;
    group_in(&ctx.db, &name, group.as_deref()).await
}

/// Move every org off the server `name` and give it no others, or (`false`) let it have some again (administrators
/// only).
#[mutation]
pub async fn drain(ctx: &MutationCtx, name: String, on: bool) -> Result<()> {
    ctx.auth.require_admin()?;
    let Some(s) = server(&ctx.db, &name).await? else { return Err(no_server(&name)) };
    if !on && crate::ops::cluster::list::is_leaving(&ctx.db, &name).await? {
        let message = format!("`{name}` is leaving the servers: have it stay there first");
        return Err(UserError::new("server_leaving", message).into());
    }
    ctx.db.replace(s.id, OrgServer { draining: on, ..s.value }).await?;
    Ok(())
}

/// Forget the server `name`, which is gone for good (administrators only). Refused while it has orgs.
#[mutation]
pub async fn remove_server(ctx: &MutationCtx, name: String) -> Result<()> {
    ctx.auth.require_admin()?;
    let Some(s) = server(&ctx.db, &name).await? else { return Err(no_server(&name)) };
    let left = name.clone();
    if ctx.db.query::<Org>().with_index(Org::by_server, |q| q.eq(Org::server, left)).first().await?.is_some() {
        return Err(UserError::new("server_has_orgs", "This server still has organizations").into());
    }
    no_standby(&ctx.db, &name).await?;
    ctx.db.delete(s.id).await
}

/// Have the orgs of the server `name` moved to others, and give it no more, or let it have some again. How many it has, and
/// is getting.
pub(crate) async fn set_draining(main: &App, name: &str, on: bool) -> crate::Result<u64> {
    let of = name.to_string();
    let count = main.read(|db| async move {
        let differs = server(&db, &of).await?.is_some_and(|s| s.draining != on);
        let has = db.query::<Org>().with_index(Org::by_server, |q| q.eq(Org::server, of.clone())).count().await?;
        let gets = db.query::<Org>().with_index(Org::by_moving_to, |q| q.eq(Org::moving_to, Some(of))).count().await?;
        Ok((differs, has + gets))
    });
    let (differs, count) = count.await?;
    if differs {
        let of = name.to_string();
        let set = main.write(|db| async move {
            let Some(s) = server(&db, &of).await? else { return Ok(()) };
            db.replace(s.id, OrgServer { draining: on, ..s.value }).await
        });
        set.await?;
    }
    Ok(count)
}

/// Those that aren't `there`, among the servers that elect their primary, are gone for good, once they are silent and
/// have no orgs.
pub(crate) async fn forget_others(main: &App, there: std::collections::BTreeSet<String>) -> crate::Result<()> {
    let now = crate::db::wall_clock_ms();
    let gone = main.read(|db| async move {
        let mut gone = Vec::new();
        for s in db.query::<OrgServer>().collect().await? {
            let name = s.name.clone();
            if there.contains(&name) || name == PRIMARY || now - s.seen <= SILENT_MS {
                continue;
            }
            if db.query::<Org>().with_index(Org::by_server, |q| q.eq(Org::server, name)).first().await?.is_none() {
                gone.push(s.id);
            }
        }
        Ok(gone)
    });
    for id in gone.await? {
        let forget = main.write(|db| async move {
            let Some(s) = db.get(id).await? else { return Ok(()) };
            no_standby(&db, &s.name).await?;
            db.delete(id).await
        });
        forget.await?;
    }
    Ok(())
}

/// The server `name` has no copies any more.
async fn no_standby(db: &MutationDb, name: &str) -> crate::Result<()> {
    let kept = Some(name.to_string());
    for org in db.query::<Org>().with_index(Org::by_standby, |q| q.eq(Org::standby, kept)).collect().await? {
        let standby = org.next_standby.clone();
        db.replace(org.id, Org { standby, in_sync: false, next_standby: None, ..org.value }).await?;
    }
    forget_next(db, name).await
}

/// The server `name` isn't to keep copies instead of others.
async fn forget_next(db: &MutationDb, name: &str) -> crate::Result<()> {
    let next = Some(name.to_string());
    let of = db.query::<Org>().with_index(Org::by_next_standby, |q| q.eq(Org::next_standby, next));
    for org in of.collect().await? {
        db.replace(org.id, Org { next_standby: None, ..org.value }).await?;
    }
    Ok(())
}

/// [`forget_next`], if there is anything to forget.
pub(super) async fn no_next_standby(main: &App, name: &str) -> crate::Result<()> {
    let next = Some(name.to_string());
    let of = main.read(|db| async move {
        db.query::<Org>().with_index(Org::by_next_standby, |q| q.eq(Org::next_standby, next)).first().await
    });
    if of.await?.is_none() {
        return Ok(());
    }
    let name = name.to_string();
    main.write(|db| async move { forget_next(&db, &name).await }).await
}

/// How many orgs the server `name` keeps the only other copy of that has every write.
pub(crate) async fn copies_on(main: &App, name: &str) -> crate::Result<u64> {
    let name = Some(name.to_string());
    main.read(|db| async move {
        let of = db.query::<Org>().with_index(Org::by_standby, |q| q.eq(Org::standby, name));
        of.filter(|org| org.in_sync && !org.deleted).count().await
    })
    .await
}

/// How many copies the server `name` keeps, or is to.
pub(super) async fn copies_kept(db: &crate::QueryDb, name: &str) -> crate::Result<u64> {
    let name = Some(name.to_string());
    let of = db.query::<Org>().with_index(Org::by_standby, |q| q.eq(Org::standby, name.clone())).count().await?;
    let next = db.query::<Org>().with_index(Org::by_next_standby, |q| q.eq(Org::next_standby, name));
    Ok(of + next.count().await?)
}

/// Where another copy of `org` can go, which is about to move to the one it has.
async fn another_standby(db: &MutationDb, org: &Org, now: f64) -> crate::Result<Option<String>> {
    let all: Vec<OrgServer> = db.query::<OrgServer>().collect().await?.into_iter().map(|s| s.value).collect();
    let build = all.iter().find(|s| s.name == org.server).map(|s| s.build.clone());
    let mut best = None;
    for s in all {
        let taken = s.name == org.server || Some(&s.name) == org.standby.as_ref();
        if taken || !s.is_open() || now - s.seen > SILENT_MS || Some(&s.build) != build.as_ref() {
            continue;
        }
        let rank = (s.name == PRIMARY, s.group != org.group, copies_kept(db, &s.name).await?);
        if best.as_ref().is_none_or(|(least, _)| rank < *least) {
            best = Some((rank, s.name));
        }
    }
    Ok(best.map(|(_, name)| name))
}

fn no_server(name: &str) -> crate::Error {
    UserError::new("server_not_found", format!("There is no server `{name}`")).into()
}

/// Begin to move an org: from here on its new server fetches it (`super::moving`). One without a database just changes
/// hands.
pub(super) async fn start_move(db: &MutationDb, name: &str, to: &str, pin: bool, now: f64) -> crate::Result<()> {
    let Some(org) = row(db, name).await?.filter(|org| !org.deleted) else {
        return Err(super::Refusal::NotFound.into());
    };
    if org.server == to {
        return Err(UserError::new("already_there", "The organization is on this server").into());
    }
    if org.moving_to.is_some() {
        return Err(UserError::new("already_moving", "The organization is being moved").into());
    }
    let Some(target) = server(db, to).await? else { return Err(no_server(to)) };
    if now - target.seen > SILENT_MS {
        return Err(UserError::new("server_not_there", format!("Nothing has been heard of `{to}` for a while")).into());
    }
    let mut row = org.value;
    if pin {
        (row.pinned, row.group) = (true, target.value.group);
    }
    if row.in_sync && row.standby.as_deref() == Some(to) && row.next_standby.is_none() {
        row.next_standby = another_standby(db, &row, now).await?;
    }
    let next = if row.used || row.open {
        Org { moving_to: Some(to.to_string()), move_started: Some(now), move_error: None, ..row }
    } else {
        Org { server: to.to_string(), epoch: row.epoch + 1, move_error: None, ..row }
    };
    db.replace(org.id, next).await
}

/// The orgs that were on the only server are on the server `name`, which has their files: it was that one.
pub(crate) async fn adopt(main: &App, name: &str) -> crate::Result<()> {
    loop {
        let to = name.to_string();
        let left = main
            .write(|db| async move {
                let of = db.query::<Org>().with_index(Org::by_server, |q| q.eq(Org::server, PRIMARY.to_string()));
                let orgs = of.take(1000).await?;
                let left = !orgs.is_empty();
                for org in orgs {
                    db.replace(org.id, Org { server: to.clone(), ..org.value }).await?;
                }
                if !left && let Some(server) = server(&db, PRIMARY).await? {
                    db.delete(server.id).await?;
                }
                Ok(left)
            })
            .await?;
        if !left {
            return Ok(());
        }
    }
}

pub(super) async fn group_in(db: &MutationDb, name: &str, group: Option<&str>) -> crate::Result<()> {
    let group = group.unwrap_or(DEFAULT_GROUP);
    if !valid_name(group) {
        let message = "Use 1 to 63 lowercase letters, digits and dashes (not first or last)";
        return Err(UserError::new("invalid_group", message).into());
    }
    let Some(org) = row(db, name).await?.filter(|org| !org.deleted) else {
        return Err(super::Refusal::NotFound.into());
    };
    db.replace(org.id, Org { group: group.to_string(), pinned: false, move_failed_at: None, ..org.value }).await
}

/// The server for a new org: of two of the group, the one less busy. (Of two, since what the servers report is
/// seconds old: with the least busy of all, every org made meanwhile would go to the same.)
/// Without any, `me`, the one that has the main database.
pub(super) async fn choose(
    db: &MutationDb,
    name: &str,
    group: &str,
    now: f64,
    copies: bool,
    me: &str,
) -> crate::Result<String> {
    let mut fit = Vec::new();
    for s in db.query::<OrgServer>().collect().await? {
        if s.group != group || !s.is_open() || now - s.seen > SILENT_MS {
            continue;
        }
        if let Some(max) = s.max_orgs {
            let on = s.name.clone();
            let has = db.query::<Org>().with_index(Org::by_server, |q| q.eq(Org::server, on)).count().await?;
            if has >= u64::from(max) {
                continue;
            }
        }
        fit.push(s.value);
    }
    // (The primary's have no copy: `super::failover`.)
    if copies && fit.len() > 1 {
        fit.retain(|s| s.name != PRIMARY);
    }
    if fit.is_empty() {
        return Ok(me.to_string());
    }
    let hash = blake3::hash(name.as_bytes());
    let pick = |at: usize| u32::from_le_bytes(hash.as_bytes()[at..at + 4].try_into().expect("4 bytes")) as usize;
    let first = fit.swap_remove(pick(0) % fit.len());
    let second = (!fit.is_empty()).then(|| fit.swap_remove(pick(4) % fit.len()));
    Ok(match second {
        Some(second) if second.cpu < first.cpu => second.name,
        _ => first.name,
    })
}

// ---------------------------------------------------------------------------------------------------------------------
// How busy this server is
// ---------------------------------------------------------------------------------------------------------------------

/// How many of the busiest orgs a report names.
const BUSIEST: usize = 20;
/// How much the newest of the measurements counts: a report is about an average over the last four.
const NEWEST: f64 = 0.25;

/// Processor time this process has used, in seconds (Linux; elsewhere none is known, and nothing is balanced).
fn cpu_seconds() -> Option<f64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // After the command, which may hold spaces: state is the first field, user and system time the 12th and 13th.
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace().skip(11);
    let (user, system): (f64, f64) = (fields.next()?.parse().ok()?, fields.next()?.parse().ok()?);
    // (The unit is 1/100 s on every Linux that this runs on.)
    Some((user + system) / 100.0)
}

/// Turns the processor time of the process and the running time of each org's functions into loads.
#[derive(Default)]
pub(super) struct Meter {
    last: Option<(std::time::Instant, f64)>,
    cpu: Option<f64>,
    orgs: std::collections::HashMap<Arc<str>, f64>,
}

impl Meter {
    /// `busy`: how long functions of each open org have run since the last call (µs).
    pub(super) fn read(&mut self, busy: Vec<(Arc<str>, u64)>) -> (f64, Vec<OrgLoad>) {
        let Some(used) = cpu_seconds() else { return (0.0, Vec::new()) };
        let now = std::time::Instant::now();
        let Some((at, before)) = self.last.replace((now, used)) else { return (0.0, Vec::new()) };
        let seconds = now.duration_since(at).as_secs_f64().max(0.001);
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get()) as f64;
        let cpu = ((used - before) / seconds / cores).clamp(0.0, 1.0);
        let average = |old: Option<f64>, new: f64| old.map_or(new, |old| old + (new - old) * NEWEST);
        self.cpu = Some(average(self.cpu, cpu));
        let total = busy.iter().map(|(_, us)| *us as f64).sum::<f64>().max(1.0);
        let old = std::mem::take(&mut self.orgs);
        for (name, us) in busy {
            let load = average(old.get(&name).copied(), cpu * us as f64 / total);
            self.orgs.insert(name, load);
        }
        let mut busiest: Vec<OrgLoad> =
            self.orgs.iter().map(|(name, load)| OrgLoad { name: name.to_string(), load: *load }).collect();
        busiest.sort_by(|a, b| b.load.total_cmp(&a.load));
        busiest.truncate(BUSIEST);
        busiest.retain(|org| org.load > 0.001);
        (self.cpu.unwrap_or(0.0), busiest)
    }
}
