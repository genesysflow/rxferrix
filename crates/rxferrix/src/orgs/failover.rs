//! Orgs whose server is gone go to the servers that keep copies of them ([`super::standby`]). Decided on the primary,
//! every second.
//!
//! - **Who keeps a copy.** Every org that has a database gets a standby, a server of the same version of the app that is
//!   there and isn't drained: not the primary if there is another, of its own group if it can be, and of those the one
//!   with the fewest copies. Another once nothing has been heard of it for [`GONE`], and if it is drained: then it
//!   goes on until the other has everything.
//! - **Who is gone.** A server that hasn't reported for [`Failover::after`]. Counted in looks of this server, not by
//!   clocks: one that was suspended, or has just started, takes nobody for gone before it has listened for that long.
//! - **What moves.** The orgs of such a server whose standby has every write, if that is there. The others stay
//!   down until their server is back: their copies lack writes that were answered.
//!
//! The primary isn't covered: while it is down, nothing is decided. So orgs on it get no standby, and are moved off it
//! ([`super::balance`]) while there is a member of their group.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use super::servers::{self, OrgServer, PRIMARY};
use super::{Org, Registry, row};
use crate::runtime::App;

/// The most time between two looks at the servers.
const LOOK: Duration = Duration::from_secs(1);
/// An org gets another standby once nothing has been heard of its own for this long.
const GONE: Duration = Duration::from_secs(30);
/// Orgs per transaction.
const BATCH: usize = 128;

/// When an org goes to its standby ([`super::OrgsConfig::failover`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Failover {
    /// After nothing has been heard of its server for this long. Default: 10 seconds. Too short a time loses nothing:
    /// it only has orgs change servers when theirs was just slow.
    pub after: Duration,
}

impl Default for Failover {
    fn default() -> Self {
        Failover { after: Duration::from_secs(10) }
    }
}

impl Failover {
    /// How often servers report for that.
    pub(super) fn report_every(&self) -> Duration {
        self.after / 4
    }

    fn look_every(&self) -> Duration {
        LOOK.min(self.after / 5)
    }
}

/// A server as this one has heard of it.
struct Heard {
    /// [`OrgServer::seen`] when it last changed, and how many looks ago that was.
    seen: f64,
    looks: u32,
    /// Its orgs without an up-to-date copy were reported.
    told: bool,
}

struct Watch {
    failover: Failover,
    heard: HashMap<String, Heard>,
    /// How many copies each server keeps; counted again when there is something to assign.
    copies: HashMap<String, usize>,
}

/// The background task, on the primary.
pub(super) async fn watch(registry: Arc<Registry>) {
    let Some(failover) = registry.config.failover else { return };
    let mut watch = Watch { failover, heard: HashMap::new(), copies: HashMap::new() };
    loop {
        tokio::time::sleep(failover.look_every()).await;
        let Ok(main) = registry.main() else { return };
        if registry.stopping.load(std::sync::atomic::Ordering::SeqCst) || main.is_draining() {
            return;
        }
        if let Err(e) = watch.round(&main).await {
            tracing::error!("looking after the orgs' copies: {e:#}");
        }
    }
}

impl Watch {
    fn silent(&self, server: &str) -> Duration {
        self.heard.get(server).map_or(Duration::MAX, |heard| self.failover.look_every() * heard.looks)
    }

    fn is_there(&self, server: &str) -> bool {
        self.silent(server) < self.failover.after
    }

    async fn round(&mut self, main: &App) -> crate::Result<()> {
        let servers = main
            .read(|db| async move {
                Ok(db.query::<OrgServer>().collect().await?.into_iter().map(|s| s.value).collect::<Vec<_>>())
            })
            .await?;
        self.heard.retain(|name, _| servers.iter().any(|s| s.name == *name));
        for s in &servers {
            let heard = self.heard.entry(s.name.clone()).or_insert(Heard { seen: s.seen, looks: 0, told: false });
            if heard.seen == s.seen {
                heard.looks = heard.looks.saturating_add(1);
            } else {
                *heard = Heard { seen: s.seen, looks: 0, told: false };
            }
        }
        let (there, lost): (Vec<&OrgServer>, _) = servers.iter().partition(|s| self.is_there(&s.name));
        for lost in lost.into_iter().filter(|s| s.name != PRIMARY) {
            // (Not to one that may be gone as well.)
            let fit = |s: &&&OrgServer| self.silent(&s.name) <= self.failover.after / 2;
            for to in there.iter().filter(fit) {
                self.fail_over(main, &lost.name, &to.name).await?;
            }
            self.tell(main, &lost.name).await?;
        }
        self.copies.clear();
        for s in servers.iter().filter(|s| s.draining || !self.is_there(&s.name)) {
            servers::no_next_standby(main, &s.name).await?;
        }
        for s in there.into_iter().filter(|s| s.name != PRIMARY) {
            self.assign(main, s, None, false, &servers).await?;
            // One that has every write stays until another has, unless it is gone.
            for standby in servers.iter().filter(|other| other.name != s.name) {
                let gone = self.silent(&standby.name) >= GONE.max(self.failover.after);
                if gone || standby.draining {
                    self.assign(main, s, Some(&standby.name), false, &servers).await?;
                }
                if standby.draining {
                    self.assign(main, s, Some(&standby.name), true, &servers).await?;
                }
            }
        }
        Ok(())
    }

    /// The orgs of `lost` whose copies are on `to` are that server's.
    async fn fail_over(&self, main: &App, lost: &str, to: &str) -> crate::Result<()> {
        let mut moved = 0;
        loop {
            let orgs = copies(main, lost, Some(to), true).await?;
            if orgs.is_empty() {
                break;
            }
            let now = main.db().clock().now_ms();
            let gone = main
                .write(|db| async move {
                    let mut gone = 0;
                    for org in &orgs {
                        gone += usize::from(servers::fail_over_in(&db, &org.name, org.epoch, now).await?.is_some());
                    }
                    Ok(gone)
                })
                .await?;
            servers::book(main).on_disk().await?;
            moved += gone;
            if gone == 0 {
                break;
            }
        }
        if moved > 0 {
            tracing::warn!(server = lost, to, orgs = moved, "a server is gone: its orgs went to their standby");
        }
        Ok(())
    }

    /// Say once which orgs stay down.
    async fn tell(&mut self, main: &App, lost: &str) -> crate::Result<()> {
        if self.heard.get(lost).is_none_or(|heard| heard.told) {
            return Ok(());
        }
        let name = lost.to_string();
        let left = main
            .read(|db| async move {
                let of = db.query::<Org>();
                let of = of.with_index(Org::by_copy, |q| q.eq(Org::server, name).eq(Org::used, true));
                Ok(of.take(1000).await?.len())
            })
            .await?;
        if left > 0 {
            tracing::error!(
                server = lost,
                orgs = left,
                "a server is gone, and orgs without an up-to-date copy with it"
            );
        }
        if let Some(heard) = self.heard.get_mut(lost) {
            heard.told = true;
        }
        Ok(())
    }

    /// Give the orgs of `of` that have the standby `standby` (or none) another, if there is one. If they are in sync with
    /// it, it is the next one.
    async fn assign(
        &mut self,
        main: &App,
        of: &OrgServer,
        standby: Option<&str>,
        in_sync: bool,
        servers: &[OrgServer],
    ) -> crate::Result<()> {
        let orgs = copies(main, &of.name, standby, in_sync).await?;
        if orgs.is_empty() {
            return Ok(());
        }
        if self.copies.is_empty() {
            for s in servers {
                let name = s.name.clone();
                let of = main.read(|db| async move { servers::copies_kept(&db, &name).await });
                self.copies.insert(s.name.clone(), of.await? as usize);
            }
        }
        let mut to = Vec::new();
        for org in orgs.into_iter().filter(|org| !in_sync || org.next_standby.is_none()) {
            let fits = |s: &&OrgServer| {
                s.name != of.name
                    && Some(s.name.as_str()) != standby
                    && s.build == of.build
                    && s.is_open()
                    && self.is_there(&s.name)
            };
            let by = |s: &&OrgServer| {
                (s.name == PRIMARY, s.group != of.group, self.copies.get(&s.name).copied().unwrap_or(0))
            };
            let Some(best) = servers.iter().filter(fits).min_by_key(by) else { return Ok(()) };
            *self.copies.entry(best.name.clone()).or_default() += 1;
            to.push((org, best.name.clone()));
        }
        if to.is_empty() {
            return Ok(());
        }
        main.write(|db| async move {
            for (was, to) in to {
                let Some(org) = row(&db, &was.name).await? else { continue };
                if org.epoch != was.epoch
                    || org.standby != was.standby
                    || org.in_sync != was.in_sync
                    || org.next_standby != was.next_standby
                    || org.server == to
                {
                    continue;
                }
                let next = match in_sync {
                    true => Org { next_standby: Some(to), ..org.value },
                    false => Org { standby: Some(to), in_sync: false, next_standby: None, ..org.value },
                };
                db.replace(org.id, next).await?;
            }
            Ok(())
        })
        .await?;
        // (Forgotten, the old standby could get the org without what was written since.)
        servers::book(main).on_disk().await
    }
}

/// The first of the orgs with a database that `server` has and `standby` keeps a copy of.
async fn copies(main: &App, server: &str, standby: Option<&str>, in_sync: bool) -> crate::Result<Vec<Org>> {
    let (server, standby) = (server.to_string(), standby.map(String::from));
    main.read(|db| async move {
        let of = db.query::<Org>().with_index(Org::by_copy, |q| {
            q.eq(Org::server, server).eq(Org::used, true).eq(Org::in_sync, in_sync).eq(Org::standby, standby)
        });
        Ok(of.take(BATCH).await?.into_iter().map(|org| org.value).collect())
    })
    .await
}
