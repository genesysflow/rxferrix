//! Which orgs to move ([`super::moving`]), decided on the primary every few seconds.
//!
//! In this order, each at most [`AT_ONCE`] at a time to and from a server:
//!
//! 1. Off a server that is drained.
//! 2. To a server of the org's group ([`super::Orgs::set_group`]), if it is on one of another.
//! 3. Off a server that has more than its most (`serve --server-max-orgs`).
//! 4. With [`super::OrgsConfig::failover`]: off the primary, which isn't covered.
//! 5. With [`super::OrgsConfig::balance`]: off a busy server, to one of the same group that is much less so. One org at
//!    a time, the one that evens the two out best; then nothing for [`Balance::settle`], until the servers' loads show
//!    what it did. An org that has moved stays for [`Balance::rest`].
//!
//! An org is only sent to a server that has been heard of lately and runs the same version of the app. With none that
//! fits, it stays where it is.

use std::collections::HashMap;
use std::time::Duration;

use super::servers::{self, OrgServer, PRIMARY, SILENT_MS};
use super::{Org, Registry};
use crate::prelude::*;
use crate::runtime::App;

/// Moves to, and from, one server at once.
const AT_ONCE: usize = super::moving::FETCHES;
/// How long an org that couldn't be moved is left alone.
const AFTER_FAILURE_MS: f64 = 60_000.0;
/// The same if its server is drained: someone waits for that.
const DRAINED_AFTER_FAILURE_MS: f64 = 10_000.0;
/// How many orgs that have to go are read per server.
const READ: usize = 64;

/// When to move orgs because of how busy the servers are ([`super::OrgsConfig::balance`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Balance {
    /// A server is relieved once this part of its processors is in use. Default: 0.7.
    pub busy: f64,
    /// And only if another uses this much less. Default: 0.2.
    pub gap: f64,
    /// Between two such moves. Default: 1 minute.
    pub settle: Duration,
    /// An org that has moved isn't moved for this reason again for so long. Default: 10 minutes.
    pub rest: Duration,
}

impl Default for Balance {
    fn default() -> Self {
        Balance { busy: 0.7, gap: 0.2, settle: Duration::from_secs(60), rest: Duration::from_secs(600) }
    }
}

/// What there is to decide by.
#[derive(Default)]
struct State {
    servers: Vec<Server>,
    /// Moves under way: from, to.
    moving: Vec<(String, String)>,
    /// Orgs have copies ([`super::failover`]), but not those of the primary: it gets one only if no other server can.
    copies: bool,
}

struct Server {
    is: OrgServer,
    /// How many orgs it has.
    orgs: usize,
    /// Those of them that may have to go: of other groups, and of a server that is drained or has too many, any.
    may_go: Vec<Org>,
    /// Those that keep it busiest, and how busy.
    busiest: Vec<(Org, f64)>,
}

#[derive(Debug, PartialEq)]
struct Move {
    org: String,
    from: String,
    to: String,
    why: &'static str,
}

struct Plan<'a> {
    state: &'a State,
    now: f64,
    /// Per server: moves away and here, of those under way and those planned.
    out: HashMap<&'a str, usize>,
    into: HashMap<&'a str, usize>,
    moves: Vec<Move>,
}

impl<'a> Plan<'a> {
    fn new(state: &'a State, now: f64) -> Plan<'a> {
        let mut plan = Plan { state, now, out: HashMap::new(), into: HashMap::new(), moves: Vec::new() };
        for (from, to) in &state.moving {
            *plan.out.entry(from).or_default() += 1;
            *plan.into.entry(to).or_default() += 1;
        }
        plan
    }

    fn there(&self, s: &Server) -> bool {
        self.now - s.is.seen <= SILENT_MS
    }

    fn count(of: &HashMap<&str, usize>, s: &Server) -> usize {
        of.get(s.is.name.as_str()).copied().unwrap_or(0)
    }

    /// The least busy server of `group` that can take an org of `from`. Rather not the one that has its copy: it would need
    /// another first.
    fn target(&self, from: &Server, group: &str, copy: Option<&str>) -> Option<&'a Server> {
        let fits = |s: &&Server| {
            s.is.name != from.is.name
                && s.is.group == group
                && s.is.is_open()
                && self.there(s)
                && s.is.build == from.is.build
                && Self::count(&self.into, s) < AT_ONCE
                && s.is.max_orgs.is_none_or(|max| s.orgs + Self::count(&self.into, s) < max as usize)
        };
        // (With several at once, they go to different ones.)
        let busy = |s: &Server| s.is.cpu + 0.05 * Self::count(&self.into, s) as f64;
        let last = |s: &Server| (self.state.copies && s.is.name == PRIMARY, copy == Some(s.is.name.as_str()));
        self.state.servers.iter().filter(fits).min_by(|a, b| last(a).cmp(&last(b)).then(busy(a).total_cmp(&busy(b))))
    }

    fn may_move(&self, org: &Org, from: &Server) -> bool {
        let rests = if from.is.draining { DRAINED_AFTER_FAILURE_MS } else { AFTER_FAILURE_MS };
        !org.deleted
            && org.moving_to.is_none()
            && org.move_failed_at.is_none_or(|at| self.now - at >= rests)
            && !self.moves.iter().any(|m| m.org == org.name)
    }

    fn add(&mut self, org: &Org, from: &'a Server, to: &'a Server, why: &'static str) {
        *self.out.entry(&from.is.name).or_default() += 1;
        *self.into.entry(&to.is.name).or_default() += 1;
        self.moves.push(Move { org: org.name.clone(), from: from.is.name.clone(), to: to.is.name.clone(), why });
    }

    /// Orgs that have to go, whatever the load.
    fn misplaced(&mut self) {
        for from in &self.state.servers {
            if !self.there(from) {
                continue;
            }
            let mut over = from.is.max_orgs.map_or(0, |max| from.orgs.saturating_sub(max as usize));
            over = over.saturating_sub(Self::count(&self.out, from));
            for org in &from.may_go {
                if Self::count(&self.out, from) >= AT_ONCE {
                    break;
                }
                let why = if from.is.draining {
                    "its server is drained"
                } else if org.group != from.is.group {
                    "its group"
                } else if over > 0 && !org.pinned {
                    "its server has too many"
                } else if self.state.copies && from.is.name == PRIMARY && !org.pinned {
                    "the primary's orgs have no copy"
                } else {
                    continue;
                };
                if self.may_move(org, from)
                    && let Some(to) = self.target(from, &org.group, org.standby.as_deref())
                {
                    over = over.saturating_sub(1);
                    self.add(org, from, to, why);
                }
            }
        }
    }

    /// The org to move for the sake of the load, if any.
    fn even_out(&mut self, balance: &Balance) -> bool {
        let mut busy: Vec<&Server> =
            self.state.servers.iter().filter(|s| self.there(s) && !s.is.draining && s.is.cpu >= balance.busy).collect();
        busy.sort_by(|a, b| b.is.cpu.total_cmp(&a.is.cpu));
        for from in busy {
            let Some(to) = self.target(from, &from.is.group, None).filter(|_| Self::count(&self.out, from) == 0) else {
                continue;
            };
            if self.state.copies && to.is.name == PRIMARY {
                continue;
            }
            let gap = from.is.cpu - to.is.cpu;
            if gap < balance.gap {
                continue;
            }
            // Half the gap would even them out; more than all of it would only swap them. One that hardly matters isn't
            // worth its pause.
            let best = from
                .busiest
                .iter()
                .filter(|(org, load)| {
                    *load < 0.9 * gap
                        && *load >= 0.05 * gap
                        && !org.pinned
                        && org.group == from.is.group
                        && self.may_move(org, from)
                        && org.moved_at.is_none_or(|at| self.now - at >= balance.rest.as_secs_f64() * 1000.0)
                })
                .min_by(|a, b| (a.1 - gap / 2.0).abs().total_cmp(&(b.1 - gap / 2.0).abs()));
            if let Some((org, _)) = best {
                self.add(org, from, to, "its server is busy");
                return true;
            }
        }
        false
    }
}

/// Decides, for as long as this server is the primary.
#[derive(Default)]
pub(super) struct Balancer {
    /// When the last move for the sake of the load was begun.
    evened_at: Option<f64>,
}

impl Balancer {
    fn plan(&mut self, state: &State, balance: Option<&Balance>, now: f64) -> Vec<Move> {
        let mut plan = Plan::new(state, now);
        plan.misplaced();
        if let Some(balance) = balance
            && plan.moves.is_empty()
            && state.moving.is_empty()
            && self.evened_at.is_none_or(|at| now - at >= balance.settle.as_secs_f64() * 1000.0)
            && plan.even_out(balance)
        {
            self.evened_at = Some(now);
        }
        plan.moves
    }

    /// Look at the servers, and begin the moves there have to be.
    pub(super) async fn round(&mut self, registry: &Registry, main: &App) -> crate::Result<()> {
        let now = main.db().clock().now_ms();
        let copies = registry.config.failover.is_some();
        let Some(state) = read(main, now, copies).await? else { return Ok(()) };
        // The server that an org was to move to is gone.
        for (org, to) in state.1 {
            tracing::warn!(org, to, "nothing is heard of the server that this org was to move to");
            servers::book(main).gave_up(&org, &to, format!("nothing was heard of `{to}` any more")).await?;
        }
        for Move { org, from, to, why } in self.plan(&state.0, registry.config.balance.as_ref(), now) {
            tracing::info!(org, from, to, why, "moving an org");
            let begun = main.write(|db| async move { servers::start_move(&db, &org, &to, false, now).await }).await;
            if let Err(e) = begun {
                tracing::debug!("not moving it: {e:#}");
            }
        }
        Ok(())
    }
}

/// The servers, and the moves to one that is gone (org, server). `None`: there aren't several.
async fn read(main: &App, now: f64, copies: bool) -> crate::Result<Option<(State, Vec<(String, String)>)>> {
    main.read(|db| async move {
        let all = db.query::<OrgServer>().collect().await?;
        if all.len() < 2 {
            return Ok(None);
        }
        let mut state = State { copies, ..Default::default() };
        let mut lost = Vec::new();
        let there = |name: &str| all.iter().any(|s| s.name == name && now - s.seen <= SILENT_MS);
        let moving = db.query::<Org>().with_index(Org::by_moving_to, |q| q.gt(Org::moving_to, None));
        for org in moving.collect().await? {
            let Some(to) = org.moving_to.clone() else { continue };
            // (A while after it began: the row of a server that has just started may be old.)
            if !there(&to) && org.move_started.is_none_or(|at| now - at > SILENT_MS) {
                lost.push((org.name.clone(), to));
            } else {
                state.moving.push((org.server.clone(), to));
            }
        }
        for s in &all {
            let name = s.name.clone();
            let on = || {
                let name = name.clone();
                db.query::<Org>().with_index(Org::by_server_group, move |q| q.eq(Org::server, name))
            };
            let orgs = on().count().await? as usize;
            let mut may_go: Vec<Doc<Org>> = Vec::new();
            if s.draining || (copies && s.name == PRIMARY) || s.max_orgs.is_some_and(|max| orgs > max as usize) {
                may_go = on().take(READ).await?;
            } else {
                let (n, g) = (name.clone(), s.group.clone());
                let before = db.query::<Org>();
                let before = before.with_index(Org::by_server_group, move |q| q.eq(Org::server, n).lt(Org::group, g));
                may_go.extend(before.take(READ).await?);
                let (n, g) = (name.clone(), s.group.clone());
                let after = db.query::<Org>();
                let after = after.with_index(Org::by_server_group, move |q| q.eq(Org::server, n).gt(Org::group, g));
                may_go.extend(after.take(READ).await?);
            }
            let mut busiest = Vec::new();
            for load in &s.busiest {
                if let Some(org) = super::row(&db, &load.name).await?.filter(|org| org.server == s.name) {
                    busiest.push((org.value, load.load));
                }
            }
            let may_go = may_go.into_iter().map(|org| org.value).collect();
            state.servers.push(Server { is: s.value.clone(), orgs, may_go, busiest });
        }
        Ok(Some((state, lost)))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orgs::servers::DEFAULT_GROUP;

    fn org(name: &str, server: &str) -> Org {
        Org {
            name: name.into(),
            dir: format!("{name}.0"),
            used: true,
            open: true,
            next_wake: None,
            deleted: false,
            server: server.into(),
            epoch: 1,
            group: DEFAULT_GROUP.into(),
            pinned: false,
            moving_to: None,
            move_started: None,
            moved_at: None,
            move_error: None,
            move_failed_at: None,
            standby: None,
            in_sync: false,
            next_standby: None,
            sync_turn: 0,
            from_standby: false,
        }
    }

    fn server(name: &str, cpu: f64, orgs: Vec<Org>) -> Server {
        let is = OrgServer {
            name: name.into(),
            server_id: name.into(),
            address: None,
            group: DEFAULT_GROUP.into(),
            max_orgs: None,
            build: "1".into(),
            draining: false,
            joining: false,
            seen: 0.0,
            cpu,
            open: 0,
            busiest: Vec::new(),
        };
        Server { is, orgs: orgs.len(), may_go: orgs, busiest: Vec::new() }
    }

    fn plan(state: &State) -> Vec<(String, String)> {
        let moves = Balancer::default().plan(state, None, 0.0);
        moves.into_iter().map(|m| (m.org, m.to)).collect()
    }

    #[test]
    fn orgs_go_where_they_belong() {
        let orgs = |n: usize, on: &str| (0..n).map(|i| org(&format!("o{i}"), on)).collect::<Vec<_>>();
        let mut state = State {
            servers: vec![server("a", 0.5, orgs(9, "a")), server("b", 0.2, vec![]), server("c", 0.3, vec![])],
            ..Default::default()
        };
        assert_eq!(plan(&state), [], "all is well");
        // Drained: a few at a time, not all to one server, and none while as many are on their way.
        state.servers[0].is.draining = true;
        let moves = plan(&state);
        assert_eq!(moves.len(), AT_ONCE);
        assert!(moves.iter().any(|m| m.1 == "b") && moves.iter().any(|m| m.1 == "c"), "{moves:?}");
        state.moving = vec![("a".into(), "b".into()); AT_ONCE];
        assert_eq!(plan(&state), []);
        state.moving.clear();
        // Nowhere to go: gone, another build, full, also drained.
        state.servers[1].is.seen = -SILENT_MS - 1.0;
        state.servers[2].is.build = "2".into();
        assert_eq!(plan(&state), []);
        state.servers[2].is.build = "1".into();
        state.servers[2].is.max_orgs = Some(2);
        assert_eq!(plan(&state).len(), 2, "as many as there is room for");
        state.servers[2].is.draining = true;
        assert_eq!(plan(&state), []);
        state.servers[2].is.draining = false;
        state.servers[2].is.joining = true;
        assert_eq!(plan(&state), []);

        // A group of its own, also for one that was put on its server by hand.
        let mut quiet = server("quiet", 0.0, vec![]);
        quiet.is.group = "quiet".into();
        let mut paying = org("paying", "a");
        paying.group = "quiet".into();
        let mut state = State { servers: vec![server("a", 0.1, vec![paying]), quiet], ..Default::default() };
        assert_eq!(plan(&state), [("paying".to_string(), "quiet".to_string())]);
        // Not again right after it failed.
        state.servers[0].may_go[0].move_failed_at = Some(-1000.0);
        assert_eq!(plan(&state), []);
        state.servers[0].may_go[0].move_failed_at = Some(-20_000.0);
        assert_eq!(plan(&state), []);
        state.servers[0].is.draining = true;
        assert_eq!(plan(&state).len(), 1);

        // Too many: the rest goes, but for those that were put there.
        let mut state =
            State { servers: vec![server("a", 0.1, orgs(5, "a")), server("b", 0.9, vec![])], ..Default::default() };
        state.servers[0].is.max_orgs = Some(3);
        state.servers[0].may_go[0].pinned = true;
        assert_eq!(plan(&state).into_iter().map(|m| m.0).collect::<Vec<_>>(), ["o1", "o2"]);

        // With copies: off the primary, but for what was put there, and there only when nothing else is left.
        let mut state = State {
            servers: vec![server(PRIMARY, 0.1, orgs(3, PRIMARY)), server("b", 0.9, vec![])],
            ..Default::default()
        };
        state.servers[0].may_go[0].pinned = true;
        assert_eq!(plan(&state), []);
        state.copies = true;
        assert_eq!(plan(&state).into_iter().map(|m| m.0).collect::<Vec<_>>(), ["o1", "o2"]);
        state.servers[0].may_go.clear();
        state.servers[1].busiest = vec![(org("busy", "b"), 0.3)];
        assert!(Balancer::default().plan(&state, Some(&Balance::default()), 0.0).is_empty(), "not for the load");
        state.servers[1].is.draining = true;
        state.servers[1].may_go = orgs(1, "b");
        assert_eq!(plan(&state), [("o0".to_string(), PRIMARY.to_string())]);
    }

    /// Servers whose load is their orgs', reported late, with the balancer at work for a day: it spreads the load, and
    /// comes to rest.
    #[test]
    fn the_load_is_spread_and_then_left_alone() {
        for seed in 0..20u64 {
            let mut random = {
                let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
                move || {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    (x % 1000) as f64 / 1000.0
                }
            };
            // All on the first of four servers, which can't keep up; the loads as skewed as they are.
            let mut orgs: Vec<(Org, f64)> =
                (0..60).map(|i| (org(&format!("o{i}"), "s0"), 0.002 + 0.2 * random().powi(4))).collect();
            let total: f64 = orgs.iter().map(|(_, load)| load).sum();
            let scale = (2.4 / total).min(1.5);
            orgs.iter_mut().for_each(|(_, load)| *load = (*load * scale).min(0.5));
            let (balance, mut balancer) = (Balance::default(), Balancer::default());
            let mut seen = [0.0; 4];
            let mut moves = Vec::new();
            for step in 0..(24 * 3600 / 5) {
                let now = step as f64 * 5000.0;
                let load = |s: usize| {
                    orgs.iter().filter(|(o, _)| o.server == format!("s{s}")).map(|(_, l)| l).sum::<f64>().min(1.0)
                };
                for (s, seen) in seen.iter_mut().enumerate() {
                    *seen += (load(s) * (0.95 + 0.1 * random()) - *seen) * 0.25;
                }
                let servers = (0..4).map(|s| {
                    let name = format!("s{s}");
                    let on: Vec<_> = orgs.iter().filter(|(o, _)| o.server == name).collect();
                    let mut busiest: Vec<(Org, f64)> = on.iter().map(|(o, l)| (o.clone(), *l)).collect();
                    busiest.sort_by(|a, b| b.1.total_cmp(&a.1));
                    busiest.truncate(20);
                    let mut server = server(&name, seen[s], on.iter().map(|(o, _)| o.clone()).collect());
                    (server.is.seen, server.busiest) = (now, busiest);
                    server
                });
                let state = State { servers: servers.collect(), ..Default::default() };
                for m in balancer.plan(&state, Some(&balance), now) {
                    let org = &mut orgs.iter_mut().find(|(o, _)| o.name == m.org).unwrap().0;
                    (org.server, org.moved_at) = (m.to, Some(now));
                    moves.push(now);
                }
            }
            let most = seen.iter().copied().fold(0.0, f64::max);
            let least = seen.iter().copied().fold(1.0, f64::min);
            assert!(most < balance.busy + 0.05 || most - least < balance.gap + 0.1, "seed {seed}: {seen:?}");
            assert!(moves.len() <= 60, "seed {seed}: {} moves", moves.len());
            let late = moves.iter().filter(|at| **at > 6.0 * 3600.0 * 1000.0).count();
            assert_eq!(late, 0, "seed {seed}: still moving after hours: {} in all, now {seen:?}", moves.len());
        }
    }
}
