//! Servers that crash, stand still, lose their disks and hear each other late, twice, in one direction or not at all,
//! with the time running at another speed on each: what was answered must stay. The same with one of the rules left out
//! must go wrong ([`Broken`]), or this proves nothing. When the clocks run nearly alike, what a primary may answer from
//! what it has must also be the latest.

use std::collections::BTreeMap;
use std::time::Duration;

use super::{Ballot, Last, Message, Node, Out, Role, Standing, settled};

/// A rule that is left out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Broken {
    No,
    /// A write is answered before a majority has it.
    AnsweredAtOnce,
    /// Votes for a server that lacks commits.
    AnyLog,
    /// A server takes commits of a primary after it voted in a later term.
    AppliedAfterVoting,
    /// Older commits count without one of the primary's own term.
    NoCommitOfItsTerm,
    /// A server that lost its disk votes, and counts, at once.
    HollowVotes,
    /// Whom a server voted for isn't on its disk.
    ForgetsVotes,
    /// A follower shows what it has before the primary says that a majority has it.
    ShownEarly,
    /// A primary counts on being the only one as soon as it is elected.
    LeaseFromTheStart,
    /// A primary answers reads as long as it doesn't know of another.
    NoLease,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Entry {
    term: u64,
    value: u64,
}

#[derive(Debug, Clone)]
enum Packet {
    Vote(Message),
    /// Go on after this commit. `n`: the connection.
    Hello {
        term: u64,
        n: u64,
        last: Last,
    },
    /// The answer to it: go on from here.
    Welcome {
        n: u64,
        settled: u64,
    },
    Entries {
        n: u64,
        from: u64,
        entries: Vec<Entry>,
        settled: u64,
    },
    Copy {
        n: u64,
        log: Vec<Entry>,
        settled: u64,
    },
    Ack {
        term: u64,
        n: u64,
        ts: u64,
    },
}

/// What survives a crash.
#[derive(Default, Clone)]
struct Disk {
    ballot: Option<Ballot>,
    log: Option<Vec<Entry>>,
}

/// The primary's side of a follower's connection.
struct Peer {
    n: u64,
    sent: u64,
    acked: u64,
}

struct Server {
    disk: Disk,
    node: Option<Node>,
    /// How fast its clock runs, and what it shows.
    pace: f64,
    clock: Duration,
    frozen_until: u64,
    /// As the primary: of which term, its first commit, and who follows.
    leads: Option<(u64, u64, BTreeMap<String, Peer>)>,
    /// As a follower: of which term and server, its connection, and until when that one counts as one.
    follows: Option<(u64, String, u64, u64)>,
    /// The connection that the primary has answered on: nothing comes before that.
    welcome: u64,
    /// Up to where it shows commits.
    shown: u64,
    /// When it last became the primary, by its clock.
    elected: Duration,
}

struct Sim {
    broken: Broken,
    /// The clocks run nearly alike.
    even: bool,
    names: Vec<String>,
    servers: Vec<Server>,
    /// By when they arrive.
    network: Vec<(u64, usize, usize, Packet)>,
    /// `[from][to]`: none of the votes, or of the commits, get through.
    cut: Vec<Vec<[bool; 2]>>,
    now: u64,
    random: u64,
    values: u64,
    /// What anyone was shown or answered, by ts.
    seen: BTreeMap<u64, Entry>,
    primaries: BTreeMap<u64, usize>,
    calm: bool,
    wipes: usize,
    /// How often a majority lost its disks at once.
    disasters: usize,
    /// Databases that a primary restored from a backup, and what was shown before one of them took the place of all.
    restored: Vec<Vec<Entry>>,
    /// The primary that is about to do it, of which term, and when it gives up: it makes no commits.
    restoring: Option<(usize, u64, u64)>,
    before: Vec<BTreeMap<u64, Entry>>,
    /// What strikes the new primary, and when.
    omen: Option<(u64, usize, u64)>,
}

const PACES: [f64; 5] = [0.3, 0.7, 1.0, 1.3, 2.0];
const EVEN: [f64; 5] = [0.96, 0.98, 1.0, 1.02, 1.04];

const STUCK: &str = "stuck";
const AFTER: Duration = Duration::from_millis(1000);

fn last(log: &Option<Vec<Entry>>) -> Last {
    let log = log.as_deref().unwrap_or_default();
    Last { term: log.last().map_or(0, |e| e.term), ts: log.len() as u64 }
}

impl Sim {
    fn new(servers: usize, seed: u64, broken: Broken, even: bool) -> Sim {
        let names: Vec<String> = (0..servers).map(|i| format!("s{i}")).collect();
        let mut sim = Sim {
            broken,
            even,
            servers: Vec::new(),
            network: Vec::new(),
            cut: vec![vec![[false; 2]; servers]; servers],
            now: 0,
            random: seed,
            values: 0,
            seen: BTreeMap::new(),
            primaries: BTreeMap::new(),
            calm: false,
            wipes: 0,
            disasters: 0,
            restored: Vec::new(),
            restoring: None,
            before: Vec::new(),
            omen: None,
            names,
        };
        for i in 0..servers {
            let pace = sim.pace();
            let clock = Duration::from_millis(sim.below(1 << 20));
            // The first one had a database before there were others.
            let log = (i == 0).then(|| vec![Entry { term: 0, value: 0 }; 3]);
            sim.servers.push(Server {
                disk: Disk { ballot: None, log },
                node: None,
                pace,
                clock,
                frozen_until: 0,
                leads: None,
                follows: None,
                welcome: 0,
                shown: 0,
                elected: Duration::ZERO,
            });
            sim.start(i);
        }
        sim
    }

    fn pace(&mut self) -> f64 {
        let n = self.below(5) as usize;
        if self.even { EVEN[n] } else { PACES[n] }
    }

    fn has_all(ballot: &Ballot) -> bool {
        !matches!(ballot.standing, Standing::New | Standing::Lost)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.random = self.random.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (self.random >> 33) % n
    }

    fn start(&mut self, i: usize) {
        let seed = self.below(1 << 30);
        let me = &mut self.servers[i];
        if me.disk.log.is_none() && me.disk.ballot.as_ref().is_some_and(Self::has_all) {
            // (Also one whose database alone is gone.)
            me.disk.ballot = None;
        }
        if self.broken == Broken::HollowVotes && me.disk.ballot.is_none() && i > 0 {
            me.disk.ballot = Some(Ballot { term: 0, vote: None, standing: Standing::Whole });
            me.disk.log = Some(Vec::new());
        }
        me.node = Some(Node::new(&self.names[i], &self.names, AFTER, me.disk.ballot.clone(), me.clock, seed));
        (me.leads, me.follows, me.shown) = (None, None, 0);
    }

    fn crash(&mut self, i: usize) {
        self.servers[i].node = None;
        (self.servers[i].leads, self.servers[i].follows) = (None, None);
    }

    fn send(&mut self, from: usize, to: usize, packet: Packet) {
        if !self.calm {
            let commits = usize::from(!matches!(packet, Packet::Vote(_)));
            if self.cut[from][to][commits] || self.below(100) < 3 {
                return;
            }
            if self.below(100) < 3 {
                // Twice, and one of them late.
                let at = self.now + self.below(1500);
                self.network.push((at, from, to, packet.clone()));
            }
        }
        let late = if self.calm { 5 } else { [5, 20, 300][self.below(3) as usize] };
        let at = self.now + 1 + self.below(late);
        self.network.push((at, from, to, packet));
        assert!(self.network.len() < 100_000, "too many messages");
    }

    /// What `node` may show or answer: the same everywhere, and for ever.
    fn show(&mut self, i: usize, ts: u64) {
        let log = self.servers[i].disk.log.as_ref().expect("it shows something");
        let ts = ts.min(log.len() as u64);
        for at in self.servers[i].shown..ts {
            let entry = log[at as usize];
            if self.before.iter().any(|seen| seen.get(&(at + 1)) == Some(&entry)) {
                // (It has not heard yet. Nothing new may come to that.)
                continue;
            }
            if let Some(n) = self.restored.iter().position(|log| log.get(at as usize) == Some(&entry)) {
                let restored = self.restored.remove(n);
                let seen = (1..).zip(restored).collect();
                self.before.push(std::mem::replace(&mut self.seen, seen));
            }
            let seen = *self.seen.entry(at + 1).or_insert(entry);
            assert_eq!(seen, entry, "commit {} is another one on s{i} than was shown before", at + 1);
        }
        self.servers[i].shown = self.servers[i].shown.max(ts);
    }

    /// Run `f` as the server's process does: the ballot is on the disk before anything is sent, and what the new role
    /// asks for is done.
    fn step(&mut self, i: usize, f: impl FnOnce(&mut Node, Duration, Last, &mut Out)) {
        let broken = self.broken;
        let me = &mut self.servers[i];
        let Some(node) = &mut me.node else { return };
        let (now, mut has, mut out) = (me.clock, last(&me.disk.log), Out::new());
        if broken == Broken::AnyLog {
            has = Last::default();
        }
        f(node, now, has, &mut out);
        me.disk.ballot = node.ballot().cloned();
        if broken == Broken::ForgetsVotes
            && let Some(ballot) = &mut me.disk.ballot
        {
            ballot.vote = None;
        }
        let (role, term) = (node.role(), node.term());
        match role {
            Role::Primary if me.leads.as_ref().is_none_or(|(of, ..)| *of != term) => {
                let log = me.disk.log.get_or_insert_default();
                let from = log.len() as u64 + 1;
                (me.leads, me.follows) = (Some((term, from, BTreeMap::new())), None);
                me.shown = 0;
                me.elected = now;
                let other = self.primaries.insert(term, i);
                assert!(other.is_none_or(|o| o == i), "two primaries of term {term}");
                self.omen = Some((self.now + 1 + self.random % 300, i, (self.random >> 20) % 12));
                self.values += 1;
                log.push(Entry { term, value: self.values });
            }
            Role::Primary => {}
            Role::Following(primary) => {
                me.leads = None;
                let same = me.follows.as_ref().is_some_and(|(of, p, ..)| *of == term && *p == primary);
                if !same {
                    me.follows = Some((term, primary, 0, 0));
                }
            }
            Role::Waiting => me.leads = None,
        }
        for (to, message) in out {
            let to = self.names.iter().position(|n| *n == to).unwrap();
            self.send(i, to, Packet::Vote(message));
        }
    }

    fn replicate(&mut self, i: usize) {
        // Connect to the primary.
        let now = self.now;
        if let Some((term, primary, ..)) = self.servers[i].follows.clone().filter(|f| f.3 <= now) {
            let to = self.names.iter().position(|n| *n == primary).unwrap();
            let n = self.below(1 << 40);
            self.servers[i].follows = Some((term, primary, n, now + 500));
            let hollow = !self.whole(i);
            // (Of a term that nothing has: it gets a copy.)
            let last = if hollow { Last { term: u64::MAX, ts: 0 } } else { last(&self.servers[i].disk.log) };
            self.send(i, to, Packet::Hello { term, n, last });
        }
        // Send to the followers.
        let mut out = Vec::new();
        let me = &mut self.servers[i];
        let shown = me.shown;
        if let Some((_, _, peers)) = &mut me.leads {
            let log = me.disk.log.as_ref().unwrap();
            for (name, peer) in peers {
                let entries = log[peer.sent as usize..].iter().take(7).copied().collect::<Vec<_>>();
                let from = peer.sent;
                peer.sent += entries.len() as u64;
                out.push((name.clone(), Packet::Entries { n: peer.n, from, entries, settled: shown }));
            }
        }
        for (name, packet) in out {
            let to = self.names.iter().position(|n| *n == name).unwrap();
            self.send(i, to, packet);
        }
    }

    fn count(&mut self, i: usize) {
        let me = &self.servers[i];
        let Some((_, from, peers)) = &me.leads else { return };
        let own = me.disk.log.as_ref().unwrap().len() as u64;
        let from = if self.broken == Broken::NoCommitOfItsTerm { 0 } else { *from };
        let ts = match self.broken {
            Broken::AnsweredAtOnce => Some(own),
            _ => settled(own, peers.values().map(|p| p.acked), self.names.len(), from),
        };
        if let Some(ts) = ts {
            self.step(i, |node, _, _, _| node.founded());
            self.show(i, ts);
        }
    }

    fn arrive(&mut self, from: usize, to: usize, packet: Packet) {
        if self.servers[to].node.is_none() {
            return;
        }
        match packet {
            Packet::Vote(message) => {
                self.step(to, |node, now, last, out| node.tick(now, last, out));
                let from = self.names[from].clone();
                self.step(to, |node, now, last, out| node.hear(now, last, &from, message, out));
            }
            Packet::Hello { term, n, last: theirs } => {
                let name = self.names[from].clone();
                let me = &mut self.servers[to];
                let Some((of, _, peers)) = &mut me.leads else { return };
                if *of != term {
                    return;
                }
                let log = me.disk.log.as_ref().unwrap();
                let known = match theirs.ts {
                    0 => theirs.term == 0,
                    ts => log.get(ts as usize - 1).is_some_and(|e| e.term == theirs.term),
                };
                let sent = if known { theirs.ts } else { log.len() as u64 };
                let acked = if known { theirs.ts } else { 0 };
                peers.insert(name, Peer { n, sent, acked });
                let (copy, settled) = (log.clone(), me.shown);
                match known {
                    true => self.send(to, from, Packet::Welcome { n, settled }),
                    false => self.send(to, from, Packet::Copy { n, log: copy, settled }),
                }
                self.count(to);
            }
            Packet::Welcome { n, settled } => {
                self.servers[to].welcome = n;
                self.take(to, from, n, settled, |_, _, _| Some(()));
            }
            Packet::Entries { n, .. } if self.servers[to].welcome != n => {}
            Packet::Entries { n, from: at, entries, settled } => self.take(to, from, n, settled, |node, disk, term| {
                let log = disk.log.as_mut()?;
                (node(term) && log.len() as u64 == at).then(|| log.extend(entries))
            }),
            Packet::Copy { n, log, settled } if self.servers[to].welcome != n => {
                self.servers[to].welcome = n;
                self.take(to, from, n, settled, |_, disk, term| {
                    let ballot = disk.ballot.as_mut()?;
                    (ballot.term == term).then(|| {
                        ballot.standing = Standing::Whole;
                        disk.log = Some(log);
                    })
                })
            }
            Packet::Copy { .. } => {}
            Packet::Ack { term, n, ts } => {
                let name = &self.names[from];
                let Some((of, _, peers)) = &mut self.servers[to].leads else { return };
                let Some(peer) = peers.get_mut(name).filter(|p| p.n == n && *of == term) else { return };
                peer.acked = peer.acked.max(ts);
                self.count(to);
            }
        }
    }

    /// A follower writes what its connection `n` brought.
    fn take(
        &mut self,
        i: usize,
        from: usize,
        n: u64,
        settled: u64,
        write: impl FnOnce(&dyn Fn(u64) -> bool, &mut Disk, u64) -> Option<()>,
    ) {
        let broken = self.broken;
        let me = &mut self.servers[i];
        let Some((term, _, connection, there)) = &mut me.follows else { return };
        let now = self.now;
        if *connection != n {
            return;
        }
        let term = *term;
        let may = |term| broken == Broken::AppliedAfterVoting || me.node.as_ref().unwrap().may_apply(term);
        let done = write(&may, &mut me.disk, term);
        // (A connection carries everything in order, or ends.)
        *there = if done.is_some() { now + 500 } else { 0 };
        if done.is_none() {
            return;
        }
        let node = me.node.as_mut().unwrap();
        if me.disk.ballot.as_ref().is_some_and(Self::has_all) && !node.ballot().is_some_and(Self::has_all) {
            node.filled();
            me.shown = 0;
        }
        let ts = last(&me.disk.log).ts;
        // (With another history before it, what it showed is none of this process's any more: it starts over.)
        me.shown = me.shown.min(ts);
        self.show(i, if broken == Broken::ShownEarly { ts } else { settled });
        self.send(i, from, Packet::Ack { term, n, ts });
    }

    fn whole(&self, i: usize) -> bool {
        self.servers[i].disk.ballot.as_ref().is_some_and(Self::has_all)
    }

    /// Whole, and not just because someone said so.
    fn settled_in(&self, i: usize) -> bool {
        self.whole(i)
            && self.servers[i].disk.ballot.as_ref().is_some_and(|b| !matches!(b.standing, Standing::Chosen { .. }))
    }

    /// A majority loses its disks. A person has the servers go on with the best of what is left.
    fn disaster(&mut self) {
        let n = self.names.len();
        if !(0..n).all(|i| self.settled_in(i)) {
            return;
        }
        (0..n).for_each(|i| self.crash(i));
        let mut lost: Vec<usize> = (0..n).collect();
        while lost.len() > n / 2 + 1 {
            lost.remove(self.below(lost.len() as u64) as usize);
        }
        for i in &lost {
            self.servers[*i].disk = Disk::default();
        }
        let best = (0..n).filter(|i| !lost.contains(i)).max_by_key(|i| last(&self.servers[*i].disk.log)).unwrap();
        let disk = &mut self.servers[best].disk;
        let after = disk.ballot.as_ref().unwrap().term;
        let term = (after + 1).max(1000 + self.now);
        disk.ballot = Some(Ballot { term, vote: None, standing: Standing::Chosen { after, restored: false } });
        self.network.clear();
        // What it lacks is lost.
        let log = disk.log.as_ref().unwrap();
        let same = |seen: &BTreeMap<u64, Entry>| log.iter().zip(seen.values()).take_while(|(a, b)| a == b).count();
        // (It may not have heard yet that a backup was restored.)
        self.before.push(std::mem::take(&mut self.seen));
        let of = (0..self.before.len()).max_by_key(|n| same(&self.before[*n])).unwrap();
        let keep = same(&self.before[of]) as u64;
        self.seen = self.before.remove(of);
        self.seen.retain(|ts, _| *ts <= keep);
        self.disasters += 1;
    }

    /// The primary's database is replaced by one from a backup.
    fn restore(&mut self) {
        let Some((i, term, until)) = self.restoring else { return };
        let same = self.servers[i].leads.as_ref().is_some_and(|(of, ..)| *of == term);
        if !same || !self.settled_in(i) || until < self.now {
            self.restoring = None;
            return;
        }
        // Enough others have everything.
        let settled = self.servers[i].shown;
        let peers = &self.servers[i].leads.as_ref().unwrap().2;
        let there = |name: &str| {
            let peer = self.names.iter().position(|n| n == name).unwrap();
            self.servers[peer].node.is_some() && self.whole(peer)
        };
        let have = peers.iter().filter(|(name, p)| p.acked >= settled && there(name)).count();
        if settled == 0 || have < self.names.len() / 2 + 1 {
            return;
        }
        self.restoring = None;
        let log = self.servers[i].disk.log.clone().unwrap();
        let term = (self.servers[i].disk.ballot.as_ref().unwrap().term + 1).max(1000 + self.now);
        let keep = 1 + self.below(log.len() as u64) as usize;
        let log: Vec<Entry> = log[..keep].iter().map(|e| Entry { term, ..*e }).collect();
        self.servers[i].disk.log = Some(log.clone());
        (self.servers[i].leads, self.servers[i].shown) = (None, 0);
        self.restored.push(log);
        self.step(i, |node, now, last, out| node.choose(now, last, term, out));
    }

    /// Right after an election, when it hurts most.
    fn strike(&mut self, i: usize, how: u64) {
        match how {
            0 | 1 => self.crash(i),
            // A power cut.
            2 => (0..self.names.len()).for_each(|i| self.crash(i)),
            // It is slow, and its votes don't get out, while its commits do.
            3 => {
                if !self.even {
                    self.servers.iter_mut().for_each(|s| s.pace = 2.0);
                    self.servers[i].pace = 0.3;
                }
                self.cut[i].iter_mut().for_each(|cut| cut[0] = true);
            }
            // Only one other has heard of it.
            4 => {
                let one = self.below(self.names.len() as u64) as usize;
                for to in (0..self.names.len()).filter(|to| *to != one) {
                    (self.cut[i][to], self.cut[to][i]) = ([true; 2], [true; 2]);
                }
            }
            _ => {}
        }
    }

    fn trouble(&mut self) {
        let n = self.names.len() as u64;
        let i = self.below(n) as usize;
        match self.below(100) {
            0..25 => self.crash(i),
            25..30 => {
                // Only one at a time: with its disk goes what it had.
                if (0..self.names.len()).all(|o| o == i || self.settled_in(o)) {
                    self.crash(i);
                    self.servers[i].disk = Disk::default();
                    self.wipes += 1;
                }
            }
            30..32 => self.disaster(),
            32..36 => {
                if let Some(i) = (0..self.names.len()).find(|i| self.servers[*i].leads.is_some()) {
                    let term = self.servers[i].leads.as_ref().unwrap().0;
                    self.restoring = Some((i, term, self.now + 3000));
                }
            }
            36..45 => self.servers[i].frozen_until = self.now + self.below(4000),
            45..55 => {
                let to = self.below(n) as usize;
                self.cut[i][to] = [[true; 2], [true, false], [false, true]][self.below(3) as usize];
            }
            55..65 => {
                // Its votes don't get out, while its commits do.
                self.cut[i].iter_mut().for_each(|cut| cut[0] = true);
            }
            65..70 => {
                for to in 0..self.names.len() {
                    (self.cut[i][to], self.cut[to][i]) = ([true; 2], [true; 2]);
                }
            }
            70..80 => {
                self.step(i, |node, now, _, out| node.resign(now, out));
            }
            80..83 => self.servers[i].pace = self.pace(),
            _ => self.cut.iter_mut().flatten().for_each(|cut| *cut = [false; 2]),
        }
    }

    /// If `i` answers what is read, as the primary, it has everything that anyone was shown.
    fn read(&self, i: usize) {
        let me = &self.servers[i];
        let (Some(node), Some(_), Some((ts, latest))) = (&me.node, &me.leads, self.seen.last_key_value()) else {
            return;
        };
        let log = me.disk.log.as_deref().unwrap_or_default();
        // (One that goes on with a backup has less, until that takes the place of what was shown.)
        if self.restored.iter().any(|restored| restored.first() == log.first()) {
            return;
        }
        let until = match self.broken {
            Broken::NoLease => Some(Duration::MAX),
            Broken::LeaseFromTheStart => Some(node.lease().unwrap_or(me.elected + AFTER.mul_f64(0.9))),
            _ => node.lease(),
        };
        if until.is_some_and(|until| me.clock < until) {
            let has = log.get(*ts as usize - 1);
            assert_eq!(has, Some(latest), "s{i} answers without commit {ts}");
        }
    }

    fn millisecond(&mut self) {
        self.now += 1;
        let now = self.now;
        if let Some((at, i, how)) = self.omen
            && at == now
            && !self.calm
        {
            self.strike(i, how);
        }
        self.restore();
        for i in 0..self.servers.len() {
            let me = &mut self.servers[i];
            me.clock += Duration::from_micros((1000.0 * me.pace) as u64);
            if me.node.is_none() {
                if self.calm || self.below(600) == 0 {
                    self.start(i);
                }
                continue;
            }
            if me.frozen_until > now {
                continue;
            }
            if self.even {
                self.read(i);
            }
            if self.below(100) == 0 {
                self.step(i, |node, now, last, out| node.tick(now, last, out));
            }
            if self.below(30) == 0 {
                self.replicate(i);
            }
            let restoring = self.restoring.is_some_and(|(of, ..)| of == i);
            if self.servers[i].leads.is_some() && !restoring && self.below(40) == 0 {
                self.values += 1;
                let (term, ..) = *self.servers[i].leads.as_ref().unwrap();
                self.servers[i].disk.log.as_mut().unwrap().push(Entry { term, value: self.values });
                self.count(i);
            }
        }
        let mut due = Vec::new();
        let frozen: Vec<bool> = self.servers.iter().map(|s| s.frozen_until > now).collect();
        self.network.retain(|(at, from, to, packet)| {
            let deliver = *at <= now && !frozen[*to];
            if deliver {
                due.push((*from, *to, packet.clone()));
            }
            !deliver
        });
        for (from, to, packet) in due {
            self.arrive(from, to, packet);
        }
    }

    fn state(&self) -> String {
        let of =
            |s: &Server| format!("{:?} {:?} {:?}", last(&s.disk.log), s.node.as_ref().map(Node::role), s.disk.ballot);
        self.servers.iter().map(of).collect::<Vec<_>>().join("\n")
    }

    /// Whether all have what was shown, but for the last few.
    fn agree(&self) -> bool {
        let most = self.seen.len().saturating_sub(100);
        self.servers.iter().all(|s| {
            let log = s.disk.log.as_deref().unwrap_or_default();
            log.len() >= most && log.iter().zip(self.seen.values()).all(|(has, seen)| has == seen)
        })
    }

    fn run(mut self) -> Ran {
        for _ in 0..30_000 {
            self.millisecond();
            if self.below(400) == 0 {
                self.trouble();
            }
        }
        // All is well again: they agree, and go on.
        self.calm = true;
        self.cut.iter_mut().flatten().for_each(|cut| *cut = [false; 2]);
        self.servers.iter_mut().for_each(|s| s.frozen_until = 0);
        // (What was never shown may be there until another primary's commits take its place.)
        let mut waited = 0;
        while waited < 15_000 || !self.agree() {
            self.millisecond();
            waited += 1;
            assert!(waited < 60_000, "{STUCK}: they don't agree: {}", self.state());
        }
        let before = self.seen.len();
        (0..5000).for_each(|_| self.millisecond());
        assert!(self.seen.len() > before, "{STUCK}: nothing is answered any more: {}", self.state());
        (self.seen.len(), self.primaries.len(), self.wipes, self.disasters, self.before.len())
    }
}

/// The commits shown, the primaries, the disks lost, the times that a majority of them were at once, and the backups
/// restored.
type Ran = (usize, usize, usize, usize, usize);

fn runs(servers: usize, seeds: std::ops::Range<u64>, broken: Broken, even: bool) -> Vec<Result<Ran, String>> {
    std::thread::scope(|scope| {
        let threads = 8;
        let (first, count) = (seeds.start, seeds.end - seeds.start);
        let run = |seed| {
            std::panic::catch_unwind(|| Sim::new(servers, seed, broken, even).run()).map_err(|e| {
                let what = e.downcast_ref::<String>().cloned();
                format!("seed {seed}: {}", what.unwrap_or_else(|| e.downcast_ref::<&str>().unwrap_or(&"?").to_string()))
            })
        };
        let all: Vec<_> = (0..threads)
            .map(|t| scope.spawn(move || (first + t..first + count).step_by(threads as usize).map(run).collect()))
            .collect();
        all.into_iter().flat_map(|t| -> Vec<_> { t.join().unwrap() }).collect()
    })
}

/// `VOTES_SEEDS`: how many, for a longer run.
fn seeds(default: u64) -> u64 {
    std::env::var("VOTES_SEEDS").ok().and_then(|n| n.parse().ok()).unwrap_or(default)
}

#[test]
fn what_was_answered_stays() {
    nothing_goes_wrong(false);
}

#[test]
fn what_is_read_is_the_latest() {
    nothing_goes_wrong(true);
}

fn nothing_goes_wrong(even: bool) {
    for servers in [3, 5] {
        let all = runs(servers, 0..seeds(100), Broken::No, even);
        let failed: Vec<_> = all.iter().filter_map(|r| r.as_ref().err()).collect();
        assert!(
            failed.is_empty(),
            "{servers} servers, even: {even}: {} of {}: {:#?}",
            failed.len(),
            all.len(),
            &failed[..failed.len().min(5)]
        );
        let sum =
            all.iter().flatten().fold((0, 0, 0, 0, 0), |a, b| (a.0 + b.0, a.1 + b.1, a.2 + b.2, a.3 + b.3, a.4 + b.4));
        println!(
            "{servers} servers, even: {even}: {} runs, {} commits shown, {} primaries, {} disks lost, {} times a majority, {} backups restored",
            all.len(),
            sum.0,
            sum.1,
            sum.2,
            sum.3,
            sum.4
        );
        assert!(sum.0 > 100 * all.len() && sum.1 > 3 * all.len() && sum.2 > 0 && sum.3 > 0 && sum.4 > 0, "{sum:?}");
    }
}

/// Each rule is needed, and this would show it.
#[test]
fn without_a_rule_it_goes_wrong() {
    use Broken::*;
    std::panic::set_hook(Box::new(|_| {}));
    const AT_ONCE: u64 = 500;
    // (With where to begin: some take thousands of runs to go wrong.)
    for (broken, servers, begin) in [
        (AnsweredAtOnce, 3, 0),
        (AnyLog, 3, 0),
        (AppliedAfterVoting, 3, 0),
        (NoCommitOfItsTerm, 5, 16_000),
        (HollowVotes, 3, 0),
        (ForgetsVotes, 3, 34_000),
        (ShownEarly, 3, 0),
        (LeaseFromTheStart, 3, 0),
        (NoLease, 3, 0),
    ] {
        let wrong = (0..100).find_map(|i| {
            let from = begin + i * AT_ONCE;
            let even = matches!(broken, LeaseFromTheStart | NoLease);
            let all = runs(servers, from..from + AT_ONCE, broken, even);
            let wrong: Vec<_> = all.into_iter().filter_map(Result::err).filter(|e| !e.contains(STUCK)).collect();
            wrong.first().map(|first| format!("{} of {AT_ONCE}, {first}", wrong.len()))
        });
        println!("{broken:?}: {wrong:?}");
        assert!(wrong.is_some(), "{broken:?} was not noticed");
    }
}
