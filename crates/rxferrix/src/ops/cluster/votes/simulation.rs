//! Servers that crash, stand still, lose their disks and hear each other late, twice, in one direction or not at all,
//! with the time running at another speed on each, and another `--primary-after`: what was answered must stay. The same with one of the rules left out
//! must go wrong ([`Broken`]), or this proves nothing. Meanwhile servers join and leave. When the clocks run nearly alike, what a primary may answer from
//! what it has must also be the latest.

use std::collections::BTreeMap;
use std::time::Duration;

use super::{Ballot, Last, Message, Node, Out, Role, ServerList, Standing};
use crate::ops::cluster::list::{ListedServer, Part};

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
    /// A primary counts on the others' waiting for as long as it would itself.
    LeaseOfItsOwn,
    /// The list changes again before the last change is settled.
    ChangesAtOnce,
    /// The primary counts by the new list alone, and changes it before it knows that an earlier primary's changes are
    /// settled or gone.
    ChangesUnsettled,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Entry {
    term: u64,
    value: u64,
    /// The servers from here on: which of [`Sim::lists`].
    list: Option<usize>,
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
    /// To a server that asked to be one: it is in this list, not as one that votes.
    Joined {
        id: String,
        term: u64,
        list: ServerList,
    },
    /// The server with this id isn't one of them any more.
    Removed {
        id: String,
    },
}

/// What survives a crash.
#[derive(Default, Clone)]
struct Disk {
    ballot: Option<Ballot>,
    log: Option<Vec<Entry>>,
    /// The one it went by last; without a database it has no other.
    list: ServerList,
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
    /// Its `--primary-after`.
    after: Duration,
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
    part: Taking,
    id: String,
    /// As the primary: the commit with which the list changes, until that is settled.
    changing: Option<u64>,
    /// It was the primary when the list was changing: it has yet to look what became of that.
    unsure: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Taking {
    Part,
    /// It has asked to be one of the servers.
    Asked,
    No,
}

struct Sim {
    broken: Broken,
    /// The clocks run nearly alike.
    even: bool,
    /// How many there are to begin with; those after them may join.
    begin: usize,
    names: Vec<String>,
    lists: Vec<ServerList>,
    joined: usize,
    removed: usize,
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
    fn new(begin: usize, seed: u64, broken: Broken, even: bool) -> Sim {
        // (With some that may join later. What takes many runs to go wrong takes even more with them.)
        let changes = !matches!(broken, Broken::NoCommitOfItsTerm | Broken::ForgetsVotes | Broken::LeaseFromTheStart);
        let servers = begin + if changes { 3 } else { 0 };
        // (In half of the runs. What is known to go wrong with certain seeds goes on doing so.)
        let differ = seed % 2 == 1 && !matches!(broken, Broken::ForgetsVotes | Broken::LeaseFromTheStart);
        let names: Vec<String> = (0..servers).map(|i| format!("s{i}")).collect();
        let list = ServerList::begin(names[..begin].iter().map(|name| (name.as_str(), "")));
        let mut sim = Sim {
            broken,
            even,
            begin,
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
            lists: Vec::new(),
            joined: 0,
            removed: 0,
        };
        for i in 0..servers {
            let pace = sim.pace();
            let clock = Duration::from_millis(sim.below(1 << 20));
            let after = if differ { AFTER.mul_f64([0.5, 1.0, 1.5][sim.below(3) as usize]) } else { AFTER };
            // The first one had a database before there were others.
            let log = (i == 0).then(|| vec![Entry { term: 0, value: 0, list: None }; 3]);
            sim.servers.push(Server {
                disk: Disk { ballot: None, log, list: list.clone() },
                node: None,
                pace,
                clock,
                after,
                frozen_until: 0,
                leads: None,
                follows: None,
                welcome: 0,
                shown: 0,
                elected: Duration::ZERO,
                part: if i < begin { Taking::Part } else { Taking::No },
                id: format!("{i}"),
                changing: None,
                unsure: false,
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

    /// The servers, as the disk of `i` has them.
    fn list(&self, i: usize) -> ServerList {
        let Disk { ballot, log, list } = &self.servers[i].disk;
        let chosen = |b: &Ballot| matches!(b.standing, Standing::Founder | Standing::Chosen { .. });
        let whole = ballot.as_ref().is_some_and(|b| Self::has_all(b) && !chosen(b));
        let latest = log.iter().flatten().rev().find_map(|e| e.list);
        match latest.filter(|_| whole) {
            Some(n) => self.lists[n].clone(),
            None => list.clone(),
        }
    }

    /// The server's node goes by what is on its disk.
    fn listed(&mut self, i: usize) {
        let list = self.list(i);
        let me = &mut self.servers[i];
        if let Some(node) = &mut me.node {
            node.listed(me.clock, list.clone());
            me.disk.list = list;
        }
    }

    /// Some server counts it.
    fn counts(&self, i: usize) -> bool {
        (0..self.names.len()).any(|of| self.servers[of].part == Taking::Part && self.list(of).votes(&self.names[i]))
    }

    /// All that count, but for these, have what they said they have.
    fn others_are_whole(&self, but: &[usize]) -> bool {
        (0..self.names.len()).all(|i| but.contains(&i) || !self.counts(i) || self.settled_in(i))
    }

    fn start(&mut self, i: usize) {
        if self.servers[i].part != Taking::Part {
            return;
        }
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
        (me.leads, me.follows, me.shown, me.changing, me.unsure) = (None, None, 0, None, false);
        let list = self.list(i);
        let me = &mut self.servers[i];
        me.node = Some(Node::new(&self.names[i], list, me.after, me.disk.ballot.clone(), me.clock, seed));
    }

    fn crash(&mut self, i: usize) {
        self.servers[i].node = None;
        (self.servers[i].leads, self.servers[i].follows) = (None, None);
    }

    /// It isn't one of the servers any more. It may ask to be, as another one.
    fn leaves(&mut self, i: usize) {
        self.crash(i);
        self.servers[i].part = Taking::No;
        self.servers[i].disk = Disk::default();
        self.removed += 1;
    }

    /// A new disk.
    fn wipe(&mut self, i: usize) {
        self.crash(i);
        self.values += 1;
        self.servers[i].id = format!("{i}-{}", self.values);
        self.servers[i].disk = Disk::default();
        self.servers[i].part = Taking::Asked;
    }

    /// As the primary: the next commit has this list.
    fn change_to(&mut self, i: usize, list: ServerList) {
        self.lists.push(list.clone());
        self.values += 1;
        let entry = Entry {
            term: self.servers[i].leads.as_ref().unwrap().0,
            value: self.values,
            list: Some(self.lists.len() - 1),
        };
        let me = &mut self.servers[i];
        let node = me.node.as_mut().unwrap();
        match self.broken {
            Broken::ChangesUnsettled => {
                node.listed(me.clock, list.clone());
                me.disk.list = list;
            }
            _ => node.changing(list),
        }
        let log = me.disk.log.as_mut().unwrap();
        log.push(entry);
        me.changing = Some(log.len() as u64);
        self.count(i);
    }

    /// As the primary: what there is to do about the list.
    fn change(&mut self, i: usize) {
        // (Not always at once, and not always the first: several may be joining.)
        let (grows, skip) = (self.calm || self.below(3) == 0, self.below(3) as usize);
        let me = &self.servers[i];
        let Some((term, from, peers)) = &me.leads else { return };
        if self.broken != Broken::ChangesUnsettled && me.shown < *from {
            return;
        }
        if self.broken != Broken::ChangesAtOnce && me.changing.is_some() {
            return;
        }
        let (term, log) = (*term, me.disk.log.as_ref().unwrap());
        let list = log.iter().rev().find_map(|e| e.list).map(|n| self.lists[n].clone()).expect("the first of its term");
        let near = log.len().saturating_sub(20) as u64;
        let mut has: Vec<String> =
            peers.iter().filter(|(_, p)| p.acked >= near).map(|(name, _)| name.clone()).collect();
        has.push(self.names[i].clone());
        let has = |name: &str| has.iter().any(|has| has == name);
        if list.get(&self.names[i]).is_none() {
            return self.step(i, |node, now, _, out| node.resign(now, out));
        }
        let unknown = list.servers.iter().find(|s| s.id.is_none() && has(&s.name));
        let near = |s: &&ListedServer| grows && s.part == Part::Joining && has(&s.name);
        let joining: Vec<_> = list.servers.iter().filter(near).collect();
        let grown = joining.get(skip % joining.len().max(1));
        let gone = list.servers.iter().find(|s| s.part == Part::Leaving);
        let next = if let Some(s) = unknown {
            let n = self.names.iter().position(|name| *name == s.name).unwrap();
            list.with(&s.name, |s| s.id = Some(self.servers[n].id.clone()))
        } else if let Some(s) = grown {
            list.with(&s.name, |s| s.part = Part::Member)
        } else if let Some(s) = gone {
            if s.name == self.names[i] {
                return self.step(i, |node, now, _, out| node.resign(now, out));
            }
            list.without(&s.name)
        } else if let Some(n) = (0..self.names.len()).find(|n| self.servers[*n].part == Taking::Asked) {
            if list.has_removed(&self.servers[n].id) {
                self.values += 1;
                self.servers[n].id = format!("{n}-{}", self.values);
            }
            let (name, id) = (self.names[n].clone(), self.servers[n].id.clone());
            match list.get(&name) {
                None => list.joined_by(&name, "", &id),
                Some(s) if s.id.as_ref() != Some(&id) => list.with(&name, |s| s.id = Some(id)),
                Some(_) => return self.send(i, n, Packet::Joined { id, term, list }),
            }
        } else if !self.calm {
            let n = self.below(self.names.len() as u64) as usize;
            if self.servers[n].part == Taking::No {
                return self.wipe(n);
            }
            if list.voters().count() <= 3 || !list.votes(&self.names[n]) {
                return;
            }
            list.with(&self.names[n], |s| s.part = Part::Leaving)
        } else {
            return;
        };
        let there = |name: &str| {
            let n = self.names.iter().position(|of| of == name).unwrap();
            self.servers[n].node.is_some() && self.whole(n)
        };
        let careless = matches!(self.broken, Broken::ChangesAtOnce | Broken::ChangesUnsettled);
        if !careless && !next.quorum(|name| has(name) && there(name)) {
            // (Nothing would be answered before more of them are there.)
            return;
        }
        if self.broken == Broken::ChangesAtOnce {
            self.listed(i);
        }
        self.joined += usize::from(next.voters().count() > list.voters().count());
        self.change_to(i, next);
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
        me.disk.list = node.list().clone();
        if broken == Broken::ForgetsVotes
            && let Some(ballot) = &mut me.disk.ballot
        {
            ballot.vote = None;
        }
        let (role, term) = (node.role(), node.term());
        if role != Role::Primary && me.changing.take().is_some() {
            me.unsure = true;
        }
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
                // The first commit of a beginning has the list.
                let standing = me.disk.ballot.as_ref().unwrap().standing;
                let begins = matches!(standing, Standing::Founder | Standing::Chosen { .. });
                let list = (begins || log.iter().all(|e| e.list.is_none())).then(|| {
                    let mut list = me.disk.list.clone();
                    list.version += u32::from(standing != Standing::Founder);
                    self.lists.push(list);
                    self.lists.len() - 1
                });
                log.push(Entry { term, value: self.values, list });
                (me.changing, me.unsure) = (None, false);
                if list.is_none() {
                    self.listed(i);
                }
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
            _ => {
                let acked = peers.iter().map(|(name, p)| (name.clone(), p.acked)).collect();
                me.node.as_ref().unwrap().settled(own, &acked, from)
            }
        };
        if let Some(ts) = ts {
            self.step(i, |node, _, _, _| node.founded());
            self.show(i, ts);
            if self.servers[i].changing.is_some_and(|at| at <= ts) {
                self.servers[i].changing = None;
                self.listed(i);
                // (A smaller majority may have more.)
                self.count(i);
            }
        }
    }

    /// What a server says to one that it knows isn't one of them any more.
    fn tells(&mut self, i: usize, to: usize) -> bool {
        let me = &self.servers[i];
        let shown = &me.disk.log.as_deref().unwrap_or_default()[..me.shown as usize];
        let Some(list) = shown.iter().rev().find_map(|e| e.list) else { return false };
        let id = self.servers[to].id.clone();
        let removed = self.lists[list].has_removed(&id);
        if removed {
            self.send(i, to, Packet::Removed { id });
        }
        removed
    }

    fn arrive(&mut self, from: usize, to: usize, packet: Packet) {
        let me = &mut self.servers[to];
        if let Packet::Joined { id, term, list } = &packet
            && me.part == Taking::Asked
            && me.id == *id
        {
            // One that has been counted already may have voted: it asks what the others know.
            let ballot = Ballot { term: *term, vote: Some(self.names[from].clone()), standing: Standing::Lost };
            me.disk.ballot = (!list.votes(&self.names[to])).then_some(ballot);
            me.disk.list = list.clone();
            me.part = Taking::Part;
            return self.start(to);
        }
        if self.servers[to].node.is_none() {
            return;
        }
        match packet {
            Packet::Joined { .. } => {}
            Packet::Removed { id } => {
                if self.servers[to].id == id {
                    self.leaves(to);
                }
            }
            Packet::Vote(message) => {
                if self.tells(to, from) {
                    return;
                }
                self.step(to, |node, now, last, out| node.tick(now, last, out));
                let from = self.names[from].clone();
                let message = match message {
                    Message::Beaten { term, at, .. } if self.broken == Broken::LeaseOfItsOwn => {
                        Message::Beaten { term, at, after: self.servers[to].after }
                    }
                    as_it_is => as_it_is,
                };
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
        self.listed(i);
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
        if !self.others_are_whole(&[]) {
            return;
        }
        (0..n).for_each(|i| self.crash(i));
        let mut lost: Vec<usize> = (0..n).filter(|i| self.counts(*i)).collect();
        let all = lost.len();
        // (Not one that is about to hear that it isn't one of them any more.)
        let is_one: Vec<bool> = (0..n).map(|i| self.settled_in(i) && self.list(i).votes(&self.names[i])).collect();
        while lost.len() > all / 2 + 1 {
            lost.remove(self.below(lost.len() as u64) as usize);
        }
        let left = (0..n).filter(|i| !lost.contains(i) && is_one[*i]);
        let Some(best) = left.max_by_key(|i| last(&self.servers[*i].disk.log)) else { return };
        for i in &lost {
            self.servers[*i].disk = Disk::default();
        }
        // They are started with this one's list. (Whoever joined or left in what is lost, didn't.)
        let mut list = self.list(best);
        list.version += 1;
        list.servers.retain(|s| s.part != Part::Joining);
        list.servers.iter_mut().for_each(|s| s.id = None);
        for i in 0..n {
            let one = list.votes(&self.names[i]);
            if !one || self.servers[i].part != Taking::Part {
                self.servers[i].disk = Disk::default();
            }
            if self.servers[i].disk.ballot.is_none() {
                self.values += 1;
                self.servers[i].id = format!("{i}-{}", self.values);
            }
            self.servers[i].part = if one { Taking::Part } else { Taking::No };
            if one {
                self.servers[i].disk.list = list.clone();
            }
        }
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
        let list = self.list(i);
        let there = |name: &str| {
            let peer = self.names.iter().position(|n| n == name).unwrap();
            self.servers[peer].node.is_some() && self.whole(peer)
        };
        let have = peers.iter().filter(|(name, p)| p.acked >= settled && list.votes(name) && there(name)).count();
        if settled == 0 || have < list.majority() {
            return;
        }
        self.restoring = None;
        let log = self.servers[i].disk.log.clone().unwrap();
        let term = (self.servers[i].disk.ballot.as_ref().unwrap().term + 1).max(1000 + self.now);
        let keep = 1 + self.below(log.len() as u64) as usize;
        // The servers are those there are, not those there were.
        self.lists.push(list);
        let mut log: Vec<Entry> = log[..keep].iter().map(|e| Entry { term, list: None, ..*e }).collect();
        log[0].list = Some(self.lists.len() - 1);
        self.servers[i].disk.log = Some(log.clone());
        self.listed(i);
        self.servers[i].changing = None;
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
                if self.servers[i].part == Taking::Part && self.others_are_whole(&[i]) {
                    let begin = self.begin;
                    self.wipes += 1;
                    if begin == self.names.len() || i < begin && self.below(2) == 0 {
                        // It was there when they began, and is started with that list again.
                        self.crash(i);
                        let names = self.names[..begin].iter().map(|name| (name.as_str(), ""));
                        self.servers[i].disk = Disk { list: ServerList::begin(names), ..Disk::default() };
                    } else {
                        self.wipe(i);
                    }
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
            Broken::LeaseFromTheStart => Some(node.lease().unwrap_or(me.elected + me.after.mul_f64(0.9))),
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
                if self.servers[i].part != Taking::Part {
                    continue;
                }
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
            if self.servers[i].unsure && self.below(100) == 0 {
                self.servers[i].unsure = false;
                self.listed(i);
            }
            let restoring = self.restoring.is_some_and(|(of, ..)| of == i);
            // (Without that rule, it takes a change right after an election.)
            let often = if self.broken == Broken::ChangesUnsettled { 30 } else { 300 };
            let changes = self.names.len() > self.begin;
            if self.servers[i].leads.is_some() && !restoring && changes && self.below(often) == 0 {
                self.change(i);
            }
            if self.servers[i].leads.is_some() && !restoring && self.below(40) == 0 {
                self.values += 1;
                let (term, ..) = *self.servers[i].leads.as_ref().unwrap();
                self.servers[i].disk.log.as_mut().unwrap().push(Entry { term, value: self.values, list: None });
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
        let lists = (0..self.names.len()).map(|i| format!("{:?} {:?}", self.servers[i].part, self.list(i)));
        self.servers.iter().map(of).chain(lists).collect::<Vec<_>>().join("\n")
    }

    /// Whether all have what was shown, but for the last few.
    fn agree(&self) -> bool {
        let most = self.seen.len().saturating_sub(100);
        let latest = self.seen.values().rev().find_map(|e| e.list).map(|n| &self.lists[n]);
        let is_one = |i: usize| latest.is_none_or(|list| list.get(&self.names[i]).is_some());
        self.servers.iter().enumerate().all(|(i, s)| {
            if !is_one(i) {
                return true;
            }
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
            if waited == 30_000 {
                // Someone sees that these are started with a list of long ago.
                let list = self.seen.values().rev().find_map(|e| e.list).map(|n| self.lists[n].clone());
                for i in 0..self.names.len() {
                    let me = &mut self.servers[i];
                    if let Some(list) = &list
                        && me.part == Taking::Part
                        && me.disk.ballot.is_none()
                    {
                        me.disk.list = list.clone();
                        self.start(i);
                    }
                }
            }
            assert!(waited < 60_000, "{STUCK}: they don't agree: {}", self.state());
        }
        let before = self.seen.len();
        (0..5000).for_each(|_| self.millisecond());
        assert!(self.seen.len() > before, "{STUCK}: nothing is answered any more: {}", self.state());
        [
            self.seen.len(),
            self.primaries.len(),
            self.wipes,
            self.disasters,
            self.before.len(),
            self.joined,
            self.removed,
        ]
    }
}

/// The commits shown, the primaries, the disks lost, the times that a majority of them were at once, the backups
/// restored, and the servers that joined and left.
type Ran = [usize; 7];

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
        let sum = all.iter().flatten().fold([0; 7], |sum: Ran, ran| std::array::from_fn(|n| sum[n] + ran[n]));
        let [shown, primaries, wiped, disasters, restored, joined, left] = sum;
        println!(
            "{servers} servers, even: {even}: {} runs, {shown} commits shown, {primaries} primaries, {wiped} disks \
             lost, {disasters} times a majority, {restored} backups restored, {joined} joined, {left} left",
            all.len(),
        );
        assert!(shown > 100 * all.len() && primaries > 3 * all.len() && sum.iter().all(|n| *n > 0), "{sum:?}");
    }
}

/// Each rule is needed, and this would show it. (With where to begin, which is where it went wrong when this was written:
/// some take thousands of runs. After a change to the simulation it may be somewhere else, and is looked for from there.)
#[test]
fn without_a_rule_it_goes_wrong() {
    use Broken::*;
    it_goes_wrong(&[
        (AnsweredAtOnce, 3, 0),
        (AnyLog, 3, 0),
        (AppliedAfterVoting, 3, 1_200),
        (HollowVotes, 3, 0),
        (ShownEarly, 3, 0),
    ]);
}

#[test]
fn without_a_lease_it_goes_wrong() {
    it_goes_wrong(&[
        (Broken::LeaseFromTheStart, 3, 1_300),
        (Broken::NoLease, 3, 400),
        (Broken::LeaseOfItsOwn, 3, 1_500),
    ]);
}

#[test]
fn without_a_commit_of_its_term_it_goes_wrong() {
    it_goes_wrong(&[(Broken::NoCommitOfItsTerm, 5, 16_200)]);
}

#[test]
fn when_votes_are_forgotten_it_goes_wrong() {
    it_goes_wrong(&[(Broken::ForgetsVotes, 3, 34_300)]);
}

#[test]
fn without_a_rule_for_changes_it_goes_wrong() {
    use Broken::*;
    it_goes_wrong(&[(ChangesUnsettled, 4, 200), (ChangesAtOnce, 3, 700)]);
}

fn it_goes_wrong(without: &[(Broken, usize, u64)]) {
    std::panic::set_hook(Box::new(|_| {}));
    // Few, as all of them run, also when the first one goes wrong.
    const AT_ONCE: u64 = 100;
    let noticed = |e: &String| ["shown before", "two primaries", "answers without"].iter().any(|what| e.contains(what));
    // `VOTES_FROM`: to look for where to begin.
    let from: Option<u64> = std::env::var("VOTES_FROM").ok().and_then(|n| n.parse().ok());
    for (broken, servers, begin) in without.iter().copied() {
        let begin = from.unwrap_or(begin);
        let wrong = (0..500).find_map(|i| {
            let from = begin + i * AT_ONCE;
            let even = matches!(broken, Broken::LeaseFromTheStart | Broken::NoLease | Broken::LeaseOfItsOwn);
            let all = runs(servers, from..from + AT_ONCE, broken, even);
            let wrong: Vec<_> = all.into_iter().filter_map(Result::err).filter(noticed).collect();
            wrong.first().map(|first| format!("from {from}, {} of {AT_ONCE}, {first}", wrong.len()))
        });
        println!("{broken:?}: {wrong:?}");
        assert!(wrong.is_some(), "{broken:?} was not noticed");
    }
}
