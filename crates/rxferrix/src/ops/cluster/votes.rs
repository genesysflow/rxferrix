//! Who is the primary: the rules, without the network, the disk or the clock ([`super`] has those).
//!
//! This is Raft's election, with its pre-vote and its leader's lease. The *log* is the main database's commits: a
//! commit is known by its ts and the term it was made in ([`Last`]), and of two servers the one whose last commit is
//! of a later term, or of the same with a later ts, has at least everything the other has that counts.
//!
//! - **One primary per term.** A server votes once in a term, and its vote is on its disk before it is said
//!   ([`Ballot`]). A candidate needs a majority.
//! - **It has every answered write.** A write is answered once a majority has it on disk ([`settled`]), and a server
//!   doesn't vote for one that lacks a commit of its own. Any two majorities share a server, so whoever is elected has
//!   the write. For this to hold, a server that has voted in a term takes no more commits from the primary of an earlier
//!   one ([`Node::may_apply`]): asked and written under the same lock as the vote.
//! - **A server that lost its disk** has forgotten what it voted for, and which commits it said it had. It asks all the
//!   others first (a candidate that it voted for is one of them), is of the latest term that they know, and doesn't vote
//!   or count until it has a copy from a primary of that term or a later one ([`Standing::Lost`]).
//! - **The beginning.** When no server knows of a term, the first of the list is the primary of term 1, with the
//!   database it has. Until a majority has a copy nothing is answered, so nothing can be lost to the others, which vote
//!   for that one before they have anything ([`Standing::New`]).
//! - **When too few are left**, or not all have come for the beginning, a person says which server's database they go on
//!   with ([`Standing::Chosen`]): servers that have none vote for it, without knowing what the missing ones do. Whoever
//!   has a later commit doesn't. As with any disk that is lost, the next one may only go once the rest are whole again.
//!   If it hears of a primary of a term between the last it knew of and the one it chose, the others weren't gone: they go
//!   on with theirs.
//! - **A database restored from a backup** is chosen as well, by the primary, whose last commit is made one of the new
//!   term, which is later than all. Should it not come to that, this server is one that lost its disk. So there must be
//!   a majority without it that has every commit that counts, before the old database goes.
//!
//! - **The servers change** while they run ([`ServerList`], a commit like any other), one at a time: any majority before
//!   shares a server with any majority after. A server goes by the list it has on its disk, whether that is settled or
//!   not. The primary counts by the new one from before it writes it, and until it is settled by the old one as well
//!   ([`Node::changing`]): only then may there be another change. A server votes for one that isn't in its list, and
//!   follows it: that one may be further on.
//!
//! Clocks are only needed for there to be a primary at all, and for how soon the old one knows that it isn't any more
//! ([`Node::lease`]): wrong ones lose nothing. But what was read from an old primary may then not be the latest.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::list::{Part, ServerList};

/// The part of a server's `after` for which a primary that it answered counts on its not voting: its clock may run
/// faster.
const LEASE: f64 = 0.9;

/// The last commit that a server has. The later one is the greater.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
pub(crate) struct Last {
    /// The term it was made in.
    pub(crate) term: u64,
    pub(crate) ts: u64,
}

/// What a server must not forget. On its disk before it says anything that follows from it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Ballot {
    /// The latest one it knows of.
    pub(crate) term: u64,
    /// Whom it voted for in this term.
    pub(crate) vote: Option<String>,
    pub(crate) standing: Standing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Standing {
    /// It has every commit that it said it had.
    Whole,
    /// It has, and as far as it knows no majority ever had one of them: the first server, at the beginning.
    Founder,
    /// A person said that its database is the one that counts, and no majority has had anything of it since. `after`: the
    /// latest term that it knew of. `restored`: it isn't the database it had, but one from a backup.
    Chosen { after: u64, restored: bool },
    /// It never had anything that counted: no majority of the others had, either.
    New,
    /// It lacks what it once had.
    Lost,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Message {
    /// Vote for me; as a trial: would you? `n`: to know the answer by.
    Ask {
        term: u64,
        last: Last,
        founder: bool,
        chosen: bool,
        trial: bool,
        n: u64,
    },
    Answer {
        term: u64,
        yes: bool,
        n: u64,
    },
    /// I'm the primary of this term. `at`: when it was sent, by its clock.
    Beat {
        term: u64,
        at: Duration,
    },
    /// `after`: for how long I vote for no other one.
    Beaten {
        term: u64,
        at: Duration,
        after: Duration,
    },
    /// I'm not the primary of this term any more: don't wait for me.
    Bye {
        term: u64,
    },
    /// I've no ballot: what do you know?
    Recall {
        n: u64,
    },
    Recalled {
        n: u64,
        term: Option<u64>,
        whole: bool,
        /// The servers, as its last commit has them.
        list: Option<(Last, ServerList)>,
    },
}

pub(crate) type Out = Vec<(String, Message)>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Role {
    /// No primary is known.
    Waiting,
    /// The primary of the term is this one.
    Following(String),
    Primary,
}

enum State {
    Waiting,
    Following(String),
    Asking {
        trial: bool,
        n: u64,
        term: u64,
        yes: BTreeSet<String>,
    },
    /// When each of the others was last heard of (as the time of what it answered), and until when it votes for no
    /// other, if it has been at all.
    Primary {
        heard: BTreeMap<String, (Duration, Option<Duration>)>,
    },
}

pub(crate) struct Node {
    me: String,
    /// As it is on its disk.
    list: ServerList,
    /// What the primary is about to write, or has, as the next one.
    coming: Option<ServerList>,
    after: Duration,
    ballot: Option<Ballot>,
    state: State,
    /// Until then it votes for nobody, and doesn't ask: there may be a primary.
    bound: Duration,
    /// Until then it doesn't ask: one that a person chose does.
    yields: Duration,
    /// When it asks next, or says again that it is the primary.
    next: Duration,
    /// For what `Recall` asked: each other server's term, if it has one, and whether it has a database that counts.
    recall: u64,
    recalled: BTreeMap<String, (Option<u64>, bool)>,
    /// The latest list of which an answer to that told.
    told: Option<(Last, ServerList)>,
    held: bool,
    /// The highest term of which its database has something.
    seen: u64,
    random: u64,
}

impl Node {
    /// `list`: the servers, as its database has them, or was told. `after`: without a word from the primary for this long, there is a
    /// vote. `ballot`: from the disk.
    pub(crate) fn new(
        me: &str,
        list: ServerList,
        after: Duration,
        ballot: Option<Ballot>,
        now: Duration,
        seed: u64,
    ) -> Node {
        let chosen = ballot.as_ref().is_some_and(|b| matches!(b.standing, Standing::Chosen { .. }));
        let mut node = Node {
            me: me.to_string(),
            list,
            coming: None,
            after,
            ballot,
            state: State::Waiting,
            // (It may have heard of a primary just before it was restarted.)
            bound: if chosen { now } else { now + after },
            yields: now,
            next: now,
            recall: 0,
            recalled: BTreeMap::new(),
            told: None,
            held: false,
            seen: 0,
            random: seed,
        };
        node.recall = node.random();
        node
    }

    /// Its database is from servers that had come to `term`: a term of theirs is never used again, whatever became of
    /// what they voted.
    pub(crate) fn seen(&mut self, term: u64) {
        self.seen = self.seen.max(term);
    }

    /// The servers, as this one goes by them.
    pub(crate) fn list(&self) -> &ServerList {
        &self.list
    }

    /// Its database has this list now.
    pub(crate) fn listed(&mut self, now: Duration, list: ServerList) {
        self.coming = None;
        self.list = list;
        let others = self.others();
        if let State::Primary { heard } = &mut self.state {
            heard.retain(|name, _| others.contains(name));
            for name in others {
                heard.entry(name).or_insert((now, None));
            }
        }
    }

    /// As the primary: before it writes this list. (What becomes of that isn't known if it isn't the primary any more:
    /// then [`listed`](Self::listed) with what the database has.)
    pub(crate) fn changing(&mut self, to: ServerList) {
        self.coming = Some(to);
    }

    pub(crate) fn is_changing(&self) -> bool {
        self.coming.is_some()
    }

    /// Those by which it counts.
    fn lists(&self) -> impl Iterator<Item = &ServerList> {
        std::iter::once(&self.list).chain(&self.coming)
    }

    /// Whether those that `are`, and this one, make a majority.
    fn quorum(&self, are: impl Fn(&str) -> bool) -> bool {
        self.lists().all(|list| list.quorum(|name| name == self.me || are(name)))
    }

    /// Up to which ts the commits of the primary are on the disks of a majority: `own` are its own, `acked` what each of
    /// the others said it has. `from`: the first commit of its term. Nothing counts before one of those does: an older
    /// commit that a majority has can still be lost, to a primary that never had it but later commits of its own.
    pub(crate) fn settled(&self, own: u64, acked: &BTreeMap<String, u64>, from: u64) -> Option<u64> {
        let has = |name: &str| match name == self.me {
            true => Some(own),
            false => acked.get(name).map(|ts| *ts.min(&own)),
        };
        let all: Option<Vec<u64>> = self.lists().map(|list| list.reached(has)).collect();
        all?.into_iter().min().filter(|ts| *ts >= from)
    }

    fn founder(&self) -> Option<&str> {
        self.list.servers.first().filter(|_| self.list.version == 0).map(|s| s.name.as_str())
    }

    /// All but this one.
    pub(crate) fn others(&self) -> BTreeSet<String> {
        let all = self.lists().flat_map(|list| &list.servers).map(|s| s.name.clone());
        all.filter(|name| *name != self.me).collect()
    }

    pub(crate) fn ballot(&self) -> Option<&Ballot> {
        self.ballot.as_ref()
    }

    pub(crate) fn term(&self) -> u64 {
        self.ballot.as_ref().map_or(0, |b| b.term)
    }

    pub(crate) fn role(&self) -> Role {
        match &self.state {
            State::Waiting | State::Asking { .. } => Role::Waiting,
            State::Following(primary) => Role::Following(primary.clone()),
            State::Primary { .. } => Role::Primary,
        }
    }

    /// As the primary: until when there can't be another one, because a majority votes for none ([`LEASE`]).
    pub(crate) fn lease(&self) -> Option<Duration> {
        let State::Primary { heard } = &self.state else { return None };
        let answered = |name: &str| match name == self.me {
            true => Some(Duration::MAX),
            false => heard.get(name).and_then(|(_, until)| *until),
        };
        let all: Option<Vec<Duration>> = self.lists().map(|list| list.reached(answered)).collect();
        all?.into_iter().min()
    }

    /// Whether it takes commits from the primary of `term`.
    pub(crate) fn may_apply(&self, term: u64) -> bool {
        self.whole().is_some_and(|b| b.term == term)
    }

    /// Whether a copy of the database from the primary of `term` may take the place of what it has.
    pub(crate) fn may_replace(&self, term: u64) -> bool {
        self.ballot.as_ref().is_some_and(|b| b.term == term)
    }

    /// The copy from the primary of this term is in place.
    pub(crate) fn filled(&mut self) {
        if let Some(ballot) = &mut self.ballot {
            ballot.standing = Standing::Whole;
        }
    }

    /// A majority has a commit of this primary's term. On the disk before anyone is told.
    pub(crate) fn founded(&mut self) {
        self.filled();
    }

    fn random(&mut self) -> u64 {
        // SplitMix64.
        self.random = self.random.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.random;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Up to a third of `after`, so that not all ask at the same time.
    fn spread(&mut self) -> Duration {
        let part = (self.random() % 1000) as f64 / 1000.0;
        self.after.mul_f64(part / 3.0)
    }

    fn all(&self, message: Message, out: &mut Out) {
        out.extend(self.others().into_iter().map(|to| (to, message.clone())));
    }

    fn whole(&self) -> Option<&Ballot> {
        self.ballot.as_ref().filter(|b| !matches!(b.standing, Standing::New | Standing::Lost))
    }

    /// Time has passed: to be called often, and before each [`hear`](Self::hear). `last`: the last commit it has. (Read after a call after which it isn't the primary any more: what
    /// it did as the primary counts until then.)
    pub(crate) fn tick(&mut self, now: Duration, last: Last, out: &mut Out) {
        if let State::Primary { heard } = &self.state {
            let there = |name: &str| heard.get(name).is_some_and(|(at, _)| now.saturating_sub(*at) < self.after);
            if !self.quorum(there) {
                self.step_down(now);
            } else if now >= self.next {
                self.beat(now, out);
            }
            return;
        }
        if now < self.next {
            return;
        }
        if self.ballot.is_none() {
            self.next = now + self.after / 5;
            self.all(Message::Recall { n: self.recall }, out);
        } else if self.whole().is_some() && !self.held {
            let mut from = self.bound.max(self.yields);
            if self.list.get(&self.me).is_none_or(|me| me.part != Part::Member) {
                // One that stays, if there can be one. (But this one may be the only one with the last commits, whose list
                // it is that says so, and then votes for no other. Its own vote only counts if it is in the list.)
                from += self.after;
            }
            if now >= from {
                self.ask(now, last, true, out);
            }
        }
    }

    /// Its database is another one now, from a backup ([`Standing::Chosen`]): the others are to vote again, of a
    /// term after `term`.
    pub(crate) fn choose(&mut self, now: Duration, last: Last, term: u64, out: &mut Out) {
        let (was, primary) = (self.term(), matches!(self.state, State::Primary { .. }));
        self.ballot = Some(Ballot {
            term: term.max(was + 1),
            vote: None,
            standing: Standing::Chosen { after: was, restored: true },
        });
        (self.bound, self.yields) = (now, now);
        // First so that they know, as long as they wait for the primary. Then they may vote.
        self.ask(now, last, true, out);
        if primary {
            self.all(Message::Bye { term: was }, out);
            self.ask(now, last, true, out);
        }
    }

    fn ask(&mut self, now: Duration, last: Last, trial: bool, out: &mut Out) {
        let Some(&Ballot { term, standing, .. }) = self.whole() else { return };
        let term = term + 1;
        if !trial {
            self.ballot = Some(Ballot { term, vote: Some(self.me.clone()), standing });
        }
        let n = self.random();
        self.state = State::Asking { trial, n, term, yes: BTreeSet::new() };
        self.next = now + self.after / 5 + self.spread();
        let (founder, chosen) = (standing == Standing::Founder, matches!(standing, Standing::Chosen { .. }));
        self.all(Message::Ask { term, last, founder, chosen, trial, n }, out);
    }

    fn step_down(&mut self, now: Duration) {
        self.state = State::Waiting;
        // (The others first: they may have a better way to a majority.)
        self.next = now + self.after / 5 + self.spread();
    }

    fn lead(&mut self, now: Duration, out: &mut Out) {
        self.state = State::Primary { heard: self.others().into_iter().map(|name| (name, (now, None))).collect() };
        self.beat(now, out);
    }

    fn beat(&mut self, now: Duration, out: &mut Out) {
        self.next = now + self.after / 10;
        self.all(Message::Beat { term: self.term(), at: now }, out);
    }

    /// Whether it lets others be the primary.
    pub(crate) fn hold(&mut self, held: bool) {
        self.held = held;
    }

    /// As the primary: stop being it, so that another one can be elected at once.
    pub(crate) fn resign(&mut self, now: Duration, out: &mut Out) {
        if let State::Primary { .. } = self.state {
            self.step_down(now);
            self.next = now + self.after;
            self.all(Message::Bye { term: self.term() }, out);
        }
    }

    /// Another one is the primary: its database is the one that counts.
    fn not_chosen(&mut self) {
        if let Some(ballot) = &mut self.ballot {
            ballot.standing = match ballot.standing {
                Standing::Founder | Standing::Chosen { restored: false, .. } => Standing::Whole,
                Standing::Chosen { restored: true, .. } => Standing::Lost,
                as_it_is => as_it_is,
            }
        }
    }

    /// There is a later term than its own.
    fn reached(&mut self, now: Duration, term: u64) {
        if let Some(ballot) = &mut self.ballot
            && term > ballot.term
        {
            ballot.term = term;
            ballot.vote = None;
            self.step_down(now);
        }
    }

    /// All others have said what they know, that is, all of the latest list that any of them has.
    fn recalled(&mut self, now: Duration, out: &mut Out) {
        if self.ballot.is_some() {
            return;
        }
        if let Some((_, list)) = &self.told
            && *list != self.list
        {
            self.list = list.clone();
        }
        if self.list.voters().any(|name| name != self.me && !self.recalled.contains_key(name)) {
            return;
        }
        let vote = Some(self.me.clone());
        match self.recalled.values().filter_map(|(term, _)| *term).max() {
            // It may have voted in that term.
            Some(term) => {
                // Had a majority ever had a commit, with this server but not the founder (which would know), the rest
                // of it would still be there. (Once they have changed, one had.)
                let founder = self.founder();
                let whole = self.recalled.iter().filter(|(name, (_, whole))| *whole && Some(name.as_str()) != founder);
                let new = founder.is_some() && whole.count() + 1 < self.list.majority();
                let standing = if new { Standing::New } else { Standing::Lost };
                self.ballot = Some(Ballot { term: term.max(self.seen), vote, standing });
            }
            None if self.founder() == Some(&self.me) => {
                self.ballot = Some(Ballot { term: self.seen + 1, vote, standing: Standing::Founder });
                self.lead(now, out);
            }
            None => {}
        }
        self.recalled.clear();
        self.recall = self.random();
    }

    /// `from` says something. (After a [`tick`](Self::tick), with `last` read after it: by that the primary whose time is
    /// up knows it.)
    pub(crate) fn hear(&mut self, now: Duration, last: Last, from: &str, message: Message, out: &mut Out) {
        if from == self.me {
            return;
        }
        let mut tell = |message| out.push((from.to_string(), message));
        match message {
            Message::Recall { n } => {
                let (term, whole) = (self.ballot.as_ref().map(|b| b.term), self.whole().is_some());
                // (Not one that a person chose, before the others go on with it: what it has may not be what counts.)
                let settled = self.ballot.as_ref().is_some_and(|b| b.standing == Standing::Whole);
                let list = settled.then(|| (last, self.list.clone()));
                tell(Message::Recalled { n, term, whole, list });
            }
            Message::Recalled { n, term, whole, list } => {
                if n == self.recall {
                    if let Some(list) = list
                        && self.told.as_ref().is_none_or(|(at, _)| list.0 >= *at)
                    {
                        self.told = Some(list);
                    }
                    self.recalled.insert(from.to_string(), (term, whole));
                    self.recalled(now, out);
                }
            }
            Message::Ask { term, last: theirs, founder, chosen, trial, n } => {
                let Some(ballot) = &self.ballot else {
                    if !chosen || now < self.bound {
                        return;
                    }
                    if !trial {
                        self.ballot = Some(Ballot { term, vote: Some(from.to_string()), standing: Standing::Lost });
                        self.step_down(now);
                    }
                    return out.push((from.to_string(), Message::Answer { term, yes: true, n }));
                };
                let fit = match ballot.standing {
                    Standing::Whole | Standing::Founder | Standing::Chosen { .. } => theirs >= last,
                    Standing::New => founder || chosen,
                    Standing::Lost => chosen,
                };
                let no = Message::Answer { term: ballot.term, yes: false, n };
                if chosen && fit && term > ballot.term {
                    self.yields = now + self.after;
                }
                if matches!(self.state, State::Primary { .. }) || now < self.bound || term < ballot.term {
                    // (It isn't told that there is a later term, unless there is.)
                    return tell(no);
                }
                if trial {
                    let yes = fit && term > ballot.term;
                    return tell(if yes { Message::Answer { term, yes, n } } else { no });
                }
                self.reached(now, term);
                let ballot = self.ballot.as_mut().expect("seen above");
                let yes = fit && ballot.vote.as_deref().is_none_or(|vote| vote == from);
                if yes {
                    ballot.vote = Some(from.to_string());
                    self.step_down(now);
                }
                out.push((from.to_string(), Message::Answer { term, yes, n }));
            }
            Message::Answer { term, yes, n } => {
                if !yes {
                    if self.ballot.as_ref().is_some_and(|b| term > b.term) {
                        self.reached(now, term);
                    }
                    return;
                }
                let State::Asking { trial, n: asked, term: of, yes: all } = &mut self.state else { return };
                if *asked != n || *of != term {
                    return;
                }
                all.insert(from.to_string());
                let (trial, all) = (*trial, all.clone());
                if !self.quorum(|name| all.contains(name)) {
                    return;
                }
                match trial {
                    true => self.ask(now, last, false, out),
                    false => self.lead(now, out),
                }
            }
            Message::Beat { term, at } => {
                let Some(ballot) = &self.ballot else { return };
                if term < ballot.term {
                    // (By that it knows.)
                    tell(Message::Beaten { term: ballot.term, at, after: Duration::ZERO });
                    if let Standing::Chosen { after, .. } = ballot.standing
                        && term > after
                        && !matches!(self.state, State::Primary { .. })
                    {
                        self.not_chosen();
                        self.step_down(now);
                    }
                    return;
                }
                self.reached(now, term);
                self.not_chosen();
                self.bound = now + self.after;
                let spread = self.spread();
                self.next = self.bound + spread;
                self.state = State::Following(from.to_string());
                out.push((from.to_string(), Message::Beaten { term, at, after: self.after }));
            }
            Message::Beaten { term, at, after } => {
                if term > self.term() {
                    return self.reached(now, term);
                }
                if let State::Primary { heard } = &mut self.state
                    && self.ballot.as_ref().is_some_and(|b| b.term == term)
                    && let Some(heard) = heard.get_mut(from)
                {
                    // (Theirs, which may be another `--primary-after` than this one's.)
                    let until = at.saturating_add(after.mul_f64(LEASE));
                    *heard = (at.max(heard.0), heard.1.max(Some(until)));
                }
            }
            Message::Bye { term } => {
                if term == self.term() && matches!(&self.state, State::Following(primary) if primary == from) {
                    self.state = State::Waiting;
                    self.bound = now;
                    let spread = self.spread();
                    self.next = now + spread / 4;
                }
            }
        }
    }
}
#[cfg(test)]
mod simulation;

#[cfg(test)]
mod tests {
    use super::*;

    /// All servers but the first have lost everything, and that one was told to begin anew.
    #[test]
    fn a_new_beginning_is_a_new_term() {
        let list = ServerList::begin(["a", "b", "c"].map(|name| (name, "")));
        let mut a = Node::new("a", list, Duration::from_secs(1), None, Duration::ZERO, 1);
        a.seen(7);
        let (last, mut out) = (Last { term: 7, ts: 100 }, Out::new());
        a.tick(Duration::ZERO, last, &mut out);
        let Some((_, Message::Recall { n })) = out.first().cloned() else { panic!("{out:?}") };
        for other in ["b", "c"] {
            a.hear(
                Duration::ZERO,
                last,
                other,
                Message::Recalled { n, term: None, whole: false, list: None },
                &mut out,
            );
        }
        assert_eq!((a.role(), a.term()), (Role::Primary, 8));
    }
}
