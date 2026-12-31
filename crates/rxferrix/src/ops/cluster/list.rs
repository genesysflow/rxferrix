//! Which servers there are. The list is a document of the main database: a change of it is a commit like any other,
//! which every server gets, and which is lost with those it was made after. What `serve --servers` says is only where
//! they begin.
//!
//! A new server is *joining* first: it follows the primary, and counts for nothing. Once it has everything it becomes a
//! *member*, which votes, and whose disk counts. One that is to go is *leaving* until its orgs are elsewhere, and another
//! server is the primary. (`super::members` does the one after the other.)

use serde::{Deserialize, Serialize};

use crate::prelude::*;

/// The servers that elect a primary among them: one document. (A server uses the list it has on its disk, settled or
/// not: see `super::votes`.)
#[table(name = "_server_list")]
#[derive(PartialEq, Eq, Default)]
pub struct ServerList {
    // One more with every change. 0: as `--servers` had it, when they began.
    pub version: u32,
    pub servers: Vec<ListedServer>,
    // So that one that was away learns what became of it.
    pub removed: Vec<RemovedServer>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[ts(crate = "::rxferrix::__private::ts_rs")]
pub struct ListedServer {
    pub name: String,
    /// Where the others reach it.
    pub address: String,
    /// Tells its data directory from another one of a server with the same name. `None`: it hasn't said it yet.
    pub id: Option<String>,
    pub part: Part,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "lowercase")]
#[ts(crate = "::rxferrix::__private::ts_rs")]
pub enum Part {
    /// It gets everything, and counts for nothing.
    Joining,
    Member,
    /// A member that is to go.
    Leaving,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[ts(crate = "::rxferrix::__private::ts_rs")]
pub struct RemovedServer {
    pub name: String,
    pub id: Option<String>,
}

/// How many of the removed servers are remembered.
const REMOVED: usize = 100;

/// Whether the server `name` is joining, by the list in `db`.
pub(crate) async fn is_joining(db: &QueryDb, name: &str) -> crate::Result<bool> {
    let list = db.query::<ServerList>().first().await?;
    Ok(list.is_some_and(|list| list.get(name).is_some_and(|s| s.part == Part::Joining)))
}

/// Whether the server `name` is to go, by the list in `db`.
pub(crate) async fn is_leaving(db: &QueryDb, name: &str) -> crate::Result<bool> {
    Ok(db.query::<ServerList>().first().await?.is_some_and(|list| list.is_leaving(name)))
}

impl ServerList {
    pub(crate) fn begin<'a>(servers: impl IntoIterator<Item = (&'a str, &'a str)>) -> ServerList {
        let listed = |(name, address): (&str, &str)| ListedServer {
            name: name.to_string(),
            address: address.to_string(),
            id: None,
            part: Part::Member,
        };
        ServerList { version: 0, servers: servers.into_iter().map(listed).collect(), removed: Vec::new() }
    }

    pub(crate) fn get(&self, name: &str) -> Option<&ListedServer> {
        self.servers.iter().find(|s| s.name == name)
    }

    /// Those that vote, and whose disks count.
    pub(crate) fn voters(&self) -> impl Iterator<Item = &str> {
        self.servers.iter().filter(|s| s.part != Part::Joining).map(|s| s.name.as_str())
    }

    pub(crate) fn votes(&self, name: &str) -> bool {
        self.voters().any(|voter| voter == name)
    }

    pub(crate) fn is_leaving(&self, name: &str) -> bool {
        self.get(name).is_some_and(|s| s.part == Part::Leaving)
    }

    pub(crate) fn majority(&self) -> usize {
        self.voters().count() / 2 + 1
    }

    /// Whether those that `are` make a majority.
    pub(crate) fn quorum(&self, are: impl Fn(&str) -> bool) -> bool {
        self.voters().filter(|name| are(name)).count() >= self.majority()
    }

    /// The highest that a majority reaches.
    pub(crate) fn reached<T: Ord>(&self, by: impl Fn(&str) -> Option<T>) -> Option<T> {
        let mut all: Vec<T> = self.voters().filter_map(by).collect();
        all.sort_unstable_by(|a, b| b.cmp(a));
        let last = self.majority() - 1;
        (last < all.len()).then(|| all.swap_remove(last))
    }

    pub(crate) fn are(&self, part: Part) -> String {
        let are = self.servers.iter().filter(|s| s.part == part);
        are.map(|s| s.name.as_str()).collect::<Vec<_>>().join(",")
    }

    /// The names of those that vote, in order.
    pub(crate) fn names(&self) -> String {
        self.voters().collect::<Vec<_>>().join(",")
    }

    fn next(&self, change: impl FnOnce(&mut ServerList)) -> ServerList {
        let mut next = self.clone();
        next.version += 1;
        change(&mut next);
        next
    }

    pub(crate) fn with(&self, name: &str, change: impl FnOnce(&mut ListedServer)) -> ServerList {
        self.next(|list| {
            if let Some(server) = list.servers.iter_mut().find(|s| s.name == name) {
                change(server);
            }
        })
    }

    /// With what these servers say of themselves: their data directories and addresses. `None`: that is what it has.
    pub(crate) fn telling(&self, says: &[(String, String, String)]) -> Option<ServerList> {
        let next = self.next(|list| {
            for (name, id, address) in says {
                if let Some(server) = list.servers.iter_mut().find(|s| s.name == *name) {
                    (server.id, server.address) = (Some(id.clone()), address.clone());
                }
            }
        });
        (next.servers != self.servers).then_some(next)
    }

    pub(crate) fn joined_by(&self, name: &str, address: &str, id: &str) -> ServerList {
        self.next(|list| {
            list.servers.push(ListedServer {
                name: name.to_string(),
                address: address.to_string(),
                id: Some(id.to_string()),
                part: Part::Joining,
            });
        })
    }

    pub(crate) fn without(&self, name: &str) -> ServerList {
        self.next(|list| {
            let Some(at) = list.servers.iter().position(|s| s.name == name) else { return };
            let gone = list.servers.remove(at);
            list.removed.push(RemovedServer { name: gone.name, id: gone.id });
            let many = list.removed.len().saturating_sub(REMOVED);
            list.removed.drain(..many);
        })
    }

    /// Whether the server with that data directory was one of them, and isn't any more. (Not by its name: another one may
    /// have that by now, of which this list, if it is an old one, doesn't know.)
    pub(crate) fn has_removed(&self, id: &str) -> bool {
        self.removed.iter().any(|r| r.id.as_deref() == Some(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_a_majority_reaches() {
        let list = |n: usize| ServerList::begin(["a", "b", "c", "d", "e"][..n].iter().map(|name| (*name, "")));
        let at = |all: &[u64], name: &str| all.get((name.as_bytes()[0] - b'a') as usize).copied();
        assert_eq!(list(3).reached(|name| at(&[9, 4, 7], name)), Some(7));
        assert_eq!(list(4).reached(|name| at(&[9, 4, 7, 5], name)), Some(5));
        assert_eq!(list(5).reached(|name| at(&[9, 4], name)), None);
        // One that is joining counts neither as one of them nor as one that has it.
        let four = list(3).joined_by("d", "", "id");
        assert_eq!((four.majority(), four.reached(|name| at(&[9, 4, 7, 9], name))), (2, Some(7)));
        assert!(!four.quorum(|name| ["a", "d"].contains(&name)));
        let four = four.with("d", |d| d.part = Part::Member);
        assert_eq!((four.majority(), four.version), (3, 2));
    }

    #[test]
    fn a_removed_server_is_known() {
        let list = ServerList::begin([("a", ""), ("b", ""), ("c", "")]).joined_by("d", "", "old");
        assert!(!list.has_removed("old") && !list.has_removed("x"));
        let without = list.without("d");
        // Another disk is another server; and it can come back as one.
        assert!(without.has_removed("old") && !without.has_removed("new"));
        let again = without.joined_by("d", "", "new");
        assert!(again.has_removed("old") && !again.has_removed("new"));
    }
}
