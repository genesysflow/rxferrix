//! What an org's database holds a copy of: the environment variables, and the user document of everyone who has used
//! the org.
//!
//! One function reads one database, at one ts: that is what makes a query's result reproducible, its reruns exact and
//! the query cache right. So an org's functions don't read the main database; what they need of it is in their own.
//! `ctx.env` and `ctx.auth.user(&ctx.db)` (the clients' `useCurrentUser`) work as on the main database, and an org's
//! documents can refer to a user (`Id<User>`: the same id in every database) whose name a query then looks up.
//!
//! The copies are made as an org is opened, before anything runs in it; then a user's as they first come in; and
//! whenever the main database changes one of either, a moment later in every open org. A closed org has the old copies
//! until it is opened again. Variables stay sealed with the main database's key.

use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex};

use anyhow::Context as _;
use futures::StreamExt;
use serde_json::{Map, Value};

use crate::auth::tables::User;
use crate::env::EnvVar;
use crate::id::DocId;
use crate::prelude::*;
use crate::runtime::{App, Identity, WeakApp};
use crate::schema::{BY_ID, CREATION_TIME_FIELD, ID_FIELD, Table};

/// The state of an open org's copies ([`super::OrgOf`]).
#[derive(Default)]
pub(crate) struct Mirror {
    /// One refresh at a time: the main database is read inside, so what the last one writes is the newest.
    one: tokio::sync::Mutex<()>,
    /// Whose document is copied, or was looked for.
    users: Mutex<HashSet<DocId>>,
}

impl Mirror {
    fn users(&self) -> std::sync::MutexGuard<'_, HashSet<DocId>> {
        self.users.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// A document as it is stored: its id, fields and creation time.
type Copy = (DocId, Map<String, Value>, f64);

fn copy_of<T: Table + serde::Serialize>(doc: &Doc<T>) -> crate::Result<Copy> {
    let Value::Object(mut fields) = serde_json::to_value(doc)? else { anyhow::bail!("a document is an object") };
    fields.remove(ID_FIELD);
    fields.remove(CREATION_TIME_FIELD);
    Ok((doc.id.doc_id(), fields, doc.creation_time))
}

async fn all<T: Table + serde::Serialize>(db: &crate::QueryDb) -> crate::Result<Vec<Copy>> {
    db.query::<T>().collect().await?.iter().map(copy_of).collect()
}

/// Bring the copies in the org `app` up to date, with those of `more` users.
pub(super) async fn refresh(app: &App, more: &[DocId]) -> crate::Result<()> {
    let Some(org) = &app.options().org else { return Ok(()) };
    let main = org.main.upgrade().context("the server is stopping")?;
    let _one = org.mirror.one.lock().await;
    let (env, users) = app.read(|db| async move { Ok((all::<EnvVar>(&db).await?, all::<User>(&db).await?)) }).await?;
    let wanted: BTreeSet<DocId> = users.iter().map(|(id, ..)| *id).chain(more.iter().copied()).collect();
    let ids = wanted.clone();
    let (main_env, main_users) = main
        .read(|db| async move {
            let mut users = Vec::new();
            for id in ids {
                if let Some(doc) = db.get(Id::<User>::from_doc_id(id)).await? {
                    users.push(copy_of(&doc)?);
                }
            }
            Ok((all::<EnvVar>(&db).await?, users))
        })
        .await?;
    let (mut put, mut gone) = (Vec::new(), Vec::new());
    for (table, now, then) in [(EnvVar::NAME, main_env, env), (User::NAME, main_users, users)] {
        // Before the new ones: a variable removed and set again has another id and the same name.
        gone.extend(then.iter().filter(|old| !now.iter().any(|new| new.0 == old.0)).map(|old| (table, old.0)));
        put.extend(now.into_iter().filter(|new| !then.contains(new)).map(|new| (table, new)));
    }
    if !put.is_empty() || !gone.is_empty() {
        let txn = app.db().begin_write_as("copies of the main database's users and variables").await?;
        let catalog = app.db().catalog();
        let written = txn.with_state(|state| {
            for (table, id) in gone {
                state.delete(&*catalog.table(table)?, id)?;
            }
            for (table, (id, fields, at)) in put {
                state.put_imported(&*catalog.table(table)?, id, fields, Some(at), true, |_| Ok(()))?;
            }
            Ok(())
        });
        if let Err(e) = written {
            txn.rollback();
            return Err(e);
        }
        txn.commit_with(|_, _| Ok(())).await?;
    }
    org.mirror.users().extend(wanted);
    Ok(())
}

/// `identity` uses the org `app` (nothing for another app): its user's document is there from now on.
pub(crate) async fn welcome(app: &App, identity: &Identity) -> crate::Result<()> {
    let (Some(org), Some(user)) = (&app.options().org, &identity.user_id) else { return Ok(()) };
    let Ok(user) = DocId::decode(user) else { return Ok(()) };
    if org.mirror.users().contains(&user) {
        return Ok(());
    }
    refresh(app, &[user]).await
}

/// Pass the main database's changes on to the open orgs, for as long as it is there.
pub(super) async fn follow(registry: Arc<super::Registry>, main: WeakApp) {
    let Some(app) = main.upgrade() else { return };
    let mut commits = app.db().write_log().subscribe();
    let mut after = *commits.borrow_and_update();
    drop(app);
    // Ends with the database (nothing here keeps it).
    while commits.changed().await.is_ok() {
        let latest = *commits.borrow_and_update();
        let Some(app) = main.upgrade() else { return };
        let catalog = app.db().catalog();
        let by_id = |table: &str| {
            let table = catalog.table(table).ok()?;
            table.indexes.iter().find(|index| index.name == BY_ID).map(|index| index.id)
        };
        let (Some(env), Some(users)) = (by_id(EnvVar::NAME), by_id(User::NAME)) else { return };
        // `None`: the log doesn't go back that far, so anything may have changed.
        let changed = app.db().write_log().entries_between(after, latest).map(|entries| {
            let written = |index| entries.iter().flat_map(|e| &e.writes).filter(move |(i, _)| *i == index);
            let users: HashSet<Vec<u8>> = written(users).map(|(_, key)| key.clone()).collect();
            (written(env).next().is_some(), users)
        });
        after = latest;
        if matches!(&changed, Some((false, users)) if users.is_empty()) {
            continue;
        }
        let concerns = |org: &App| match (&changed, &org.options().org) {
            (Some((false, users)), Some(of)) => of.mirror.users().iter().any(|id| users.contains(&id.0[..])),
            _ => true,
        };
        // One that is being opened is waited for: it may have read the main database just before the change.
        let slots: Vec<_> = registry.slots().values().cloned().collect();
        futures::stream::iter(slots)
            .for_each_concurrent(super::PARALLEL, |slot| async move {
                if let Some(open) = &*slot.open.read().await
                    && concerns(&open.app)
                    && let Err(e) = refresh(&open.app, &[]).await
                {
                    tracing::error!(org = &*slot.name, "copying the main database's changes failed: {e:#}");
                }
            })
            .await;
    }
}
