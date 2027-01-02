# A database per organization

In an app for businesses, each customer usually sees only its own data. Such an app can give each of them, here called an organization or *org*, a database of its own. Then:

- **An org's functions see only its data.** Nothing has to be filtered by organization, so no forgotten filter can show one customer the data of another.
- **Orgs don't wait for each other.** Each database has its own writer.
- **Orgs can be on different servers,** and [move between them](#several-servers) while they are used. That is how writes scale.
- **Each has its own backups, logs, files and jobs.** Deleting an org deletes them.

It isn't for an app whose users mostly share data with everyone, and a query can't read several orgs at once.

## Two kinds of database

The *main* database has the accounts, the sessions, the settings, and what your app keeps about its orgs, such as who belongs to which. Each org's database has everything else. Both have the same tables: which are used where is up to you.

A function runs in the main database, unless it is marked with `org`:

```rust
use rxferrix::auth::User;
use rxferrix::orgs::OrgsConfig;
use rxferrix::prelude::*;

/// In the main database: who belongs to which org.
#[table(name = "members")]
#[index(by_org_user = [org, user])]
pub struct Member {
    pub org: String,
    pub user: Id<User>,
}

/// In each org's database.
#[table(name = "tasks")]
pub struct Task {
    pub text: String,
}

/// Who may use an org. It is asked for every connection, and again when what it read changes.
#[query]
pub async fn can_open(ctx: &QueryCtx, org: String) -> Result<bool> {
    let Some(user) = ctx.auth.user_id() else { return Ok(false) };
    Ok(ctx.db.query::<Member>().by(Member::by_org_user, (org, user)).first().await?.is_some())
}

#[mutation]
pub async fn create_org(ctx: &MutationCtx, SignedIn(user): SignedIn, name: String) -> Result<()> {
    ctx.orgs.create(&name).await?;
    ctx.db.insert(Member { org: name, user }).await?;
    Ok(())
}

#[query(org)]
pub async fn tasks(ctx: &QueryCtx) -> Result<Vec<Doc<Task>>> {
    ctx.db.query::<Task>().take(100).await
}

fn main() -> rxferrix::Result<()> {
    RxFerrix::new().orgs(OrgsConfig::new::<can_open>()).run()
}
```

An org's name has 1 to 63 lowercase letters, digits, and dashes. `ctx.orgs.delete(&name)` deletes an org with its database and files.

## Connect a client

Each org has an address of its own, `/api/orgs/<name>`, which is used like that of a server:

Users sign in once, to the app, and the session is good for every org that `can_open` lets them into. So only the main client signs in. Once it has, make a client for the org, and give it the main one's token:

```ts
import { RxFerrixClient, getAuth } from "@rxferrix/client";

const main = new RxFerrixClient("https://app.example.com");
const auth = getAuth(main);

// When someone is signed in and has chosen an org:
const acme = new RxFerrixClient("https://app.example.com/api/orgs/acme");
acme.setAuth(({ forceRefresh }) => auth.getAccessToken({ forceRefresh }));
```

Don't use `getAuth(acme)`: it would look for a session of its own. Functions marked `org` are called through the org's client, the others through the main one. When someone signs out or is no longer let in, the org refuses their calls. Close its client (`acme.close()`) when they sign out or go to another org.

In an org's functions, `ctx.auth` and `ctx.env` work as usual. `ctx.auth.user(&ctx.db)` reads a copy of the user, which is kept up to date while the org is open. Anything else in the main database has to be passed as an argument or copied. An action reaches an org with `ctx.org_app(&name)`, and a [custom route](/operations/deploying#add-http-routes-or-startup-services) with `app.org_app(&name)`: that is server code, so check access yourself.

## Many orgs

An org's database is opened when someone uses it, which takes some milliseconds, and closed after 5 minutes without use (`OrgsConfig::idle`). Its jobs and crons run on time either way. At most 1,000 are open at once on a server (`OrgsConfig::max_open`): past that, the one that was unused for longest is closed first.

Administrators find the orgs on the dashboard under **Orgs**. Each has its own data, jobs, logs, and backups there.

[Backups and replication](/operations/backups) cover the orgs too, each by itself.

## Several servers

With [several servers](/operations/several-servers), each org is on one of them, which does its reads and writes. Clients can go to any server, which passes them on. A new server gets orgs once it has joined, and one that is to leave gives its own away first.

An org **moves while it is used.** The new server gets a copy, then the commits made meanwhile. Only the last step pauses the org, usually for less than a second: clients connect again by themselves, and their calls wait. On the dashboard, move one org with **Move to…**, or empty a server with **Drain**.

If the server that has the org can't be reached, calls over plain HTTP fail with status 503 and one of these codes:

- `org_unavailable`: the call did not run, or only read. Try it again.
- `org_lost`: the connection broke before the answer came. A mutation or an action may have run, so look before you repeat it. Mutations sent through the client library don't need this: they run once.

### Relieve busy servers

By itself, an org stays where it is. To have the servers even out how busy they are:

<!-- snippet: before
use super::*;
-->

```rust
use rxferrix::orgs::{Balance, OrgsConfig};

fn config() -> OrgsConfig {
    OrgsConfig::new::<can_open>().balance(Balance::default())
}
```

When more than 70% of a server's processors are in use and another server is much less busy, one org moves there. Then the servers wait a minute to see what it did. The fields of `Balance` change these numbers.

### Quiet servers for some orgs

Start some servers in a group of their own, for example with few orgs on each:

```sh
./my-app serve … --server-group quiet --server-max-orgs 5
```

Then put an org there from a mutation, such as when a customer changes their plan:

```rust
#[internal_mutation]
pub async fn upgrade(ctx: &MutationCtx, org: String) -> Result<()> {
    ctx.orgs.set_group(&org, Some("quiet")).await
}
```

It moves there while it is used, within seconds if there is room. `None` moves it back to the others. With `--server-max-orgs 1`, an org has a server to itself. For [failover](#go-on-when-a-server-fails), give a group two servers: a copy goes to one of another group only if its own has no other.

### Go on when a server fails

By default, an org is down while its server is. To keep a second copy of each on another server:

```rust
use rxferrix::orgs::{Failover, OrgsConfig};

fn config() -> OrgsConfig {
    OrgsConfig::new::<can_open>().failover(Failover::default())
}
```

A write is answered once both servers have it on disk. When nothing is heard of a server for 10 seconds (`Failover::after`), the servers with the copies take over its orgs, with every write that was answered. Each of them then gets a new copy elsewhere.

- **A copy isn't dropped before there is another one:** not when its server leaves, not when the org moves.
- **An org without a complete copy waits for its server.** That is so for a new org for a moment, and after a failure until the next copy is made. The dashboard shows "copying to" then.
- **The primary's orgs aren't covered,** because the primary decides who takes over. So with failover, it gives its orgs to other servers of their group if there are any. If the primary fails, another one is elected first.

## Limits

- All orgs share one version of the app and the same tables. When these change, each database is changed as it is opened.
- One org is never split: its writes go through one writer on one server.
- Two orgs can't be read or written in one transaction, nor an org and the main database. Use an action, or have a scheduled job repeat what failed.
- To restore the main database from a backup means that it lists the orgs as they were then. With several servers, this is refused.
