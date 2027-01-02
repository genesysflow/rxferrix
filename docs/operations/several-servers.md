# Several servers

Three or more servers can run one app together. One of them, the *primary*, does the writing. When it crashes, loses its disk, or can't be reached, the others elect a new one within seconds, and no write that was answered is lost. Each server has a copy of everything, so they need no shared disk and no other service.

Use this when a machine that fails must not stop the app. If you only need more CPU for queries, [read-only followers](/operations/followers) are simpler and work with two machines. [Scale an app](/operations/scaling) compares them.

## Start them

Give each server a name, and the same list to all of them. Three on different machines:

```sh
./my-app serve --dir /var/lib/my-app --http 0.0.0.0:8090 \
  --public-url https://app.example.com \
  --servers a=a.internal:8091,b=b.internal:8091,c=c.internal:8091 \
  --server-name a
```

On the others, only `--server-name` differs. Before the first start, copy the first server's `auth_secret.key` into the data directory of each: it proves that they belong together, and encrypts what they send each other. (Run `./my-app serve` once by itself to have one made.) Whoever has that file can sign in as any user, so copy it over a secure channel, and [replace it](/operations/server-key#several-servers-or-followers) if a server is stolen. Let only the servers reach port 8091.

- **An app that has data already** becomes the first server of the list. The others start with an empty data directory and copy it. A server that has a database of its own and isn't the first refuses to start.
- **All must come once** before anything is answered, because an empty server can't know what a missing one has. To begin without waiting, see [below](#when-most-of-them-are-lost).
- **Use host names** in the list. They are looked up again for each connection, so a machine can get another address without a restart. With plain addresses, restart only the server that moved, with `--server-address` and its new address: it tells the others.

A load balancer can send any request to any server. Queries and subscriptions are answered where they arrive; everything else goes to the primary and back, as with [followers](/operations/followers#what-the-primary-does).

### The first administrator

For the dashboard, open the link that the primary prints when it starts (`…/_/setup#token=…`), while there is no administrator. It works through any server, once, and until another server becomes the primary, which prints its own. On Kubernetes:

```sh
kubectl logs -l app=rxferrix --tail=-1 --prefix | grep /_/setup
```

If this shows several, take the last one of the server that `servers list` calls `primary`. Only that one works.

## What is guaranteed

- **A write that was answered is kept** as long as fewer than half of the servers lose their disk: one of three, two of five. The primary answers a write, and shows it to anyone, only when more than half of the servers have it on disk. That costs a trip to the nearest of them.
- **There is one primary at a time.** One that is cut off from the others, or stood still for a while, answers neither writes nor queries from what it has once another may have taken its place.
- **Other servers may be a moment behind.** A query on a server that isn't the primary shows the data after some commit, usually milliseconds old. A client sees its own writes on the server it is connected to, as the client library always does. One that makes separate HTTP requests needs a load balancer that keeps sending it to the same server. While a server can't reach a primary, it goes on answering queries from what it has, and `/api/health` turns 503 after `--follow-stale-after`.
- **A full disk** on the primary counts as a failure: another server takes its place, and it stops. It can't take part again before there is space.
- **More than half of the servers must be there** for writes. With three, one can be away; with five, two. Two servers can't do this: neither could tell whether the other one is gone or only can't be reached.

These rest on disks that keep what they were told to keep, and on not putting an old copy of a server's data directory (a machine snapshot) back into use. To go back in time, [restore a backup](#restore-a-backup). Queries on the primary also rest on clocks that run at about the same speed, to within a few percent, and that go on while a machine is paused: a virtual machine whose clock stands still during a pause can answer a query from old data in the moment it wakes up.

`--primary-after` (default 5 seconds) is how long a primary may be silent before the others elect another one. Give all servers the same. Too short a time loses nothing, but makes the primary change when it was only slow.

## What happens when

| | |
| --- | --- |
| **The primary stops as usual** | It hands over its last commits, and another is elected at once. |
| **The primary crashes** | Another one is elected after `--primary-after`. Writes through the client library wait and then run once. Other requests wait up to 5 seconds and then fail with `primary_unavailable`, or with `primary_lost` at once if they may have run. |
| **The primary is cut off from the others** | It stops being the primary after `--primary-after`, and the others elect one of them. Scheduled actions it was running are told to stop (`ctx.is_canceled()`) and aborted within a second. The new primary starts those with retries left again, and marks the others as failed. What they had already sent to other services can't be taken back, so use [idempotency keys](/guide/scheduler#understand-execution-and-retries). Actions that clients called aren't stopped. |
| **A server was away for a while** | It gets the commits it lacks. After more than `--follower-grace` (1 hour), or when it lacks more than `--follower-max-pending` (1 GB), it copies the whole database again. Both happen by themselves. |
| **A server lost its disk** | Give it an empty data directory with `auth_secret.key` and start it under the same name. It copies everything, and doesn't vote until it has. If there is no primary just then, it also waits until every other server has been there once, because it can't know what they have. |
| **More than half are away** | Nothing is written until enough are back. Nothing is lost. |
| **More than half lost their disks** | [Say which one counts.](#when-most-of-them-are-lost) |

## When most of them are lost

If more than half of the servers lost their disks, or aren't coming back, the rest won't go on by themselves: a missing server might have writes that they lack. Decide it yourself. Stop the servers that are left, and see what each one has:

```sh
./my-app servers begin --dir /var/lib/my-app
# This server's last commit is 48210, from 20261230T091244.120Z (term 7). A later term is newer, then a later commit.
```

On the one with the latest, run it again with `--yes`, and start all of them, with the same arguments as before:

```sh
./my-app servers begin --dir /var/lib/my-app --yes
```

They go on with the servers there were last, which it prints, whatever `--servers` said when they first began. Those with a new disk keep their names. If you want to go on with others instead, start this one with a `--servers` that lists them.

The others copy it. Writes that only the lost servers had are gone. Don't do this while more than half still work: they go on without help.

The same command starts the servers for the first time while some are missing. Run it on the one with the data.

## Add or remove servers

`--servers` only says who begins. After that the servers keep the list themselves, and it changes while they run. Clients and the other servers don't notice, and no other server needs a restart or another command line.

The dashboard's **Servers** page shows them all and does both. The commands below do the same.

**To add one,** copy `auth_secret.key` into an empty data directory on the new machine, and start the same version of the app there with `--join` and the address of any server:

```sh
./my-app serve --dir /var/lib/my-app --http 0.0.0.0:8090 \
  --public-url https://app.example.com \
  --join a.internal:8091 \
  --server-name d --server-address d.internal:8091
```

It copies the database while the others go on, and they don't wait for it. It does use their disks and network: in a test with all servers on one laptop, copying 1.4 GB took 14 to 34 seconds, in which a write took 7 to 9 ms instead of 6, and once for each copy about half a second. Once it has everything it votes and counts like them. Then point the load balancer to it: `/api/health` answers 200 when it is ready. If the app writes more than `--follower-max-pending` (1 GB) while a large database is copied, it starts copying again and again: raise that on all servers first. The command line can stay as it is, `--join` does nothing after that. Give several addresses, separated by commas, if one may be away.

Where all servers have to share one command line, as in a container setup, give the new one the same `--servers` as the others, and its `--server-name` and `--server-address`. A server that isn't in that list joins those that are.

**To remove one,** run this wherever a server's data directory is, also that of the one to go:

```sh
./my-app servers remove b --dir /var/lib/my-app
```

Take it out of the load balancer first. Its organizations [move to other servers](#a-database-per-organization) if it has any, another server becomes the primary if it was that, and then it stops by itself, with exit code 0. A supervisor that starts it again (`Restart=always`) gets an error that says it was removed: stop the service there. The command waits until that is done and says what it waits for. The removal goes on without it, and `--cancel` ends it. To start a server on that machine again, use an empty data directory and `--join`.

**To replace one that is gone for good,** add the new one and remove the old one, which need not be there. Or start the new one under the old name, with an empty data directory: that is a server that [lost its disk](#what-happens-when).

**To see them,** run `servers list`:

```sh
./my-app servers list --dir /var/lib/my-app
# a                a.internal:8091              primary
# b                b.internal:8091              up to date
# c                c.internal:8091              not there
# d                d.internal:8091              there, without everything yet, joining (it gets its copy)
```

- **Three must stay.** Removing one of three is refused: add another one first. Use an odd number: with four, as with three, only one can be away.
- **One after another** is how changes are made. More than half of the servers must be there, before the change and after it. Otherwise it waits.
- **A pause of writes** only comes when the primary itself is removed, for as long as it takes to elect another one, as when it stops.
- **`--dir` needs only `auth_secret.key`** if you say with `--at a.internal:8091` where a server is, so both commands work from any machine that reaches them.

### A database per organization

In an app where [each organization has a database of its own](/guide/organizations), a new server gets some once it has joined. One that is to go gives its own away first, a few at a time, and each goes on being used while it moves. If it isn't there, its organizations can't move, unless the app keeps copies of them on other servers (`OrgsConfig::failover`): start it again, and it leaves once they have moved. The copies that a leaving server keeps for others are made on another one first, and only then does it leave. So every organization goes on having two copies. An organization moves only to a server of its group, so there has to be another one in it.

## On Kubernetes

[`deploy/k8s-servers`](https://github.com/genesysflow/rxferrix/tree/master/deploy/k8s-servers) runs three servers as a StatefulSet, each with a volume of its own, on different nodes. They share no storage. Set your image in `kustomization.yaml` and your address in `rxferrix.yaml`, then make the key once and apply:

```sh
(umask 077; openssl rand -hex 64 > auth_secret.key)
kubectl create secret generic rxferrix-key --from-file=auth_secret.key
kubectl apply -k deploy/k8s-servers
kubectl exec rxferrix-0 -- /app servers list --dir /data
```

Keep a copy of `auth_secret.key` in a safe place. For an app that has data already, make the secret from its own key, create an administrator with the [setup link](#the-first-administrator), and upload a backup of the app on the dashboard's **Backups** page.

**More servers:** scale it. The new pods copy the data and join.

```sh
kubectl scale statefulset rxferrix --replicas=5
```

**Fewer:** Kubernetes always stops the pod with the highest number. Have that one leave first, here or on the dashboard, then scale, one at a time:

```sh
kubectl exec rxferrix-0 -- /app servers remove rxferrix-4 --dir /data
kubectl scale statefulset rxferrix --replicas=4
kubectl delete pvc data-rxferrix-4
```

If you only scale down, the pod counts as a server that is away, and comes back with its data when you scale up again. Delete the volume of a server that has left: it can't join again with that.

**A node or its disk is gone for good:** its pod waits for its volume, which was on that node. Delete both, and it starts on another node with an empty volume, copies the data, and counts again:

```sh
kubectl delete pvc data-rxferrix-1 --wait=false
kubectl delete pod rxferrix-1 --force
```

**A new version:** `kubectl set image statefulset/rxferrix app=ghcr.io/you/my-app:v2` replaces one server after another. If the new version has other tables, indexes, or another version of RxFerrix, this stops after the first one, because it [can't follow the others](#update-the-app). Then replace all of them at once, which pauses the app (for about 10 seconds in a small test):

```sh
kubectl delete pod -l app=rxferrix --wait=false
```

## Update the app

Stop, replace, and start one server after another, the primary last. `--takeover` isn't available, as the others go on meanwhile.

If only functions changed, writes pause for a moment when the primary changes. If tables, indexes, or RxFerrix itself changed, servers of the old and the new version can't follow each other: the new version takes over once more than half of the servers run it, and each server then copies the database once. Until then writes wait, so don't leave a long time between the servers.

## Restore a backup

Choose it in the dashboard, as [with one server](/operations/backups), and then **Restore now**. The primary puts it in place and the others copy it, whatever they had. It is refused while too few of the others are up to date, because if it went wrong they would need to have everything.

With all servers stopped, `./my-app restore <archive>` on any one of them does the same. Start that one first, then the others: they go on with what it has. (Without it, they would go on with what they had.)

In an app with a database per organization, this is refused for the main database: an old one says of each organization that it is where it was back then.

Copies on other servers are no backup: a mistake is copied too. `--backup-every` and `--replicate-to` run on whichever server is the primary, so give them a [destination](/operations/backups) that all can reach, such as S3.

## What each server has

- **The database, signed-in users, jobs, and the job history** are on every server. Jobs, crons, and `on_start` hooks run on the primary only, so an `on_start` hook runs again each time another one is elected.
- **Stored files** are in every data directory. Large files are sent ahead, and each write that adds a file waits until enough servers have the file too. With `--storage s3://…` they are in the bucket only.
- **The analytics copy** (`--olap`) is made on each server from its own data.
- **Logs** stay on the server where a function ran. The dashboard shows those of the primary. Collect the output of each process for all of them.

`--followers` and `--follow` can't be combined with `--servers`. For more query capacity, [add servers](#add-or-remove-servers); up to five or seven are reasonable, as every one of them applies every write.
