# Scale an app

One server goes a long way: queries run on all its processors, and results are shared between the clients that ask the same thing. Measure before you add machines, and add what is short.

| What is short | What helps |
| --- | --- |
| Processors, for queries and live subscriptions | A bigger machine, then [more servers that answer](#more-queries). |
| Nothing, but the app must go on when a machine fails | [Several servers](#going-on-when-a-machine-fails). |
| Writes | [Shorter mutations](#more-writes) and a faster disk, then [a database per organization](#many-customers). |
| One customer slows down the others | [A database per organization](#many-customers), with servers of its own for whom you choose. |

## Find out what is short

On the dashboard:

- **How long mutations wait for the writer.** Each database has one writer. Open a busy mutation under **Functions**: its chart shows where the time goes, and what held the writer. If mutations wait for it, writes are the limit, and more servers don't help.
- **Which functions run most, and which live queries run again.** **Overview** shows both. One query that every write runs again can cost more than all others. A narrower [index](/guide/functions) is often worth more than another machine.
- **Processors.** Your machine's monitoring shows these. If they are busy with queries and nothing waits for the writer, more servers help.

[Metrics](/operations/monitoring) have the same over time.

## More queries

First a bigger machine: it needs no other setup, and queries use all its processors. Then, two ways to have more servers answer. Any of them takes any request, so a plain load balancer in front is enough (for clients that make separate HTTP requests instead of using the client library, [with sticky sessions](/operations/followers#what-the-primary-does), if they have to see their own writes at once):

- **[Read-only followers](/operations/followers):** one server writes, and others have a copy and answer queries and subscriptions. Two machines are enough. If the one that writes fails, you decide what happens.
- **[Several servers that elect their primary](/operations/several-servers):** the same, and they go on by themselves when one fails. It takes three or more.

Neither makes writes faster: every server applies every write. Beyond five to seven servers, each new one brings less.

## Going on when a machine fails

Three [servers that elect their primary](/operations/several-servers) go on without one of them, five without two, and no write that was answered is lost. Another one takes over within seconds.

Servers join and leave while the app runs. Clients don't notice, and the other servers need no restart:

| | |
| --- | --- |
| **On the dashboard** | **Servers → Add a server** shows the command to run on the new machine. **Remove** has one leave. |
| **On the command line** | `serve --join ADDRESS` on the new machine, and `servers remove NAME`. |
| **On Kubernetes** | `kubectl scale statefulset rxferrix --replicas=5`. [More about it](/operations/several-servers#on-kubernetes). |

Servers aren't added by themselves when there is much to do: each new one copies the whole database first, which adds load at the worst moment. Add them ahead of time.

This doesn't replace [backups](/operations/backups): a mistake is copied to all servers too.

## More writes

Every write to a database goes through one writer, on one server. In this order:

1. **Do less in a mutation.** Others wait while it runs. Call services from [actions](/guide/functions), and split a mutation that changes thousands of documents into [scheduled](/guide/scheduler) parts.
2. **Use a disk that is fast at confirming writes,** a local NVMe disk rather than network storage. Mutations that come at the same time share one confirmation.
3. **Keep files and reports elsewhere:** files [in S3](/guide/file-storage), large reports on the [analytics copy](/guide/analytics).
4. **Give each customer a database.** Then there is a writer for each, on as many machines as you like.

## Many customers

If each of your customers has its own data, as in most business apps, give each [a database of its own](/guide/organizations). Then the servers share the writes too:

- **Each organization is on one server,** which does its writes. Another server gets some of the organizations as soon as it has joined.
- **They move while they are used.** Drain a server, move one organization by hand, or have busy servers relieved by themselves.
- **Groups of servers** separate them. Put the customers who pay for it on servers with few others, or on one of their own.
- **A copy on another server** takes over when a server fails.

What all organizations share, such as accounts and memberships, stays in one main database with one writer. Decide this early: moving an app with all customers in one database to this later is a migration that you have to write.

## Which one to begin with

Begin with one server and [backups](/operations/backups). A deployment can grow later without changing the app: a server that has data becomes the primary of followers, or the first of several servers. Only the database per organization is a decision about the app's code.
