# Cluster-JS

[![NPM Version](https://img.shields.io/npm/v/@rabbit-company/cluster)](https://www.npmjs.com/package/@rabbit-company/cluster)
[![JSR Version](https://jsr.io/badges/@rabbit-company/cluster)](https://jsr.io/@rabbit-company/cluster)
[![License](https://img.shields.io/npm/l/@rabbit-company/cluster)](LICENSE)

Lightweight clustering for JavaScript servers. Several instances of your server elect one leader, copy every write to each other and carry on when one of them stops. It runs on Bun, Node.js 22+ and Deno and has no dependencies.

## Features

- Leader election with pre-vote, so a node that was cut off cannot disturb a healthy cluster when it comes back
- A replicated log where a write is confirmed after one round trip
- Witnesses that vote but hold no data, so two servers and one small witness survive the loss of any one of them
- A ready-made witness as a command, a single program and a Docker image, the same for every cluster built on this package
- A leader that keeps working alone when its only follower stops, and tells you that it is degraded
- Leader leases on steady clocks, so the leader can answer reads and run jobs without asking anyone
- Membership changes while the cluster runs, with the number of voters kept odd for you
- Graceful handover of leadership for restarts and upgrades
- Snapshots for members that fell too far behind, sent in pieces so the size of your data does not matter
- A measured wall clock offset for every member
- Forced takeover for the day most of the cluster is gone for good
- A SQLite store that copies the tables of your database row by row, so your application keeps writing plain SQL on its own connection
- Files next to the database, such as message bodies and uploads, copied to every node and held to the same rule as your writes
- A mesh that connects the members over TLS 1.3, where every member is pinned by the fingerprint of its own certificate and joins with a one-time code
- Requests and events between members over the same connections
- Calls that any member sends to the leader, whole HTTP requests forwarded to it, and jobs that run on the leader alone
- A simulator that runs a whole cluster on a fake clock and network, with crashes, lost messages, network splits and slow clocks, all replayable from one seed

## Installation

```bash
# npm
npm install @rabbit-company/cluster

# bun
bun add @rabbit-company/cluster

# Deno (via JSR)
deno add jsr:@rabbit-company/cluster
```

## Quick start

A node does no input or output of its own. You give it a store for its log and a transport that carries messages to the other members. Then you call `tick` on a timer and hand every incoming message to `receive`.

```ts
import { ClusterNode, MemoryLogStore } from "@rabbit-company/cluster";

const node = new ClusterNode({
	id: "mail-1",
	store: new MemoryLogStore(),
	transport: { send: (to, message) => links.get(to)?.send(message) },
	bootstrap: true,
	onEvent: (event) => {
		if (event.type === "leader") console.log("The leader is", event.leaderId);
	},
});

await node.start();
setInterval(() => node.tick(), 25);
links.onMessage((from, message) => node.receive(from, message));

const { index, copies } = await node.propose(new TextEncoder().encode("hello"));
```

The first node starts with `bootstrap: true` and leads a cluster of one. Every other node starts without it and waits until the leader adds it:

```ts
await node.addMember({ id: "mail-2", kind: "node", address: "https://mail-2.example.com:8025" });
```

## Cluster sizes

The leader spreads the votes on its own, so there is always an odd number of them and never a tie.

| Members               | Who votes                 | Keeps working when         |
| --------------------- | ------------------------- | -------------------------- |
| 1 node                | the node                  |                            |
| 2 nodes               | the leader                | the follower stops         |
| 2 nodes and a witness | all three                 | any one of the three stops |
| 3 nodes               | all three                 | any one stops              |
| 4 nodes               | three, one node stands by | any one stops              |
| 5 nodes               | all five                  | any two stop               |

Two nodes without a witness cannot tell a stopped leader from a broken link, so the follower never takes over on its own. It holds a full copy, and you promote it with `forceLeader()`. Add a witness to make that automatic.

## Writing

`propose` adds an entry to the log and resolves once it is safe. An entry is safe when most voters accepted it and at least `minCopies` nodes hold it, which is 2 by default.

```ts
try {
	const { index, term, copies } = await node.propose(data);
} catch (error) {
	if (error instanceof ClusterError && error.code === "not_leader") {
		// send the write to error.leaderId instead
	}
}
```

When the only other node stops, the leader waits `soloTimeout` for it, then confirms writes on its own and emits `{ type: "degraded", degraded: true }`. Writes resolve with `copies: 1` until the other node is back. Set `soloTimeout` to `Infinity` when a write must never be confirmed on a single node.

A store that also holds your data can let the application write straight into it, in the same transaction as the data. Ask the node to confirm such an entry afterwards:

```ts
const { index, term } = store.write(data);
await node.confirm(index, term);
```

The [SQLite store](#the-sqlite-store) works this way: your application writes to its tables and the store turns the changes into entries.

## Reading and leader-only work

Every node holds the whole log, so reads can stay on the node that received them. When a read or a job must not run twice or see stale data, do it only where the lease is valid:

```ts
if (node.leaseValid()) {
	await sendScheduledMail();
}
```

At most one node holds a valid lease at any moment, even when a deposed leader has not noticed yet that it was replaced. The lease is measured on steady clocks, so a jump of the wall clock does not break it.

## Witnesses

A witness votes and remembers how far the log went, and nothing else. It needs almost no memory or disk, so it fits on the smallest machine you have.

```ts
import { MemoryWitnessStore, Witness } from "@rabbit-company/cluster";

const witness = new Witness({
	id: "witness-1",
	store: new MemoryWitnessStore(),
	transport: { send: (to, message) => links.get(to)?.send(message) },
});

await witness.start();
links.onMessage((from, message) => witness.receive(from, message));
```

Add it from the leader with `node.addMember({ id: "witness-1", kind: "witness" })`. A witness never votes for a node that missed confirmed writes, and it can never lead.

### The ready-made witness

A witness knows nothing about your application, so the same one works for every cluster that uses the [mesh](#the-mesh) of this package. It comes as a Docker image, as a single program and as a command of this package. All three take a [join code](#joining-with-a-code) from a member of the cluster on their first start and keep their place in one folder from then on.

With Docker:

```sh
docker run -d --name cluster-witness --restart unless-stopped \
  -p 8026:8026 -v cluster-witness:/data \
  -e CLUSTER_JOIN='<join code>' \
  rabbitcompany/cluster-witness
```

As a single program with nothing to install. Every [release](https://github.com/Rabbit-Company/Cluster-JS/releases/latest) has it for Linux and macOS on x64 and arm64 and for Windows on x64, with a `SHA256SUMS` file to check the download against. The Linux files ending in `-musl` are for Alpine:

```sh
curl -LO https://github.com/Rabbit-Company/Cluster-JS/releases/latest/download/cluster-witness-linux-x64
chmod +x cluster-witness-linux-x64
CLUSTER_JOIN='<join code>' ./cluster-witness-linux-x64 --data /var/lib/cluster-witness
```

Or with the package on Bun or Node.js:

```sh
bunx --package @rabbit-company/cluster cluster-witness --join '<join code>' --data ./witness-data
npx --package @rabbit-company/cluster cluster-witness --join '<join code>' --data ./witness-data
```

| Option                    | Environment variable       | Default                                      | Description                                                                               |
| ------------------------- | -------------------------- | -------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `--join <code>`           | `CLUSTER_JOIN`             | none                                         | Join code from a member of the cluster. Needed on the first start only                    |
| `--data <folder>`         | `CLUSTER_DATA`             | `./data`, and `/data` in the image           | Folder for the name, the identity, the members and the votes of the witness               |
| `--port <port>`           | `CLUSTER_PORT`             | `8026`                                       | Port to listen on                                                                         |
| `--host <address>`        | `CLUSTER_HOST`             | `0.0.0.0`                                    | Address to listen on                                                                      |
| `--address <host:port>`   | `CLUSTER_ADDRESS`          | the address the cluster sees it connect from | Where the other members reach the witness. Set it behind NAT or when the port is mapped   |
| `--name <name>`           | `CLUSTER_NAME`             | chosen on the first start                    | Name of the witness in the cluster. It cannot change once the witness is a member         |
| `--election-timeout <ms>` | `CLUSTER_ELECTION_TIMEOUT` | `2000`                                       | The `electionTimeout` of the nodes. Set it only when the cluster does not use the default |

An option on the command line wins over its environment variable. The witness listens before it joins, so a port that is taken never costs a join code. Once it is a member the join code is not read again and can be removed.

The members reach the witness on its port and the witness reaches them on theirs, so open both between the machines and keep them closed to everyone else. Every connection is TLS 1.3 between pinned certificates, as described under [What the mesh checks](#what-the-mesh-checks).

Everything the witness needs is in its data folder. Keep the folder across restarts and upgrades. To move a witness to another cluster, or to bring back one that was removed, stop it, empty the folder and start it with a new code. A witness whose folder is lost joins again the same way, after the old one is removed from the cluster.

To run a witness inside a program of your own, call what the command calls:

```ts
import { startWitness } from "@rabbit-company/cluster/witness-server";

const witness = await startWitness({ directory: "data", joinCode: process.env.CLUSTER_JOIN, port: 8026 });
console.log(`${witness.id} listens on port ${witness.port}`);

await witness.stop();
```

## Membership and handover

```ts
await node.addMember({ id: "mail-3", kind: "node" });
await node.removeMember("mail-3");
await node.setMemberAddress("mail-2", "https://new-host.example.com:8025");
await node.transferLeadership("mail-2");
```

A new member has no vote at first. The leader gives it one once it has caught up, and only when that keeps the number of voters odd. A removal that would leave the voters without a majority that answers is refused with `not_ready`. `transferLeadership` stops new writes for a moment, waits until the target has every entry and then lets it take over, which is what you want before a restart or an upgrade.

Call `node.stop()` when the server shuts down. Writes that still wait fail with `unknown_outcome` right away, and the node does nothing from then on. Stop what uses the node first and close the store last:

```ts
await blobs.stop();
await jobs.stop();
clearInterval(timer);
await node.stop();
await mesh.stop();
store.close();
```

When most voters are gone for good, `forceLeader()` makes one node the leader without asking anyone. Use it only then: a leader that is still running somewhere else keeps taking writes that the forced leader never sees. Members that come back later follow the forced leader, and `onDiverged` hands you the entries they had to drop.

## Status and events

```ts
const status = node.status();
status.role; // "leader", "follower" or "candidate"
status.leaderId; // the leader this node follows
status.leaseValid; // whether this node may act for the cluster on its own
status.degraded; // whether the leader confirms writes alone
status.members; // every member, and for the leader how far each one is and its clock offset
node.copiesNeeded; // how many nodes a write must reach right now before the leader calls it safe
```

| Event      | When                                                                 |
| ---------- | -------------------------------------------------------------------- |
| `role`     | the node became leader, follower or candidate                        |
| `leader`   | the node follows another leader, or none                             |
| `commit`   | more of the log became final                                         |
| `config`   | the membership changed                                               |
| `degraded` | the leader started or stopped confirming writes alone                |
| `snapshot` | the node replaced its state with a snapshot from the leader          |
| `diverged` | the node dropped entries because a forced leader replaced them       |
| `halted`   | the node stopped because its store failed or its log cannot be right |

## Errors

Every failure is a `ClusterError` with a `code`:

| Code              | Meaning                                                                |
| ----------------- | ---------------------------------------------------------------------- |
| `not_leader`      | this node does not lead, and `leaderId` names the leader when known    |
| `not_ready`       | an earlier membership change is in flight, or a member does not answer |
| `transferring`    | the leader is handing over and takes no writes for a moment            |
| `discarded`       | another entry became final in its place                                |
| `unknown_outcome` | the node could not learn whether the entry or request went through     |
| `timeout`         | the entry was not confirmed in time and may still become final         |
| `invalid`         | the request makes no sense                                             |
| `halted`          | the node stopped and must be restarted                                 |
| `unreachable`     | there is no connection to the member, so nothing was sent              |
| `refused`         | the other side turned the request down, such as a used join code       |
| `failed`          | the other member tried to handle the request and failed                |

## Options

| Option              | Default | Meaning                                                                  |
| ------------------- | ------- | ------------------------------------------------------------------------ |
| `heartbeatInterval` | 250     | milliseconds between heartbeats                                          |
| `electionTimeout`   | 2000    | milliseconds without the leader before a node may stand for election     |
| `leaseRatio`        | 0.8     | the part of `electionTimeout` a leader trusts its lease for              |
| `minCopies`         | 2       | how many nodes must hold an entry before it is confirmed                 |
| `soloTimeout`       | 2000    | milliseconds the leader waits for a second copy before it goes alone     |
| `confirmTimeout`    | 30000   | milliseconds a writer waits for a confirmation                           |
| `maxBatchBytes`     | 1 MiB   | the most data one message carries, entries and pieces of a snapshot      |
| `keepEntries`       | 10000   | final entries a node keeps in its log before it drops the oldest         |
| `maxInflight`       | 64      | unanswered messages with entries the leader keeps in flight per member   |
| `maxClockOffset`    | 5000    | milliseconds of wall clock offset before a node stands back in elections |
| `electionDelay`     |         | extra wait before this node stands, so preferred nodes win first         |
| `electable`         |         | whether this node may lead right now                                     |
| `manageVoters`      | `true`  | whether the leader spreads the votes on its own                          |

A leader that stops is replaced within one to two election timeouts. Shorter timeouts fail over faster and need a steadier network. Give every member, witnesses included, the same `electionTimeout`.

## Stores

A `LogStore` keeps the log and three small values that must survive a restart. `MemoryLogStore` is one for tests and for trying things out. To keep the log in your own database, implement the interface:

| Method          | What it does                                              |
| --------------- | --------------------------------------------------------- |
| `open`          | reports the saved state when the node starts              |
| `saveHardState` | saves the term, the vote and whether the node leads       |
| `tail`          | reports the end of the log                                |
| `term`          | returns the term of one entry                             |
| `entries`       | returns a range of entries                                |
| `appendLocal`   | adds entries on the leader and numbers them               |
| `append`        | adds entries received from the leader                     |
| `truncate`      | removes entries from an index on and undoes what they did |
| `commit`        | learns how far the log is final                           |
| `compact`       | drops entries that are no longer needed                   |
| `snapshot`      | captures the whole state for a member that is far behind  |
| `install`       | replaces the whole state with a snapshot                  |

A store whose state is too large for one message adds `openSnapshot` and `beginInstall`. The node then asks the leader's store for one piece at a time, sends each on its own and waits for the answer, and the receiving store keeps the pieces aside until the last one arrived. A lost piece is sent again, a transfer that was cut starts over, and the leader keeps its log from the point where a running transfer began. `SqliteLogStore` does this, and `MemoryLogStore` does with `streamed: true`.

Every method must have saved its work by the time its promise resolves. A store that holds your data applies entries inside `append` and undoes them inside `truncate`, in one transaction with the log, so the data and the log can never disagree.

## The SQLite store

`@rabbit-company/cluster/sqlite` keeps the log inside your SQLite database and copies the tables themselves. Triggers record every row the leader inserts, updates or deletes. Followers apply those rows to their own copy, and a write that never became final is undone row by row. Your application keeps its own connection and its own SQL.

The store needs a connection of its own, from `bun:sqlite` or `node:sqlite`, to a database file in WAL mode:

```ts
import { Database } from "bun:sqlite";
import { ClusterNode } from "@rabbit-company/cluster";
import { SqliteLogStore } from "@rabbit-company/cluster/sqlite";

const store = new SqliteLogStore({ database: new Database("data/app.db"), exclude: ["sessions", "trace"] });
const node = new ClusterNode({ id: "mail-1", store, transport: mesh.transport, bootstrap: true });
await node.start();
```

Every table is copied unless you name it in `exclude`, or you list the ones to copy in `tables`. Excluded tables stay local to each node, which suits caches, traces and anything else a node may write on its own.

A database that already holds rows can become a cluster. What the first node holds when it starts with `bootstrap: true` is where the cluster begins, and every node that joins later receives it as a snapshot. Whatever a joining node held in its copied tables before is replaced.

### Writing

On the leader, write as you always did, then wait until the cluster holds the change before you answer your client:

```ts
await store.write(node, async () => {
	await sql.begin(async (tx) => {
		await tx`UPDATE accounts SET balance = balance - ${amount} WHERE id = ${from}`;
		await tx`UPDATE accounts SET balance = balance + ${amount} WHERE id = ${to}`;
	});
});
```

`write` is short for three steps that you can also take yourself, for example at the start and the end of a request:

```ts
const mark = store.mark();
// any number of statements and transactions, on any connection
const entry = await store.flush(mark);
if (entry) await node.confirm(entry.index, entry.term);
```

- A transaction is never split. A follower sees all of it or none of it, also when it is too large for one entry and travels in several.
- Writers that wait at the same time share the same entries, so the cluster pays for them once.
- On a follower, a write to a copied table fails with an error that says the node does not lead. Send the write to the leader, for example with `mesh.request`.
- When the node stops leading before your writes were recorded, they are undone and `flush` fails with `discarded`, so it is safe to run them again on the new leader. `unknown_outcome` means that some of them may still become final.
- A crash between your write and the flush leaves nothing behind. The store undoes such writes when it opens the database again.

Values are copied exactly, including integers beyond 2^53, floating point numbers, blobs and `NULL`. Deletes and updates that a foreign key cascades are recorded like any other. Triggers of your own run on every node as their tables change, which is what an index or a full-text table needs.

One rule comes with it: use `ON CONFLICT DO UPDATE` and not `INSERT OR REPLACE`. SQLite removes the replaced row without telling any trigger unless `PRAGMA recursive_triggers` is on, so the store could not put it back if the write is undone.

### Columns a node keeps for itself

Some columns of a copied table belong to the node and not to the cluster, such as when a session was last seen or how often a row was read. Name them in `localColumns` and every node keeps its own value:

```ts
const store = new SqliteLogStore({
	database,
	localColumns: { sessions: ["last_seen", "hits"] },
});
```

- A write that touches only local columns is neither recorded nor refused. A follower may make it, and on the leader it costs no log entry.
- A write that also touches a copied column is a normal write. It needs the leader, and the followers take its copied columns and leave their local ones as they are.
- A row that is new to a node starts with the values it had where it was written. After that nothing the leader sends changes them, and neither does a snapshot or a write that is undone.
- A column of the primary key cannot be local. Names that match no table or column are skipped, so the option may name a column that a later migration adds.

Every node must name the same columns. A node that treats a column as local never takes the leader's value for it, and a node that does not sends it with every update.

### Following what changed

Followers get their rows from the store and not from your application, so none of your code runs when they change. `onChange` and `store.subscribe` tell you about it, so a cache or anything else you build from the tables can follow:

```ts
const stop = store.subscribe((change) => {
	if (change.tables.includes("sites")) sites.reload();
	for (const row of change.rows) {
		if (row.table === "sessions") sessions.delete(row.key[0]);
	}
});
```

| Cause      | Meaning                                                                                                     |
| ---------- | ----------------------------------------------------------------------------------------------------------- |
| `applied`  | Changes of the leader arrived. They may not be final yet                                                    |
| `undone`   | Changes that never became final were taken back, including what this node wrote as leader and never flushed |
| `snapshot` | The copied tables were replaced as a whole. `tables` names all of them and `rows` is empty                  |

Every row comes with its table, its primary key and whether it was inserted, updated or deleted on this node. The listener runs after the change is committed, so it finds the new rows on any connection. What your application writes on the leader is not reported, because it made those writes itself, and writes to local columns are not reported either.

### New and returning nodes

A node that joins, or that was away for longer than the leader's log reaches back, gets the tables from the leader. They travel in pieces of about `maxBatchBytes`, so a database of any size gets across and neither side holds more than one piece in memory.

- The leader reads its tables a few rows at a time and keeps taking writes in between. What was written meanwhile travels at the end as log entries, and the receiving node applies them over the rows it got.
- The receiving node keeps the pieces in a file next to its database, named after it with `-cluster-snapshot` at the end. Nothing is locked while they arrive. Other connections read the old rows and write to local tables as before.
- With the last piece the node replaces its copied tables and its log in one transaction, so no connection ever sees half of the new data. This is the only step that takes time in one go. For a database of 150 MB it took about a second in our measurements.
- The node needs free disk space of about twice the size of the data while this runs. The file is removed afterwards, and also when a transfer is dropped or the node restarts in the middle of one.

A node that only missed what the log still holds catches up from the log and needs no snapshot. Every node keeps its last `keepEntries` final entries for that and drops older ones on its own.

### Schema changes

Every node runs its own migrations, and the store does not copy them. Wrap them in `migrate`, which takes the recording triggers away while the schema changes and puts them back for the new columns and tables:

```ts
await store.migrate(async () => {
	await sql`ALTER TABLE accounts ADD COLUMN plan TEXT NOT NULL DEFAULT 'free'`;
});
```

A node with a newer schema applies entries from an older leader, and the columns they lack get their defaults. A node that lacks a column or a table of an entry stops and asks to be upgraded, so upgrade the followers first and the leader last. What a migration does to existing rows is not recorded either. Run such a change in `store.unlogged` on every node, or as a normal write on the leader once all nodes have the new schema.

### Leaving the cluster

A member that goes on alone takes the store's tables and triggers out of its database with `removeSqliteLog`, while no store has the database open. Without that, the triggers of a follower would keep refusing writes. Your own tables keep their rows:

```ts
import { removeSqliteLog } from "@rabbit-company/cluster/sqlite";

removeSqliteLog(database);
```

A store that opens the database later starts a new log, so the database can become the first node of a new cluster.

| Option          | Default | Meaning                                                                             |
| --------------- | ------- | ----------------------------------------------------------------------------------- |
| `database`      |         | A connection for the store alone                                                    |
| `tables`        |         | The tables to copy, when you want to name them one by one                           |
| `exclude`       |         | Tables that stay local to each node                                                 |
| `synchronous`   | `full`  | `full` survives a power cut, `normal` survives a crash of the process and is faster |
| `maxEntryBytes` | 4 MiB   | The largest log entry. A bigger transaction travels in several that apply together  |
| `busyTimeout`   | 10000   | Milliseconds the store waits for another connection to finish its write             |
| `blobs`         | `false` | Keeps the index of the files that `ClusterBlobs` copies, see below                  |
| `localColumns`  |         | Columns of copied tables that every node keeps for itself, by table                 |
| `onChange`      |         | Called after the store changed rows of copied tables                                |

## The mesh

`@rabbit-company/cluster/mesh` connects the members to each other. It keeps one TLS 1.3 connection per pair, opens it again when it drops, and carries the messages of the node or witness attached to it. It needs `node:tls`, so it runs on Bun and Node.js.

Every member creates its own identity once and keeps it with its data. Members trust each other by the fingerprint of that certificate and nothing else, so there is no certificate authority, no shared password and nothing to renew.

```ts
import { ClusterNode } from "@rabbit-company/cluster";
import { Mesh, generateIdentity } from "@rabbit-company/cluster/mesh";

const identity = await generateIdentity();
const mesh = new Mesh({ id: "mail-1", identity, listen: { port: 8026 } });

const node = new ClusterNode({
	id: "mail-1",
	store,
	transport: mesh.transport,
	address: "mail-1.example.com:8026",
	fingerprint: identity.fingerprint,
	bootstrap: true,
});

await node.start();
mesh.attach(node);
await mesh.start();
setInterval(() => node.tick(), 25);
```

An attached mesh follows the membership of its node. It connects to members as they are added and drops them when they are removed. Only one side of a pair has to be reachable, so a member without `listen` and without an address, such as a server behind a home router, dials out and is never dialed.

### Joining with a code

Any node can hand out a join code. The code names that node's address and fingerprint and holds a secret, so treat it like a password. It lasts an hour by default and works for one identity only.

```ts
const code = mesh.createJoinCode();
```

On the new machine, `joinCluster` connects to the address in the code, checks that the other side holds the certificate the code names, and asks to be let in. The leader adds the new member, and the answer is the roster to start the mesh with:

```ts
import { Mesh, generateIdentity, joinCluster } from "@rabbit-company/cluster/mesh";

const identity = await generateIdentity();
const roster = await joinCluster({ code, id: "mail-2", identity, address: "mail-2.example.com:8026" });

const mesh = new Mesh({ id: "mail-2", identity, listen: { port: 8026 }, roster });
const node = new ClusterNode({ id: "mail-2", store, transport: mesh.transport });
```

A member that does not know the address the others reach it at passes `port` in place of `address`. The member that takes the request then records the address it sees the connection come from, with that port, and the roster that comes back holds it.

A witness joins the same way with `kind: "witness"`. A witness keeps no log, so its mesh learns the membership from the nodes it is connected to. Save the roster of every `roster` event and pass it back as `roster` at the next start, so the member knows whom to trust before it hears from anyone. `@rabbit-company/cluster/files` has what a member without a database needs for that: an identity file, a roster file and a witness store, each written so that a crash never leaves half a file.

```ts
import { Witness } from "@rabbit-company/cluster";
import { Mesh } from "@rabbit-company/cluster/mesh";
import { FileWitnessStore, loadIdentity, readRoster, writeRoster } from "@rabbit-company/cluster/files";

const identity = await loadIdentity("data/identity.json");
const mesh = new Mesh({
	id: "witness-1",
	identity,
	roster: await readRoster("data/roster.json"),
	onEvent: (event) => {
		if (event.type === "roster") void writeRoster("data/roster.json", event.roster);
	},
});

const witness = new Witness({ id: "witness-1", store: new FileWitnessStore("data/witness.json"), transport: mesh.transport });
await witness.start();
mesh.attach(witness);
await mesh.start();
```

`loadIdentity` creates the identity on the first start and reads it back afterwards. The file holds the private key and is readable by its owner only.

### Requests and events

The same connections carry your own traffic. A request gets an answer, and what the handler throws reaches the caller as a `ClusterError`:

```ts
mesh.handle("write", async (from, body) => {
	const { index } = await node.propose(body);
	return new TextEncoder().encode(String(index));
});

const answer = await mesh.request(node.status().leaderId, "write", body);
```

A follower sends its writes to the leader this way. A request to the member's own id runs the handler directly, so the same line works on the leader. When the connection drops before the answer comes, the request fails with `unknown_outcome`, because the other side may have handled it.

An event has no answer and no promise that it arrives. It suits things like telling the other members to drop a cache:

```ts
mesh.subscribe("cache", (from, body) => cache.delete(new TextDecoder().decode(body)));
mesh.publish("cache", new TextEncoder().encode("user:42"));
```

### What the mesh checks

- Both sides present a certificate, and each side compares the SHA-256 of the other one's certificate with the fingerprint in the membership. A connection from anyone else is closed before it can send a cluster message.
- Connections use TLS 1.3 only, and offer the hybrid post-quantum key exchange X25519MLKEM768 first where the runtime supports it.
- A connection that has not proved who it is may send 16 KiB and has `connectTimeout` to do it.
- A member that falls silent for `idleTimeout` is disconnected and dialed again.

`mesh.status()` lists every member with its connection state and measured round trip, and `onEvent` reports `connected`, `disconnected`, `rejected` and `roster`.

A member can say what it is with `info`, a few short texts such as a name and the version of your application. The other members find it in `mesh.status().peers` and in the `connected` event, and it stays known after the connection dropped:

```ts
const mesh = new Mesh({ id: "mail-1", identity, listen: { port: 8026 }, info: { name: "Ljubljana", version: "1.4.0" } });

for (const peer of mesh.status().peers) console.log(peer.id, peer.info?.version, peer.connected);
```

It is what a member says about itself. Use it to show the cluster to people and to compare versions before an upgrade, and keep deciding whom to trust by the fingerprint alone.

| Option                  | Default | Meaning                                                                                 |
| ----------------------- | ------- | --------------------------------------------------------------------------------------- |
| `listen`                |         | The port and hostname to accept connections on                                          |
| `roster`                |         | The members known from an earlier run or from `joinCluster`                             |
| `info`                  |         | What this member tells the others about itself, such as a name and a version            |
| `connectTimeout`        | 5000    | Milliseconds a connection may take to open and to prove who it is                       |
| `idleTimeout`           | 10000   | Milliseconds of silence after which a connection is dropped                             |
| `pingInterval`          | 2000    | Milliseconds between pings                                                              |
| `requestTimeout`        | 10000   | Milliseconds a request waits for its answer                                             |
| `reconnectDelay`        | 250     | The first delay before a failed connection is tried again, doubled after every try      |
| `maxReconnectDelay`     | 5000    | The longest delay between two tries                                                     |
| `maxFrameBytes`         | 64 MiB  | The largest frame a member may send                                                     |
| `maxBacklogBytes`       | 64 MiB  | Bytes that may wait for one member before cluster messages and events to it are dropped |
| `maxPendingConnections` | 64      | Connections that may be open without having proved who they are                         |

## Files next to the database

`@rabbit-company/cluster/blobs` keeps a folder of files the same on every node. It is meant for what is too large for a row, such as message bodies and uploads. It works together with the SQLite store and the mesh, so it runs on Bun and Node.js.

```ts
import { ClusterBlobs } from "@rabbit-company/cluster/blobs";

const store = new SqliteLogStore({ database, blobs: true });
const blobs = new ClusterBlobs({ directory: "data/blobs", node, mesh, index: store.blobs });
await blobs.start();

await blobs.put("mail/2026/message-1.eml", bytes);
const content = await blobs.get("mail/2026/message-1.eml");
await blobs.delete("mail/2026/message-1.eml");
```

A file with the key `mail/2026/message-1.eml` is the file `mail/2026/message-1.eml` in the folder. A key has up to 512 characters, its parts are divided by `/`, and every part is made of letters, digits, `.`, `_` and `-` with a letter or digit first.

The content of a file travels over the mesh in pieces. Which files exist is a table in your database, `cluster_blobs`, that the store copies like every other table. That gives the files the same guarantees as your rows:

- `put` runs on the leader. It hands the content to as many nodes as a write to the database needs, which is `minCopies` or fewer once nodes have been silent for `soloTimeout`. Only then does it record the file, and it resolves when the cluster has confirmed that. So write the file first and the row that names it second, and no row ever points at a file that is on one disk only.
- Every node keeps a list of the files it has to fetch or remove. A change to the table puts the file on that list in the same transaction, so the list survives a restart and nothing is forgotten.
- A node acts on a change only once it is final. A write that is undone never replaced or removed a file anywhere.
- `get` works on every node. A node that does not hold the content yet fetches it from another node before it answers.
- Every piece of content is checked against the SHA-256 in the table before a node keeps it.
- A node that joins or was away catches up on its own. After a snapshot, and once a day, a node compares its folder with the table, fetches what is missing and removes what the table does not know.

### Turning a single server into a cluster

Files that were in the folder before its first start are kept. `start` sets them aside in `.cluster/legacy` inside the folder, records them in the table one after the other and moves each back to where it was. They stay readable on that node the whole time, and `status().adopted` turns `true` when all of them are recorded. Nothing is copied on that node, the files are only renamed. Files whose names cannot be keys are left in `.cluster/legacy` for you.

### Leaving the cluster

A member that goes on alone hands its folder back with `releaseBlobs`, while no `ClusterBlobs` runs on it. Files that still waited in `.cluster/legacy` return to their places and the `.cluster` folder is removed. When `ClusterBlobs` starts on the folder again later, it treats every file in it as one from before the cluster.

```ts
import { releaseBlobs } from "@rabbit-company/cluster/blobs";

await releaseBlobs("data/blobs");
```

### Methods and options

| Method           | What it does                                                                  |
| ---------------- | ----------------------------------------------------------------------------- |
| `put(key, data)` | writes a file and resolves once it is safe                                    |
| `writer(key)`    | writes a file in pieces with `write`, `commit` and `abort`                    |
| `get(key)`       | returns the content, or `null` when there is no such file                     |
| `exists(key)`    | tells whether a file exists                                                   |
| `delete(key)`    | removes a file from every node                                                |
| `status()`       | reports whether old files are recorded and how many files the node still owes |

`put`, `writer` and `delete` fail with `not_leader` on a follower and name the leader, like every other write.

| Option          | Default  | Meaning                                                                 |
| --------------- | -------- | ----------------------------------------------------------------------- |
| `directory`     |          | The folder that holds the files                                         |
| `node`          |          | The node of this member                                                 |
| `mesh`          |          | The mesh of this member                                                 |
| `index`         |          | `store.blobs` of this member                                            |
| `pieceBytes`    | 256 KiB  | The size of the pieces a file travels in                                |
| `timeout`       | 30000    | Milliseconds a write waits for other nodes. Large files get more on top |
| `concurrency`   | 4        | How many files a node fetches or removes at the same time               |
| `sweepInterval` | one day  | Milliseconds between two full comparisons of the folder with the table  |
| `staleAfter`    | one hour | Milliseconds content that arrived but was never recorded is kept        |
| `sync`          | `true`   | Whether every file is pushed to disk before it counts                   |
| `onError`       |          | Called with what went wrong in the background. The work is tried again  |

## Work for the leader

`@rabbit-company/cluster/leader` holds three helpers for what only the leader may do. They work with any store.

### Calls

A call runs on the leader, whichever member it starts on:

```ts
import { LeaderCalls } from "@rabbit-company/cluster/leader";

const calls = new LeaderCalls({ node, mesh });

calls.handle("deposit", async (body, from) => {
	const { email, amount } = JSON.parse(new TextDecoder().decode(body));
	await store.write(node, () => sql`UPDATE accounts SET balance = balance + ${amount} WHERE email = ${email}`);
});

await calls.call("deposit", new TextEncoder().encode(JSON.stringify({ email: "ana@example.com", amount: 5 })));
```

Register the same handlers on every node, because any of them can lead. On the leader the handler runs directly. On a follower the call travels over the mesh, and it resolves once the follower holds what the leader wrote, so a read on the same node right after the call shows the write.

A call that fails before the leader did anything is tried again on its own: while no leader is known, while the leader hands over, and when the node it reached no longer leads. A call whose outcome is not known is never tried again and fails with `unknown_outcome`.

### HTTP requests

`RequestForwarder` builds on calls, so every member can take every HTTP request. Answer reads where they arrive and hand writes to the leader:

```ts
import { RequestForwarder, isWriteRequest } from "@rabbit-company/cluster/leader";

const forwarder = new RequestForwarder({ calls, handler: (request, info) => app.fetch(request) });

Bun.serve({
	fetch: (request, server) => (isWriteRequest(request) ? forwarder.forward(request, { client: server.requestIP(request)?.address }) : app.fetch(request)),
});
```

The leader gets the method, the address, the headers and the body as the client sent them, and `info` tells it which member took the request and the address of the client that member saw. The answer goes back with its status, its headers and every `Set-Cookie`. On the leader itself `forward` calls the handler without a detour. When no leader can take the request the client gets a 503 with `Retry-After`, and a 504 when the link broke while the leader worked.

Bodies are held in memory and capped by `maxBodyBytes`, 32 MiB by default. A larger request gets a 413.

### Jobs

`LeaderJobs` runs work that must happen once in the cluster, such as sending queued mail or renewing certificates:

```ts
import { LeaderJobs } from "@rabbit-company/cluster/leader";

const jobs = new LeaderJobs({ node });

jobs.every("outbox", 5000, async (signal) => {
	for (const message of await waitingMail()) {
		if (signal.aborted) return;
		await send(message);
	}
});
jobs.whileLeading("listener", (signal) => listenForBounces(signal));
jobs.start();
```

Start it on every node. A job runs only while the node is the leader and its lease holds, and the lease runs out before another node can be elected, so a job never runs on two nodes at once. `every` starts the next run after the last one ended, so runs do not overlap. `whileLeading` runs once each time the node becomes leader. The signal is aborted the moment the node stops leading. Check it before anything that reaches outside the cluster. Writes to the store need no check, because a node that no longer leads cannot write.

## Transports

The mesh is one transport, and you can write another. A `Transport` has one method, `send(to, message)`. It must not wait or throw. Messages may be lost, repeated or arrive out of order, and the cluster stays correct. Two things are up to the transport:

- The receiver must know for sure which member a message came from, so pass a verified id to `receive`.
- Messages are plain objects of numbers, strings, booleans, arrays and `Uint8Array`. `encodeMessage` and `decodeMessage` turn them into bytes and back without base64, and structured clone, MessagePack and CBOR carry them as they are.

`receive` drops anything that is not a well-formed message, and `isMessage` runs the same check for a transport that wants to count or log what it refused.

## Testing with the simulator

`@rabbit-company/cluster/testing` runs a whole cluster in one process on a simulated clock and network. A minute of cluster time takes a fraction of a second, and the same seed replays the same run.

```ts
import { Simulation } from "@rabbit-company/cluster/testing";

const sim = new Simulation({ seed: 7, nodes: ["a", "b"], witnesses: ["w"] });
await sim.start();

const write = await sim.write();
sim.crash("a");
await sim.runUntil(() => sim.leader() === "b");
await sim.restart("a");

await sim.settle();
await sim.check();
```

Pass `streamSnapshots: true` to make the nodes send their snapshots in pieces.

`chaos` runs random writes together with crashes, network splits, lost and repeated messages, long pauses, failing disks, handovers and drifting clocks, then heals everything and checks the rules a cluster must never break:

```ts
await sim.chaos({ duration: 60_000 });
```

- Only one node leads a term.
- An entry that became final never changes and is never lost.
- A confirmed write is final, and a refused write never appears.
- Only one node holds a valid lease at a time.
- The leader never counts a copy that a member does not hold.
- A witness never moves its record back.
- The cluster agrees again once the faults end.

The test suite of this package runs these checks for clusters of two to five nodes, with and without a witness. Set `CLUSTER_CHAOS_SEEDS` to run more seeds:

```bash
CLUSTER_CHAOS_SEEDS=500 bun test tests/chaos.test.ts --timeout 3000000
```

## License

[MIT](LICENSE)
