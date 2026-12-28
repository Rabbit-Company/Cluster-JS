# Cluster-JS

[![NPM Version](https://img.shields.io/npm/v/@rabbit-company/cluster)](https://www.npmjs.com/package/@rabbit-company/cluster)
[![JSR Version](https://jsr.io/badges/@rabbit-company/cluster)](https://jsr.io/@rabbit-company/cluster)
[![License](https://img.shields.io/npm/l/@rabbit-company/cluster)](LICENSE)

Lightweight clustering for JavaScript servers. Several instances of your server elect one leader, copy every write to each other and carry on when one of them stops. It runs on Bun, Node.js 22+ and Deno and has no dependencies.

## Features

- Leader election with pre-vote, so a node that was cut off cannot disturb a healthy cluster when it comes back
- A replicated log where a write is confirmed after one round trip
- Witnesses that vote but hold no data, so two servers and one small witness survive the loss of any one of them
- A leader that keeps working alone when its only follower stops, and tells you that it is degraded
- Leader leases on steady clocks, so the leader can answer reads and run jobs without asking anyone
- Membership changes while the cluster runs, with the number of voters kept odd for you
- Graceful handover of leadership for restarts and upgrades
- Snapshots for members that fell too far behind
- A measured wall clock offset for every member
- Forced takeover for the day most of the cluster is gone for good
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

## Membership and handover

```ts
await node.addMember({ id: "mail-3", kind: "node" });
await node.removeMember("mail-3");
await node.setMemberAddress("mail-2", "https://new-host.example.com:8025");
await node.transferLeadership("mail-2");
```

A new member has no vote at first. The leader gives it one once it has caught up, and only when that keeps the number of voters odd. A removal that would leave the voters without a majority that answers is refused with `not_ready`. `transferLeadership` stops new writes for a moment, waits until the target has every entry and then lets it take over, which is what you want before a restart or an upgrade.

When most voters are gone for good, `forceLeader()` makes one node the leader without asking anyone. Use it only then: a leader that is still running somewhere else keeps taking writes that the forced leader never sees. Members that come back later follow the forced leader, and `onDiverged` hands you the entries they had to drop.

## Status and events

```ts
const status = node.status();
status.role; // "leader", "follower" or "candidate"
status.leaderId; // the leader this node follows
status.leaseValid; // whether this node may act for the cluster on its own
status.degraded; // whether the leader confirms writes alone
status.members; // every member, and for the leader how far each one is and its clock offset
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
| `discarded`       | the entry was removed before it became final                           |
| `unknown_outcome` | the node could not learn whether the entry became final                |
| `timeout`         | the entry was not confirmed in time and may still become final         |
| `invalid`         | the request makes no sense                                             |
| `halted`          | the node stopped and must be restarted                                 |

## Options

| Option              | Default | Meaning                                                                  |
| ------------------- | ------- | ------------------------------------------------------------------------ |
| `heartbeatInterval` | 250     | milliseconds between heartbeats                                          |
| `electionTimeout`   | 2000    | milliseconds without the leader before a node may stand for election     |
| `leaseRatio`        | 0.8     | the part of `electionTimeout` a leader trusts its lease for              |
| `minCopies`         | 2       | how many nodes must hold an entry before it is confirmed                 |
| `soloTimeout`       | 2000    | milliseconds the leader waits for a second copy before it goes alone     |
| `confirmTimeout`    | 30000   | milliseconds a writer waits for a confirmation                           |
| `maxBatchBytes`     | 1 MiB   | the most data one message carries                                        |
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

Every method must have saved its work by the time its promise resolves. A store that holds your data applies entries inside `append` and undoes them inside `truncate`, in one transaction with the log, so the data and the log can never disagree.

## Transports

A `Transport` has one method, `send(to, message)`. It must not wait or throw. Messages may be lost, repeated or arrive out of order, and the cluster stays correct. Two things are up to the transport:

- The receiver must know for sure which member a message came from, so pass a verified id to `receive`.
- Messages are plain objects of numbers, strings, booleans, arrays and `Uint8Array`, so structured clone, MessagePack and CBOR carry them as they are.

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
