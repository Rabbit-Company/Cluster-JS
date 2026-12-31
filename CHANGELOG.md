# Changelog

## [0.4.0] - 2027-01-01

### Added

- `localColumns` for `SqliteLogStore`. Columns named there stay with each node inside a copied table. A write that touches only them is neither recorded nor refused, a row that is new to a node starts with the values it had where it was written, and nothing the leader sends changes them afterwards, including a snapshot and a write that is undone.
- `onChange` and `subscribe` for `SqliteLogStore`, which report the rows the store itself changed in copied tables. That covers what arrived from the leader, what was undone and a snapshot that replaced the tables. Each row comes with its table, its primary key and what happened to it, so an application can keep caches in line with the tables.
- `info` for `Mesh`. A member tells the others a few short texts about itself, such as a name and the version of the application, and they find it in `status().peers` and in the `connected` event.

## [0.3.1] - 2026-12-29

### Fixed

- The npm package of 0.3.0 left out part of its type declarations, so TypeScript projects saw `any` for most of the package. They are complete again, and the build now fails when a declaration is missing.

## [0.3.0] - 2026-12-29

### Added

- A ready-made witness that serves every cluster built on this package. It runs as the `cluster-witness` command of the package, as a single program attached to every release for Linux, macOS and Windows, and as the Docker image `rabbitcompany/cluster-witness`.
- `startWitness` in `./witness-server`, which runs a whole witness from one folder: its name, its identity, its place in the cluster and its votes.

## [0.2.0] - 2026-12-29

### Added

- `port` for `joinCluster`. A member that does not know its own address names the port it listens on, and the member that takes the request records the address it sees the connection come from.
- `removeSqliteLog` in `./sqlite`, which takes the store's tables and triggers out of a database that leaves its cluster and goes on alone.
- `releaseBlobs` in `./blobs`, which hands the folder of such a member back: files that still waited to be recorded return to their places and the `.cluster` folder is removed.

## [0.1.1] - 2026-12-28

### Changed

- `ClusterBlobs` answers reads, offers and old files only for data nodes of the cluster, so a witness can never ask for file content.

### Fixed

- A write is reported as `discarded` only once another entry is final in its place. Before, a node that had to drop entries reported them at once, although in a cluster of five or more voters another member could still hold them and make them final after a second change of leader. A write that comes back this way is now confirmed.
- A cluster that starts on a store which already holds data now begins from a snapshot of that data. Before, a node that joined replayed the log from its first entry and never received what was there before the cluster started. Every node that joins now receives a snapshot first, which also replaces whatever it held before.
- A file from before the cluster that is removed while `ClusterBlobs` still records the old files stays removed. Before, the file could be recorded after it was gone, which left a file in the index that no node held and a task that never finished.

## [0.1.0] - 2026-12-28

### Added

- `ClusterNode`, a data node that elects a leader with the other voters, copies the leader's log and confirms writes, driven by `start`, `tick` and `receive`.
- Leader election with pre-vote and leader stickiness, so a member that lost its link or was cut off cannot unseat a leader that the others still hear.
- `propose` for writes through the node and `confirm` for entries the application wrote into its store itself.
- Confirmation once most voters accepted an entry and `minCopies` nodes hold it, with a degraded mode after `soloTimeout` in which the leader confirms alone, and `soloTimeout: Infinity` to never confirm on one node.
- `Witness`, a member that votes and remembers how far the log went but holds no data, and never votes for a node that missed confirmed writes.
- Leader leases on steady clocks with `leaseValid`, given up at once when the leader hands over.
- `addMember`, `removeMember` and `setMemberAddress`, with new members joining without a vote, the leader keeping the number of voters odd, and changes refused when the voters that still answer would no longer be a majority.
- `transferLeadership` for a handover without lost writes, and `forceLeader` with a membership generation that lets a forced leader replace entries other members held as final.
- Snapshots for members that fell too far behind, carrying the entries that are not final yet so the receiver can still undo them.
- Snapshots in pieces for state of any size, with `openSnapshot` and `beginInstall` on a store. The leader sends one piece at a time, sends a lost piece again, keeps its log from the point where a transfer began, and goes on from the log when the member turns out to hold enough of it.
- `keepEntries`, the number of final entries a node keeps in its log before it drops the oldest on its own, and `compact` to drop them yourself.
- A measured wall clock offset for every member, and nodes with a large offset standing back in elections.
- `electable` and `electionDelay` to keep a node from leading or to prefer others.
- `LogStore`, `WitnessStore` and `Transport` interfaces, with `MemoryLogStore` and `MemoryWitnessStore` for tests.
- Events for role, leader, commit, membership, degraded mode, snapshots, divergence and halts.
- `ClusterError` with a code for every failure.
- `isMessage`, the strict shape check that nodes and witnesses apply to everything they receive.
- `encodeMessage` and `decodeMessage`, which turn messages into bytes and back without base64.
- `subscribe` on a node, for more than one listener of its events.
- `stop` on a node, which fails the writes that still wait and keeps the node quiet while the server shuts down.
- `Mesh` in `@rabbit-company/cluster/mesh`, which connects the members over TLS 1.3 with one connection per pair, reconnects on its own and follows the membership of the node attached to it.
- `generateIdentity`, a key and a self-signed certificate per member. Members pin each other by the certificate's fingerprint, stored in the membership, so no certificate authority is involved.
- `createJoinCode` and `joinCluster`, which let a new node or witness in with a one-time code that expires and works for one identity only.
- `request` and `handle` for requests between members with an answer, and `publish` and `subscribe` for events without one.
- `SqliteLogStore` in `@rabbit-company/cluster/sqlite`, which keeps the log inside a SQLite database and copies its tables: triggers record the rows the leader changes, followers apply them, and writes that never became final are undone. It runs on `bun:sqlite` and `node:sqlite` next to the application's own connection.
- `mark`, `flush` and `write` on the SQLite store, which turn the application's transactions into log entries without ever splitting one, and tell a writer whether a lost write was undone or may still become final.
- `migrate`, `refresh` and `unlogged` on the SQLite store for schema changes.
- Snapshots of the SQLite store that read the leader's tables a few rows at a time while it keeps taking writes, and that the receiving node keeps in a side file until it replaces its tables and its log in one transaction.
- `FileWitnessStore`, `loadIdentity`, `readRoster` and `writeRoster` in `@rabbit-company/cluster/files`, for members that have no database of their own.
- `ClusterBlobs` in `@rabbit-company/cluster/blobs`, which keeps a folder of files the same on every node. A file reaches as many nodes as a write needs before it is recorded, every node fetches and removes files from a list that survives restarts and acts only on final changes, reads fetch missing content from another node, and files from before the cluster are recorded without copying them.
- `blobs: true` on the SQLite store, which keeps the index of those files in the copied table `cluster_blobs`, and `store.blobs` to reach it.
- `copiesNeeded` on a node, the number of nodes a write must reach right now before the leader calls it safe.
- `LeaderCalls` in `@rabbit-company/cluster/leader`, which runs a call on the leader from any member, tries it again while no leader can take it, and resolves once the caller holds what the leader wrote.
- `RequestForwarder` and `isWriteRequest`, which hand whole HTTP requests to the leader and pass its answer back, so every member can take every request.
- `LeaderJobs`, which runs repeating and long-running jobs only while the node leads and its lease holds, and aborts their signal the moment it stops.
- `Simulation` in `@rabbit-company/cluster/testing`, which runs a cluster on a simulated clock and network with crashes, splits, lost and repeated messages, pauses, failing stores and drifting clocks, replays a run from its seed and checks the rules a cluster must never break.
