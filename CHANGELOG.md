# Changelog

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
- A measured wall clock offset for every member, and nodes with a large offset standing back in elections.
- `electable` and `electionDelay` to keep a node from leading or to prefer others.
- `LogStore`, `WitnessStore` and `Transport` interfaces, with `MemoryLogStore` and `MemoryWitnessStore` for tests.
- Events for role, leader, commit, membership, degraded mode, snapshots, divergence and halts.
- `ClusterError` with a code for every failure.
- `isMessage`, the strict shape check that nodes and witnesses apply to everything they receive.
- `Simulation` in `@rabbit-company/cluster/testing`, which runs a cluster on a simulated clock and network with crashes, splits, lost and repeated messages, pauses, failing stores and drifting clocks, replays a run from its seed and checks the rules a cluster must never break.
