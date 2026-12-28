/**
 * Lightweight clustering for JavaScript servers: leader election, a replicated log, witnesses, leases and membership
 * changes, with no dependencies. It runs on Bun, Node.js, Deno and anything else with promises.
 *
 * A {@link ClusterNode} does no input or output of its own. You give it a store for its log and a transport that
 * carries messages to the other members, call `tick` on a timer and pass incoming messages to `receive`.
 *
 * @example
 * ```ts
 * import { ClusterNode, MemoryLogStore } from "@rabbit-company/cluster";
 *
 * const node = new ClusterNode({
 *   id: "mail-1",
 *   store: new MemoryLogStore(),
 *   transport: { send: (to, message) => links.get(to)?.send(message) },
 *   bootstrap: true,
 * });
 *
 * await node.start();
 * setInterval(() => node.tick(), 25);
 * links.onMessage((from, message) => node.receive(from, message));
 *
 * const { index, copies } = await node.propose(new TextEncoder().encode("hello"));
 * ```
 *
 * @module
 */
export { ClusterNode } from "./node.ts";
export type { ClusterNodeOptions } from "./node.ts";
export { Witness } from "./witness.ts";
export type { WitnessOptions, WitnessStatus } from "./witness.ts";
export { MemoryLogStore, MemoryWitnessStore } from "./memory.ts";
export type { MemoryLogStoreOptions } from "./memory.ts";
export { ClusterError } from "./errors.ts";
export type { ClusterErrorCode } from "./errors.ts";
export { desiredVoters, quorumSize, votersOf } from "./quorum.ts";
export { isConfig, isMessage } from "./validate.ts";
export { decodeMessage, encodeMessage } from "./codec.ts";
export type {
	AppendMessage,
	AppendReplyMessage,
	Clock,
	ClusterConfig,
	ClusterEvent,
	ClusterStatus,
	Confirmation,
	Entry,
	EntryBody,
	HardState,
	LogState,
	LogStore,
	Member,
	MemberKind,
	MemberStatus,
	Message,
	PrevoteMessage,
	PrevoteReplyMessage,
	Role,
	Snapshot,
	SnapshotChunkMessage,
	SnapshotData,
	SnapshotMessage,
	SnapshotPoint,
	SnapshotReader,
	SnapshotWriter,
	TimeoutNowMessage,
	Transport,
	VoteMessage,
	VoteReplyMessage,
	WitnessState,
	WitnessStore,
} from "./types.ts";
