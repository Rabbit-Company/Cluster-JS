/**
 * What a member of the cluster is.
 *
 * - `node`: holds the log and the data, and can lead.
 * - `witness`: holds no data. It only votes and remembers how far the log went, so two nodes and one
 *   witness can fail over safely.
 */
export type MemberKind = "node" | "witness";

/** One member of the cluster. */
export interface Member {
	/** The id of the member, unique in the cluster. */
	id: string;
	/** Whether the member holds data or only votes. */
	kind: MemberKind;
	/** Whether the member's vote counts. The leader keeps the number of voters odd on its own. */
	voter: boolean;
	/** Where other members reach it. The core never reads it and hands it to the transport as it is. */
	address?: string;
}

/** The membership of the cluster. Every change is one entry in the log. */
export interface ClusterConfig {
	/** Goes up by one each time a leader is forced. Members let a higher generation replace entries they held as final. */
	generation: number;
	/** Every member, voting or not. */
	members: Member[];
}

/** What an entry carries, without its place in the log. */
export type EntryBody = { kind: "noop" } | { kind: "config"; config: ClusterConfig } | { kind: "data"; data: Uint8Array };

/** One entry of the replicated log. */
export type Entry = { index: number; term: number } & EntryBody;

/** The state a member must keep across restarts before it answers anyone. */
export interface HardState {
	/** The newest term the member has seen. */
	term: number;
	/** Who got the member's vote in that term. */
	votedFor: string | null;
	/** Whether the member leads that term. Stores use it to refuse writes that do not come from the leader. */
	leading: boolean;
}

/**
 * The whole state of a node, for members that are too far behind to catch up from entries.
 *
 * A node applies entries before they are final, so its state runs ahead of what the cluster agreed on.
 * A snapshot therefore names the last final entry it covers and carries the entries after it, which the
 * state already includes. The receiver keeps them in its log, so it can still undo them.
 */
export interface Snapshot {
	/** The last final entry the snapshot covers. The receiver's log starts after it. */
	index: number;
	/** The term of that entry. */
	term: number;
	/** The membership at that entry. */
	config: ClusterConfig;
	/** The state itself, in the store's own format. It includes `entries`. */
	data: Uint8Array;
	/** The entries after `index` that the state already includes, in order. */
	entries: Entry[];
}

/** What a store captures for a snapshot. The node adds the membership itself. */
export type SnapshotData = Omit<Snapshot, "config">;

/** What a store reports when it opens. */
export interface LogState {
	/** The saved hard state, or zeroes for a new store. */
	hardState: HardState;
	/** The last entry that was folded into a snapshot, or 0. */
	snapshotIndex: number;
	/** The term of that entry, or 0. */
	snapshotTerm: number;
	/** The membership at that entry, or `null` when there is no snapshot. */
	snapshotConfig: ClusterConfig | null;
	/** The last entry in the log, or `snapshotIndex` when the log is empty. */
	lastIndex: number;
	/** The term of that entry. */
	lastTerm: number;
	/** Every config entry after the snapshot, oldest first. */
	configs: Array<{ index: number; config: ClusterConfig }>;
	/** How far the log was final when the store last heard, if it remembers. A lower value than the truth is fine. */
	commitIndex?: number;
}

/**
 * Where a node keeps its log and hard state.
 *
 * Every method must be durable by the time its promise resolves, and `append`, `appendLocal`, `truncate`
 * and `install` must each be all or nothing. A store that also holds the application's data applies entries
 * inside `append` and undoes them inside `truncate`, so the data and the log can never disagree.
 */
export interface LogStore {
	/** Opens the store and reports what it holds. */
	open(): Promise<LogState>;
	/** Saves the hard state. */
	saveHardState(state: HardState): Promise<void>;
	/** Reports the end of the log. The node asks after the application wrote entries on its own. */
	tail(): Promise<{ lastIndex: number; lastTerm: number }>;
	/** Returns the term of one entry, or `undefined` when the store no longer holds it. */
	term(index: number): Promise<number | undefined>;
	/**
	 * Returns entries in order, starting at `from` and ending at `to` at the latest.
	 * It stops early once `maxBytes` of data are collected, but always returns the first entry.
	 */
	entries(from: number, to: number, maxBytes: number): Promise<Entry[]>;
	/** Adds entries at the end of the log on the leader and gives them their indexes. */
	appendLocal(term: number, bodies: EntryBody[]): Promise<Entry[]>;
	/** Adds entries received from the leader. They always follow the current end of the log. */
	append(entries: Entry[]): Promise<void>;
	/** Removes every entry from `from` on, and undoes what they did. */
	truncate(from: number): Promise<void>;
	/** Tells the store that entries up to `index` are final. The store may remember it for {@link LogState.commitIndex}. */
	commit?(index: number): void | Promise<void>;
	/** Drops entries up to `index`, which the store keeps as its snapshot point with this term and membership. */
	compact(index: number, term: number, config: ClusterConfig): Promise<void>;
	/**
	 * Captures the whole state at the end of the log. `index` is `commitIndex` or an earlier entry the store
	 * still holds, and `entries` are all the entries after it.
	 */
	snapshot(commitIndex: number): Promise<SnapshotData>;
	/**
	 * Replaces the whole state and the log with a snapshot. The state already includes the snapshot's entries,
	 * so the store only records them in its log and does not apply them again.
	 */
	install(snapshot: Snapshot): Promise<void>;
}

/** What a witness must keep across restarts. */
export interface WitnessState {
	/** The newest term the witness has seen. */
	term: number;
	/** Who got the witness's vote in that term. */
	votedFor: string | null;
	/** The newest generation the witness has seen. */
	generation: number;
	/** The term of the last entry a leader reported. */
	lastTerm: number;
	/** The index of the last entry a leader reported. */
	lastIndex: number;
}

/** Where a witness keeps its state. `save` must be durable by the time its promise resolves. */
export interface WitnessStore {
	/** Loads the saved state, or `null` for a new witness. */
	load(): Promise<WitnessState | null>;
	/** Saves the state. */
	save(state: WitnessState): Promise<void>;
}

/** Asks whether a member would vote for the sender, without changing anything. */
export interface PrevoteMessage {
	type: "prevote";
	/** The term the sender would start. */
	term: number;
	/** The generation of the sender's membership. */
	generation: number;
	lastIndex: number;
	lastTerm: number;
}

/** Answers a {@link PrevoteMessage}. */
export interface PrevoteReplyMessage {
	type: "prevoteReply";
	/** The term from the question. */
	term: number;
	granted: boolean;
	/** The term the answering member is in. */
	voterTerm: number;
}

/** Asks for a vote. */
export interface VoteMessage {
	type: "vote";
	term: number;
	/** The generation of the sender's membership. */
	generation: number;
	lastIndex: number;
	lastTerm: number;
	/** Set when the leader itself asked the sender to take over, so members vote even though they still hear the leader. */
	transfer: boolean;
}

/** Answers a {@link VoteMessage}. */
export interface VoteReplyMessage {
	type: "voteReply";
	term: number;
	granted: boolean;
}

/** Carries entries from the leader, or only its heartbeat. A witness gets the leader's position in `prevIndex` and `prevTerm`. */
export interface AppendMessage {
	type: "append";
	term: number;
	/** Counts the leader's messages to this member, so answers can be matched. */
	seq: number;
	prevIndex: number;
	prevTerm: number;
	entries: Entry[];
	/** How far the log is final. */
	commit: number;
	/** The generation of the leader's membership. */
	generation: number;
	/** The leader's steady clock when it sent the message. The answer repeats it. */
	sentAt: number;
	/** The leader's wall clock when it sent the message. */
	wallSentAt: number;
	/** How far the receiver's wall clock is from the leader's, as the leader last measured it. */
	clockOffset?: number;
}

/** Answers an {@link AppendMessage} or a {@link SnapshotMessage}. */
export interface AppendReplyMessage {
	type: "appendReply";
	term: number;
	seq: number;
	success: boolean;
	/** On success, how far the member's log matches the leader's. Otherwise where the leader should try next. */
	matchIndex: number;
	sentAt: number;
	wallSentAt: number;
	/** The member's wall clock when it answered. */
	wallAt: number;
}

/** Carries a whole snapshot to a member that is too far behind. */
export interface SnapshotMessage {
	type: "snapshot";
	term: number;
	seq: number;
	snapshot: Snapshot;
	generation: number;
	sentAt: number;
	wallSentAt: number;
}

/** Tells a member to start an election at once, when the leader hands over. */
export interface TimeoutNowMessage {
	type: "timeoutNow";
	term: number;
}

/** Every message members exchange. */
export type Message =
	PrevoteMessage | PrevoteReplyMessage | VoteMessage | VoteReplyMessage | AppendMessage | AppendReplyMessage | SnapshotMessage | TimeoutNowMessage;

/**
 * Carries messages between members.
 *
 * `send` never waits and never throws. Messages may be lost, repeated or arrive out of order.
 * The transport must make sure a message really comes from the member it names.
 */
export interface Transport {
	/** Sends one message to a member, if it can be reached. */
	send(to: string, message: Message): void;
}

/** The clocks a member reads. */
export interface Clock {
	/** A steady clock in milliseconds that never jumps, for timeouts and leases. */
	now(): number;
	/** The wall clock in milliseconds since the epoch, only for measuring how far clocks are apart. */
	wall(): number;
}

/** The role a node plays right now. */
export type Role = "follower" | "candidate" | "leader";

/** What a node reports about another member. */
export interface MemberStatus extends Member {
	/** How far the member's log matches the leader's. Only the leader knows. */
	matchIndex?: number;
	/** Milliseconds since the member last answered. Only the leader knows. */
	lastSeen?: number;
	/** How far the member's wall clock is from the leader's, in milliseconds. Only the leader knows. */
	clockOffset?: number;
}

/** What a node reports about itself and the cluster. */
export interface ClusterStatus {
	id: string;
	role: Role;
	term: number;
	/** The leader this node follows, or `null` when it knows none. */
	leaderId: string | null;
	lastIndex: number;
	commitIndex: number;
	/** The first entry the node still holds is the one after this. */
	snapshotIndex: number;
	/** Whether this node leads and may act on its own until the lease runs out. */
	leaseValid: boolean;
	/** Whether the leader confirms writes although a node that used to hold a copy is missing. */
	degraded: boolean;
	/** How far this node's wall clock is from the leader's, in milliseconds, when it is known. */
	clockOffset?: number;
	config: ClusterConfig;
	members: MemberStatus[];
}

/** What a confirmed write tells its writer. */
export interface Confirmation {
	index: number;
	term: number;
	/** How many nodes held the entry when it was confirmed. 0 when this node no longer led and cannot know. */
	copies: number;
}

/** Something that happened on a node. */
export type ClusterEvent =
	| { type: "role"; role: Role; term: number }
	| { type: "leader"; leaderId: string | null; term: number }
	| { type: "commit"; index: number }
	| { type: "config"; config: ClusterConfig; index: number }
	| { type: "degraded"; degraded: boolean }
	| { type: "diverged"; from: number; to: number; final: number }
	| { type: "snapshot"; index: number }
	| { type: "halted"; error: unknown };
