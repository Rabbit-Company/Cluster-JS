import { ClusterError } from "./errors.ts";
import { cloneConfig, comparePosition, desiredVoters, quorumSize, reachedBy, voterDifference, votersOf } from "./quorum.ts";
import type {
	AppendMessage,
	AppendReplyMessage,
	Clock,
	ClusterConfig,
	ClusterEvent,
	ClusterStatus,
	Confirmation,
	Entry,
	EntryBody,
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
	SnapshotMessage,
	SnapshotReader,
	SnapshotWriter,
	TimeoutNowMessage,
	Transport,
	VoteMessage,
	VoteReplyMessage,
} from "./types.ts";
import { isMessage } from "./validate.ts";

/** Options for {@link ClusterNode}. */
export interface ClusterNodeOptions {
	/** The id of this node, unique in the cluster and the same after every restart. */
	id: string;
	/** Where the node keeps its log and hard state. */
	store: LogStore;
	/** How the node reaches other members. */
	transport: Transport;
	/** The clocks to read. Default: `performance.now()` and `Date.now()`. */
	clock?: Clock;
	/** A source of random numbers from 0 up to 1, for spreading election timeouts. Default: `Math.random`. */
	random?: () => number;
	/** Where other members reach this node. Stored in the membership when the node starts a new cluster. */
	address?: string;
	/** The fingerprint of this node's certificate. Stored in the membership when the node starts a new cluster. */
	fingerprint?: string;
	/** Start a new cluster with this node as its only member, when the store is empty. A node that joins leaves it off. */
	bootstrap?: boolean;
	/** Milliseconds between heartbeats. Default: 250. */
	heartbeatInterval?: number;
	/** Milliseconds without a word from the leader before a node may stand for election. Default: 2000. */
	electionTimeout?: number;
	/** The part of `electionTimeout` a leader trusts its own lease for. The rest covers clocks that run at different speeds. Default: 0.8. */
	leaseRatio?: number;
	/** How many nodes must hold an entry before its writer is told it is safe. Default: 2. */
	minCopies?: number;
	/**
	 * Milliseconds the leader waits for a second copy before it confirms alone and reports that it is degraded.
	 * `Infinity` makes it wait for as long as it takes. Default: 2000.
	 */
	soloTimeout?: number;
	/** Milliseconds a writer waits for a confirmation before it gets a `timeout` error. Default: 30000. */
	confirmTimeout?: number;
	/** The most data, in bytes, one message carries. Default: 1 MiB. */
	maxBatchBytes?: number;
	/**
	 * How many final entries the node keeps in its log for members that fall behind. It drops older ones on its own,
	 * and a member that needs them gets a snapshot. `Infinity` keeps everything until you call `compact`. Default: 10000.
	 */
	keepEntries?: number;
	/** How many unanswered messages with entries the leader keeps in flight for one member. Default: 64. */
	maxInflight?: number;
	/** How far, in milliseconds, this node's wall clock may be from the leader's before it stands back in elections. Default: 5000. */
	maxClockOffset?: number;
	/** Extra milliseconds this node waits before it stands, so preferred nodes win first. */
	electionDelay?: () => number;
	/** Whether this node may lead right now. A node that still lacks part of its data answers `false`. */
	electable?: () => boolean;
	/** Whether the leader keeps the number of voters odd on its own. Default: `true`. */
	manageVoters?: boolean;
	/** Called for everything that happens on the node. */
	onEvent?: (event: ClusterEvent) => void;
	/**
	 * Called with the entries this node is about to remove because a forced leader replaced them.
	 * Some of them may have been final. Use it to save what they held.
	 */
	onDiverged?: (entries: Entry[]) => void | Promise<void>;
}

interface Peer {
	id: string;
	kind: MemberKind;
	next: number;
	match: number;
	seq: number;
	resetSeq: number;
	probe: number;
	inflight: number[];
	lastSent: number;
	ackSentAt: number;
	lastSeen: number;
	synced: boolean;
	needsSnapshot: boolean;
	snapshot: Snapshot | null;
	snapshotSentAt: number;
	stream: Stream | null;
	clockOffset?: number;
}

interface Stream {
	id: number;
	reader: SnapshotReader;
	config: ClusterConfig;
	number: number;
	data: Uint8Array;
	last: boolean;
	firstSeq: number;
	sentAt: number;
}

interface Install {
	from: string;
	term: number;
	stream: number;
	next: number;
	index: number;
	indexTerm: number;
	config: ClusterConfig;
	forced: boolean;
	lost: Entry[] | null;
	writer: SnapshotWriter;
}

interface Waiter {
	index: number;
	term: number;
	durable: boolean;
	held: boolean;
	deadline: number;
	resolve: (confirmation: Confirmation) => void;
	reject: (error: ClusterError) => void;
}

interface Transfer {
	target: string;
	deadline: number;
	sent: boolean;
	resolve: () => void;
	reject: (error: ClusterError) => void;
}

const EMPTY_CONFIG: ClusterConfig = { generation: 0, members: [] };
const EMPTY_BYTES = new Uint8Array(0);

const defaultClock: Clock = { now: () => performance.now(), wall: () => Date.now() };

/**
 * One data node of a cluster.
 *
 * The node elects a leader together with the other voters, copies the leader's log and tells writers when their
 * entries are safe. It does no input or output of its own: give it a store and a transport, call {@link tick}
 * regularly and pass every message from other members to {@link receive}.
 */
export class ClusterNode {
	/** The id of this node. */
	readonly id: string;
	readonly #store: LogStore;
	readonly #transport: Transport;
	readonly #clock: Clock;
	readonly #random: () => number;
	readonly #options: ClusterNodeOptions;
	readonly #heartbeatInterval: number;
	readonly #electionTimeout: number;
	readonly #leaseDuration: number;
	readonly #minCopies: number;
	readonly #soloTimeout: number;
	readonly #confirmTimeout: number;
	readonly #maxBatchBytes: number;
	readonly #keepEntries: number;
	readonly #maxInflight: number;
	readonly #maxClockOffset: number;
	readonly #manageVoters: boolean;

	#queue: Promise<void> = Promise.resolve();
	readonly #listeners = new Set<(event: ClusterEvent) => void>();
	#started = false;
	#halted: ClusterError | null = null;
	#stopped = false;

	#role: Role = "follower";
	#term = 0;
	#votedFor: string | null = null;
	#leaderId: string | null = null;
	#snapshotIndex = 0;
	#snapshotTerm = 0;
	#lastIndex = 0;
	#lastTerm = 0;
	#commitIndex = 0;
	#configs: Array<{ index: number; config: ClusterConfig }> = [{ index: 0, config: EMPTY_CONFIG }];

	#electionDeadline = 0;
	#lastLeaderContact = 0;
	#campaignTerm = 0;
	#prevotes = new Set<string>();
	#votes = new Set<string>();
	#clockOffset: number | undefined;

	#peers = new Map<string, Peer>();
	#leadSince = 0;
	#termStartIndex = 0;
	#leaseRevoked = false;
	#degraded = false;
	#replicatedAtDegrade = 0;
	#checkpoints: Array<{ index: number; at: number }> = [];
	#transfer: Transfer | null = null;
	#waiters: Waiter[] = [];
	#lastWaiterSweep = 0;
	#streamId = 0;
	#install: Install | null = null;
	#installed: { from: string; term: number; stream: number; number: number } | null = null;

	/**
	 * Creates a node. Call {@link start} before anything else.
	 *
	 * @param options - The id, the store, the transport and the timing of the node.
	 */
	constructor(options: ClusterNodeOptions) {
		if (!options.id) throw new ClusterError("invalid", "A node needs an id");
		this.id = options.id;
		this.#options = options;
		this.#store = options.store;
		this.#transport = options.transport;
		this.#clock = options.clock ?? defaultClock;
		this.#random = options.random ?? Math.random;
		this.#heartbeatInterval = positive(options.heartbeatInterval, 250, "heartbeatInterval");
		this.#electionTimeout = positive(options.electionTimeout, 2000, "electionTimeout");
		const leaseRatio = options.leaseRatio ?? 0.8;
		if (!(leaseRatio > 0 && leaseRatio < 1)) throw new ClusterError("invalid", "leaseRatio must be above 0 and below 1");
		this.#leaseDuration = this.#electionTimeout * leaseRatio;
		this.#minCopies = Math.floor(positive(options.minCopies, 2, "minCopies"));
		this.#soloTimeout = options.soloTimeout === Infinity ? Infinity : positive(options.soloTimeout, 2000, "soloTimeout");
		this.#confirmTimeout = positive(options.confirmTimeout, 30_000, "confirmTimeout");
		this.#maxBatchBytes = positive(options.maxBatchBytes, 1024 * 1024, "maxBatchBytes");
		this.#keepEntries = options.keepEntries === Infinity ? Infinity : positive(options.keepEntries, 10_000, "keepEntries");
		this.#maxInflight = Math.floor(positive(options.maxInflight, 64, "maxInflight"));
		this.#maxClockOffset = positive(options.maxClockOffset, 5000, "maxClockOffset");
		this.#manageVoters = options.manageVoters ?? true;
		if (this.#heartbeatInterval * 2 > this.#electionTimeout) {
			throw new ClusterError("invalid", "electionTimeout must be at least twice the heartbeatInterval");
		}
	}

	/**
	 * Opens the store and gets the node ready. With `bootstrap` and an empty log it starts a new cluster
	 * with this node as the only member. What the store already holds at that moment is where the cluster starts,
	 * so every member that joins later receives it as a snapshot.
	 */
	start(): Promise<void> {
		return this.#run(async () => {
			if (this.#started) return;
			const state = await this.#store.open();
			const now = this.#clock.now();
			this.#term = state.hardState.term;
			this.#votedFor = state.hardState.votedFor;
			this.#snapshotIndex = state.snapshotIndex;
			this.#snapshotTerm = state.snapshotTerm;
			this.#lastIndex = state.lastIndex;
			this.#lastTerm = state.lastTerm;
			this.#commitIndex = Math.min(state.lastIndex, Math.max(state.snapshotIndex, state.commitIndex ?? 0));
			this.#configs = [{ index: state.snapshotIndex, config: state.snapshotConfig ?? EMPTY_CONFIG }, ...state.configs];
			if (state.hardState.leading) await this.#saveHardState(false);

			if (this.#config.members.length === 0 && this.#lastIndex === 0 && this.#options.bootstrap) {
				const member: Member = { id: this.id, kind: "node", voter: true };
				if (this.#options.address !== undefined) member.address = this.#options.address;
				if (this.#options.fingerprint !== undefined) member.fingerprint = this.#options.fingerprint;
				const entries = await this.#store.appendLocal(this.#term, [{ kind: "config", config: { generation: 0, members: [member] } }]);
				this.#noteEntries(entries);
			}

			const founders = this.#config.members;
			if (this.#snapshotIndex === 0 && this.#lastIndex === 1 && founders.length === 1 && founders[0]!.id === this.id) {
				const config = cloneConfig(this.#config);
				await this.#store.commit?.(1);
				await this.#store.compact(1, this.#lastTerm, config);
				this.#snapshotIndex = 1;
				this.#snapshotTerm = this.#lastTerm;
				this.#configs = [{ index: 1, config }];
				this.#commitIndex = 1;
			}

			this.#lastLeaderContact = now;
			this.#resetElectionDeadline(now);
			if (this.#votesAlone()) {
				this.#lastLeaderContact = now - this.#electionTimeout;
				this.#electionDeadline = now;
			}
			this.#started = true;
		});
	}

	/**
	 * Stops the node for good. Writes that still wait fail with `unknown_outcome`, `tick` and `receive` do nothing
	 * from then on, and every other call fails with `halted`. Call it before you close the store. To run again,
	 * make a new node on the same store.
	 */
	stop(): Promise<void> {
		const result = this.#queue.then(() => {
			this.#stopped = true;
			if (!this.#halted) this.#shut(new ClusterError("halted", "The node was stopped"));
		});
		this.#queue = result;
		return result;
	}

	/** Lets the node check its timers. Call it every 20 to 50 milliseconds. */
	tick(): Promise<void> {
		if (this.#stopped) return Promise.resolve();
		return this.#run(() => this.#onTick(this.#clock.now()));
	}

	/**
	 * Hands the node a message from another member.
	 *
	 * @param from - The member that sent it, as the transport verified it.
	 * @param message - The message. Anything that is not a well-formed message is dropped.
	 */
	receive(from: string, message: Message): Promise<void> {
		if (this.#stopped) return Promise.resolve();
		return this.#run(() => this.#onMessage(from, message, this.#clock.now()));
	}

	/**
	 * Adds an entry to the log and waits until it is safe.
	 *
	 * @param data - What the entry carries.
	 * @param options - `timeout` in milliseconds overrides `confirmTimeout`.
	 * @returns Where the entry is and how many nodes held it.
	 * @throws {ClusterError} `not_leader` on a node that does not lead, and the codes of {@link confirm}.
	 */
	async propose(data: Uint8Array, options: { timeout?: number } = {}): Promise<Confirmation> {
		const waiting = await this.#run(async () => {
			this.#requireWritable();
			const now = this.#clock.now();
			const entries = await this.#store.appendLocal(this.#term, [{ kind: "data", data }]);
			this.#noteEntries(entries, now);
			const entry = entries[entries.length - 1]!;
			const promise = this.#wait(entry.index, entry.term, true, now + (options.timeout ?? this.#confirmTimeout));
			await this.#afterAppend(now);
			return { promise };
		});
		return await waiting.promise;
	}

	/**
	 * Waits until an entry that the application wrote into the store on its own is safe.
	 *
	 * @param index - The index the store gave the entry.
	 * @param term - The term the store gave the entry.
	 * @param options - `timeout` in milliseconds overrides `confirmTimeout`.
	 * @returns Where the entry is and how many nodes held it.
	 * @throws {ClusterError} `discarded` when another entry became final in its place, `unknown_outcome` or `timeout` when the node could not find out.
	 */
	async confirm(index: number, term: number, options: { timeout?: number } = {}): Promise<Confirmation> {
		const waiting = await this.#run(async () => {
			const now = this.#clock.now();
			if (this.#role === "leader") await this.#refreshTail(now);
			if (index <= this.#snapshotIndex) {
				const kept = (index === this.#snapshotIndex && term === this.#snapshotTerm) || (this.#role === "leader" && term === this.#term);
				if (kept) return { promise: Promise.resolve<Confirmation>({ index, term, copies: 0 }) };
				throw new ClusterError("unknown_outcome", `Entry ${index} is no longer in the log, so this node cannot tell whether it became final`, {
					leaderId: this.#leaderId,
				});
			}
			const found = index > this.#lastIndex ? undefined : await this.#termAt(index);
			if (found !== term && index <= this.#commitIndex) {
				throw new ClusterError("discarded", `Another entry became final in place of entry ${index}`, { leaderId: this.#leaderId });
			}
			const promise = this.#wait(index, term, true, now + (options.timeout ?? this.#confirmTimeout), found === term);
			if (this.#role === "leader") await this.#afterAppend(now);
			else this.#settleWaiters();
			return { promise };
		});
		return await waiting.promise;
	}

	/**
	 * How many nodes must hold a write right now before the leader calls it safe, counting the leader itself. It is
	 * `minCopies`, or fewer once nodes that used to answer have been silent for `soloTimeout`. Whatever keeps data
	 * outside the log, such as files, can hold its writes to the same rule.
	 */
	get copiesNeeded(): number {
		return Math.min(this.#minCopies, this.#reachableCopies(this.#clock.now()));
	}

	/**
	 * Calls a listener for every event from now on, next to `onEvent`.
	 *
	 * @param listener - Called for every event. What it throws is ignored.
	 * @returns A function that stops the calls.
	 */
	subscribe(listener: (event: ClusterEvent) => void): () => void {
		this.#listeners.add(listener);
		return () => {
			this.#listeners.delete(listener);
		};
	}

	/**
	 * Adds a member, without a vote at first. The leader gives it a vote once it has caught up, if that keeps the voters odd.
	 *
	 * @param member - The id, the kind, the address and the certificate fingerprint of the new member.
	 * @throws {ClusterError} `not_leader`, `not_ready` while another change is in flight, or `invalid` for an id that exists.
	 */
	async addMember(member: { id: string; kind: MemberKind; address?: string; fingerprint?: string }): Promise<void> {
		await this.#changeMembership((config) => {
			if (!member.id) throw new ClusterError("invalid", "A member needs an id");
			if (config.members.some((existing) => existing.id === member.id)) throw new ClusterError("invalid", `Member ${member.id} already exists`);
			const added: Member = { id: member.id, kind: member.kind, voter: false };
			if (member.address !== undefined) added.address = member.address;
			if (member.fingerprint !== undefined) added.fingerprint = member.fingerprint;
			config.members.push(added);
		});
	}

	/**
	 * Removes a member. The leader cannot remove itself: hand over with {@link transferLeadership} first.
	 *
	 * @param id - The member to remove.
	 * @throws {ClusterError} `not_leader`, `invalid`, or `not_ready` while another change is in flight or when the
	 * voters that still answer would no longer be a majority.
	 */
	async removeMember(id: string): Promise<void> {
		await this.#changeMembership((config) => {
			if (id === this.id) throw new ClusterError("invalid", "The leader cannot remove itself. Transfer leadership first");
			const index = config.members.findIndex((member) => member.id === id);
			if (index < 0) throw new ClusterError("invalid", `Member ${id} does not exist`);
			config.members.splice(index, 1);
		});
	}

	/**
	 * Changes the address of a member.
	 *
	 * @param id - The member to change.
	 * @param address - Its new address.
	 */
	async setMemberAddress(id: string, address: string): Promise<void> {
		await this.#changeMembership((config) => {
			const member = config.members.find((existing) => existing.id === id);
			if (!member) throw new ClusterError("invalid", `Member ${id} does not exist`);
			member.address = address;
		});
	}

	/**
	 * Hands leadership to another node without losing anything. The leader stops taking writes, waits until the
	 * target has every entry and then tells it to take over.
	 *
	 * @param target - The node to hand over to. Default: the node that is furthest along.
	 * @returns When this node no longer leads.
	 * @throws {ClusterError} `not_leader`, `invalid` for an unknown target, `not_ready` for one that does not answer,
	 * or `timeout` when the handover did not finish.
	 */
	async transferLeadership(target?: string): Promise<void> {
		const waiting = await this.#run(async () => {
			if (this.#role !== "leader") throw this.#notLeader();
			if (this.#transfer) throw new ClusterError("transferring", "A handover is already under way");
			const now = this.#clock.now();
			const chosen = target ?? this.#bestSuccessor();
			const member = this.#config.members.find((existing) => existing.id === chosen);
			if (!chosen || !member || member.kind !== "node" || chosen === this.id) {
				throw new ClusterError("invalid", "There is no other node to hand over to");
			}
			const peer = this.#peers.get(chosen);
			if (!peer || now - peer.lastSeen > this.#heartbeatInterval * 4) {
				throw new ClusterError("not_ready", `Node ${chosen} does not answer, so it cannot take over`);
			}
			const promise = new Promise<void>((resolve, reject) => {
				this.#transfer = { target: chosen, deadline: now + this.#electionTimeout, sent: false, resolve, reject };
			});
			promise.catch(() => undefined);
			await this.#driveTransfer(now);
			return { promise };
		});
		await waiting.promise;
	}

	/**
	 * Makes this node the leader without asking anyone. Use it only when the other voters are gone for good,
	 * because a leader that is still running elsewhere keeps taking writes that this node will never see.
	 * Every other member loses its vote until the new leader gives it back.
	 */
	forceLeader(): Promise<void> {
		return this.#run(async () => {
			const now = this.#clock.now();
			const self = this.#config.members.find((member) => member.id === this.id);
			if (self && self.kind !== "node") throw new ClusterError("invalid", "Only a node can lead");
			const members = this.#config.members.map((member) => ({ ...member, voter: member.id === this.id }));
			if (!self) {
				const member: Member = { id: this.id, kind: "node", voter: true };
				if (this.#options.address !== undefined) member.address = this.#options.address;
				if (this.#options.fingerprint !== undefined) member.fingerprint = this.#options.fingerprint;
				members.push(member);
			}
			if (this.#role === "leader") this.#leaveLeadership("Leadership was forced again");
			this.#term += 1;
			this.#votedFor = this.id;
			await this.#lead(now, [{ kind: "config", config: { generation: this.#config.generation + 1, members } }]);
		});
	}

	/**
	 * Drops old entries from the log to save space. Entries that are not final yet are always kept.
	 *
	 * @param index - The last entry to drop.
	 */
	compact(index: number): Promise<void> {
		return this.#run(() => this.#compactTo(index));
	}

	/** Whether this node leads and its lease has not run out. Only then may it act for the cluster on its own. */
	leaseValid(): boolean {
		return this.#leaseValidAt(this.#clock.now());
	}

	/** Reports the node's view of itself and the cluster. */
	status(): ClusterStatus {
		const now = this.#clock.now();
		const leading = this.#role === "leader";
		const members: MemberStatus[] = this.#config.members.map((member) => {
			const status: MemberStatus = { ...member };
			const peer = leading ? this.#peers.get(member.id) : undefined;
			if (peer) {
				status.matchIndex = peer.match;
				if (Number.isFinite(peer.lastSeen)) status.lastSeen = now - peer.lastSeen;
				if (peer.clockOffset !== undefined) status.clockOffset = peer.clockOffset;
			} else if (leading && member.id === this.id) {
				status.matchIndex = this.#lastIndex;
				status.lastSeen = 0;
				status.clockOffset = 0;
			}
			return status;
		});
		const status: ClusterStatus = {
			id: this.id,
			role: this.#role,
			term: this.#term,
			leaderId: this.#leaderId,
			lastIndex: this.#lastIndex,
			commitIndex: this.#commitIndex,
			snapshotIndex: this.#snapshotIndex,
			leaseValid: this.#leaseValidAt(now),
			degraded: leading && this.#degraded,
			config: cloneConfig(this.#config),
			configIndex: this.#configIndex,
			members,
		};
		if (this.#clockOffset !== undefined && !leading) status.clockOffset = this.#clockOffset;
		return status;
	}

	get #config(): ClusterConfig {
		return this.#configs[this.#configs.length - 1]!.config;
	}

	get #configIndex(): number {
		return this.#configs[this.#configs.length - 1]!.index;
	}

	#configAt(index: number): ClusterConfig {
		let found = this.#configs[0]!.config;
		for (const item of this.#configs) {
			if (item.index > index) break;
			found = item.config;
		}
		return found;
	}

	#run<T>(task: () => Promise<T>): Promise<T> {
		const result = this.#queue.then(async () => {
			if (this.#halted) throw this.#halted;
			try {
				return await task();
			} catch (error) {
				if (error instanceof ClusterError && error.code !== "halted") throw error;
				throw this.#halt(error);
			}
		});
		this.#queue = result.then(
			() => undefined,
			() => undefined,
		);
		return result;
	}

	#halt(error: unknown): ClusterError {
		if (this.#halted) return this.#halted;
		const halted =
			error instanceof ClusterError && error.code === "halted" ? error : new ClusterError("halted", "The node stopped after a failure", { cause: error });
		this.#shut(halted);
		this.#emit({ type: "halted", error: halted.cause ?? halted });
		return halted;
	}

	#shut(halted: ClusterError): void {
		this.#halted = halted;
		this.#failWaiters(() => new ClusterError("unknown_outcome", "The node stopped before the entry was confirmed"));
		this.#transfer?.reject(new ClusterError("unknown_outcome", "The node stopped during the handover"));
		this.#transfer = null;
		for (const peer of this.#peers.values()) this.#closeStream(peer);
		const install = this.#install;
		this.#install = null;
		if (install) void install.writer.abort().catch(() => undefined);
	}

	#emit(event: ClusterEvent): void {
		try {
			this.#options.onEvent?.(event);
		} catch {}
		for (const listener of this.#listeners) {
			try {
				listener(event);
			} catch {}
		}
	}

	#send(to: string, message: Message): void {
		try {
			this.#transport.send(to, message);
		} catch {
			return;
		}
	}

	async #saveHardState(leading: boolean): Promise<void> {
		await this.#abortInstall();
		await this.#store.saveHardState({ term: this.#term, votedFor: this.#votedFor, leading });
	}

	async #compactTo(index: number): Promise<void> {
		let upTo = Math.min(index, this.#commitIndex);
		for (const peer of this.#peers.values()) {
			if (peer.stream) upTo = Math.min(upTo, peer.stream.reader.index);
		}
		if (upTo <= this.#snapshotIndex) return;
		const term = await this.#termAt(upTo);
		if (term === undefined) return;
		const config = this.#configAt(upTo);
		await this.#store.compact(upTo, term, cloneConfig(config));
		this.#snapshotIndex = upTo;
		this.#snapshotTerm = term;
		const later = this.#configs.filter((item) => item.index > upTo);
		this.#configs = [{ index: upTo, config }, ...later];
	}

	async #trim(): Promise<void> {
		if (this.#install || this.#commitIndex - this.#snapshotIndex <= this.#keepEntries + Math.ceil(this.#keepEntries / 4)) return;
		await this.#compactTo(this.#commitIndex - this.#keepEntries);
	}

	async #abortInstall(): Promise<void> {
		const install = this.#install;
		if (!install) return;
		this.#install = null;
		await install.writer.abort();
	}

	#closeStream(peer: Peer): void {
		const stream = peer.stream;
		if (!stream) return;
		peer.stream = null;
		try {
			stream.reader.close();
		} catch {}
	}

	async #termAt(index: number): Promise<number | undefined> {
		if (index === 0) return 0;
		if (index === this.#lastIndex) return this.#lastTerm;
		if (index === this.#snapshotIndex) return this.#snapshotTerm;
		if (index < this.#snapshotIndex || index > this.#lastIndex) return undefined;
		return await this.#store.term(index);
	}

	#isVoter(id: string): boolean {
		return this.#config.members.some((member) => member.id === id && member.voter);
	}

	#votesAlone(): boolean {
		const voters = votersOf(this.#config);
		return voters.length === 1 && voters[0]!.id === this.id && voters[0]!.kind === "node";
	}

	#canStand(): boolean {
		const self = this.#config.members.find((member) => member.id === this.id);
		if (!self || !self.voter || self.kind !== "node") return false;
		return this.#options.electable ? this.#options.electable() : true;
	}

	#resetElectionDeadline(now: number): void {
		let wait = this.#electionTimeout * (1 + this.#random());
		if (this.#options.electionDelay) wait += Math.max(0, this.#options.electionDelay());
		if (this.#clockOffset !== undefined && Math.abs(this.#clockOffset) > this.#maxClockOffset) wait += this.#electionTimeout * 2;
		this.#electionDeadline = now + wait;
	}

	#quorumAckTime(now: number): number {
		const acks = votersOf(this.#config).map((voter) => (voter.id === this.id ? now : (this.#peers.get(voter.id)?.ackSentAt ?? -Infinity)));
		return reachedBy(acks, quorumSize(this.#config), -Infinity);
	}

	#quorumContact(now: number): number {
		return Math.max(this.#quorumAckTime(now), this.#leadSince);
	}

	#leaseValidAt(now: number): boolean {
		if (this.#role !== "leader" || this.#halted || this.#leaseRevoked) return false;
		return now < this.#quorumAckTime(now) + this.#leaseDuration;
	}

	#hasLiveLeader(now: number): boolean {
		if (this.#role === "leader") return now < this.#quorumContact(now) + this.#electionTimeout;
		return now - this.#lastLeaderContact < this.#electionTimeout;
	}

	#setLeader(leaderId: string | null): void {
		if (this.#leaderId === leaderId) return;
		this.#leaderId = leaderId;
		this.#emit({ type: "leader", leaderId, term: this.#term });
	}

	#setRole(role: Role): void {
		if (this.#role === role) return;
		this.#role = role;
		this.#emit({ type: "role", role, term: this.#term });
	}

	#notLeader(): ClusterError {
		return new ClusterError("not_leader", "This node does not lead the cluster", { leaderId: this.#leaderId === this.id ? null : this.#leaderId });
	}

	#requireWritable(): void {
		if (this.#role !== "leader") throw this.#notLeader();
		if (this.#transfer) throw new ClusterError("transferring", "The leader is handing over and takes no writes for a moment");
	}

	#noteEntries(entries: Entry[], now?: number): void {
		let configChanged = false;
		for (const entry of entries) {
			if (entry.index <= this.#lastIndex) continue;
			this.#lastIndex = entry.index;
			this.#lastTerm = entry.term;
			if (entry.kind === "config") {
				this.#configs.push({ index: entry.index, config: cloneConfig(entry.config) });
				this.#emit({ type: "config", config: cloneConfig(entry.config), index: entry.index });
				configChanged = true;
			}
		}
		if (this.#role === "leader" && now !== undefined) {
			this.#noteCheckpoint(now);
			if (configChanged) this.#syncPeers(now);
		}
	}

	#noteCheckpoint(now: number): void {
		const last = this.#checkpoints[this.#checkpoints.length - 1];
		if (last && last.index >= this.#lastIndex) return;
		if (last && now - last.at < this.#soloTimeout / 8) {
			last.index = this.#lastIndex;
			return;
		}
		this.#checkpoints.push({ index: this.#lastIndex, at: now });
		if (this.#checkpoints.length <= 256) return;
		const merged: Array<{ index: number; at: number }> = [];
		for (let i = 0; i < this.#checkpoints.length; i += 2) {
			const older = this.#checkpoints[i]!;
			merged.push({ index: this.#checkpoints[i + 1]?.index ?? older.index, at: older.at });
		}
		this.#checkpoints = merged;
	}

	async #refreshTail(now: number): Promise<void> {
		const tail = await this.#store.tail();
		if (tail.lastIndex <= this.#lastIndex) return;
		this.#lastIndex = tail.lastIndex;
		this.#lastTerm = tail.lastTerm;
		if (this.#role === "leader") this.#noteCheckpoint(now);
	}

	async #afterAppend(now: number): Promise<void> {
		await this.#advanceCommit();
		this.#updateDegraded(now);
		await this.#broadcast(now, false);
	}

	#wait(index: number, term: number, durable: boolean, deadline: number, held = true): Promise<Confirmation> {
		const promise = new Promise<Confirmation>((resolve, reject) => {
			const waiter: Waiter = { index, term, durable, held, deadline, resolve, reject };
			let position = this.#waiters.length;
			while (position > 0 && this.#waiters[position - 1]!.index > index) position -= 1;
			this.#waiters.splice(position, 0, waiter);
		});
		promise.catch(() => undefined);
		return promise;
	}

	#copiesOf(index: number): number {
		let copies = this.#lastIndex >= index ? 1 : 0;
		for (const peer of this.#peers.values()) if (peer.kind === "node" && peer.match >= index) copies += 1;
		return copies;
	}

	#replicatedIndex(): number {
		const matches = [this.#lastIndex];
		for (const peer of this.#peers.values()) if (peer.kind === "node" && peer.synced) matches.push(peer.match);
		return reachedBy(matches, Math.min(this.#minCopies, matches.length));
	}

	#reachableCopies(now: number): number {
		let copies = 1;
		for (const peer of this.#peers.values()) {
			if (peer.kind === "node" && peer.synced && now - Math.max(peer.lastSeen, this.#leadSince) < this.#soloTimeout) copies += 1;
		}
		return copies;
	}

	#settleWaiters(): void {
		const leading = this.#role === "leader";
		const safe = leading && !this.#degraded ? Math.min(this.#commitIndex, this.#replicatedIndex()) : this.#commitIndex;
		if (this.#waiters.length === 0 || this.#waiters[0]!.index > this.#commitIndex) return;
		const kept: Waiter[] = [];
		for (const waiter of this.#waiters) {
			if (waiter.index > this.#commitIndex) {
				kept.push(waiter);
			} else if (!waiter.held) {
				waiter.reject(new ClusterError("discarded", `Another entry became final in place of entry ${waiter.index}`, { leaderId: this.#leaderId }));
			} else if (waiter.durable && waiter.index > safe) {
				kept.push(waiter);
			} else {
				waiter.resolve({ index: waiter.index, term: waiter.term, copies: leading ? this.#copiesOf(waiter.index) : 0 });
			}
		}
		this.#waiters = kept;
	}

	#restoreWaiters(entries: Entry[]): void {
		if (entries.length === 0) return;
		const first = entries[0]!.index;
		for (const waiter of this.#waiters) {
			if (waiter.held || waiter.index < first) continue;
			const entry = entries[waiter.index - first];
			if (!entry) break;
			if (entry.term === waiter.term) waiter.held = true;
		}
	}

	#failWaiters(error: (waiter: Waiter) => ClusterError, from = 0): void {
		const kept: Waiter[] = [];
		for (const waiter of this.#waiters) {
			if (waiter.index >= from) waiter.reject(error(waiter));
			else kept.push(waiter);
		}
		this.#waiters = kept;
	}

	#sweepWaiters(now: number): void {
		if (this.#waiters.length === 0 || now - this.#lastWaiterSweep < this.#heartbeatInterval) return;
		this.#lastWaiterSweep = now;
		const kept: Waiter[] = [];
		for (const waiter of this.#waiters) {
			if (now >= waiter.deadline) waiter.reject(new ClusterError("timeout", `Entry ${waiter.index} was not confirmed in time`, { leaderId: this.#leaderId }));
			else kept.push(waiter);
		}
		this.#waiters = kept;
	}

	async #setCommit(index: number): Promise<void> {
		if (index <= this.#commitIndex) return;
		this.#commitIndex = index;
		if (this.#store.commit) await this.#store.commit(index);
		this.#emit({ type: "commit", index });
		this.#settleWaiters();
	}

	async #onTick(now: number): Promise<void> {
		if (!this.#started) return;
		this.#sweepWaiters(now);
		await this.#trim();
		if (this.#role === "leader") {
			if (now >= this.#quorumContact(now) + this.#electionTimeout) {
				await this.#becomeFollower(this.#term, now, "The leader lost contact with most voters");
				return;
			}
			await this.#refreshTail(now);
			await this.#advanceCommit();
			this.#updateDegraded(now);
			if (this.#transfer) await this.#driveTransfer(now);
			else if (this.#manageVoters) await this.#reconcileVoters(now);
			if (this.#role === "leader") await this.#broadcast(now, true);
			return;
		}
		if (now >= this.#electionDeadline) {
			await this.#abortInstall();
			this.#resetElectionDeadline(now);
			if (this.#canStand()) await this.#startPrevote(now);
		}
	}

	async #onMessage(from: string, message: Message, now: number): Promise<void> {
		if (!this.#started || from === this.id || !isMessage(message)) return;
		switch (message.type) {
			case "prevote":
				return this.#onPrevote(from, message, now);
			case "prevoteReply":
				return await this.#onPrevoteReply(from, message, now);
			case "vote":
				return await this.#onVote(from, message, now);
			case "voteReply":
				return await this.#onVoteReply(from, message, now);
			case "append":
				return await this.#onAppend(from, message, now);
			case "appendReply":
				return await this.#onAppendReply(from, message, now);
			case "snapshot":
				return await this.#onSnapshot(from, message, now);
			case "snapshotChunk":
				return await this.#onSnapshotChunk(from, message, now);
			case "timeoutNow":
				return await this.#onTimeoutNow(from, message, now);
		}
	}

	#acceptableCandidate(generation: number, lastTerm: number, lastIndex: number): boolean {
		const own = this.#config.generation;
		if (generation !== own) return generation > own;
		return comparePosition(lastTerm, lastIndex, this.#lastTerm, this.#lastIndex) >= 0;
	}

	async #startPrevote(now: number): Promise<void> {
		this.#campaignTerm = this.#term + 1;
		this.#prevotes = new Set([this.id]);
		if (this.#prevotes.size >= quorumSize(this.#config)) {
			await this.#startElection(now, false);
			return;
		}
		const message: PrevoteMessage = {
			type: "prevote",
			term: this.#campaignTerm,
			generation: this.#config.generation,
			lastIndex: this.#lastIndex,
			lastTerm: this.#lastTerm,
		};
		for (const voter of votersOf(this.#config)) if (voter.id !== this.id) this.#send(voter.id, message);
	}

	#onPrevote(from: string, message: PrevoteMessage, now: number): void {
		const acceptable = this.#acceptableCandidate(message.generation, message.lastTerm, message.lastIndex);
		const granted = message.term > this.#term && acceptable && !this.#hasLiveLeader(now);
		this.#send(from, { type: "prevoteReply", term: message.term, granted, voterTerm: this.#term });
	}

	async #onPrevoteReply(from: string, message: PrevoteReplyMessage, now: number): Promise<void> {
		if (message.voterTerm > this.#term) {
			await this.#becomeFollower(message.voterTerm, now, "A member reported a newer term");
			return;
		}
		if (this.#role === "leader" || this.#campaignTerm !== message.term || message.term !== this.#term + 1) return;
		if (!message.granted || !this.#isVoter(from) || !this.#canStand()) return;
		this.#prevotes.add(from);
		if (this.#prevotes.size >= quorumSize(this.#config)) await this.#startElection(now, false);
	}

	async #startElection(now: number, transfer: boolean): Promise<void> {
		this.#campaignTerm = 0;
		this.#prevotes = new Set();
		this.#term += 1;
		this.#votedFor = this.id;
		this.#votes = new Set([this.id]);
		this.#setLeader(null);
		await this.#saveHardState(false);
		this.#setRole("candidate");
		this.#resetElectionDeadline(now);
		if (this.#votes.size >= quorumSize(this.#config)) {
			await this.#lead(now, []);
			return;
		}
		const message: VoteMessage = {
			type: "vote",
			term: this.#term,
			generation: this.#config.generation,
			lastIndex: this.#lastIndex,
			lastTerm: this.#lastTerm,
			transfer,
		};
		for (const voter of votersOf(this.#config)) if (voter.id !== this.id) this.#send(voter.id, message);
	}

	async #onVote(from: string, message: VoteMessage, now: number): Promise<void> {
		if (message.term > this.#term) {
			const stale = message.generation < this.#config.generation;
			if (stale || (!message.transfer && this.#hasLiveLeader(now))) {
				this.#send(from, { type: "voteReply", term: this.#term, granted: false });
				return;
			}
			await this.#becomeFollower(message.term, now, "A member started an election in a newer term");
		}
		let granted = false;
		if (message.term === this.#term && this.#role === "follower" && (this.#votedFor === null || this.#votedFor === from)) {
			const leaderKnown = this.#leaderId !== null && this.#leaderId !== from;
			if (!leaderKnown && this.#acceptableCandidate(message.generation, message.lastTerm, message.lastIndex)) {
				granted = true;
				if (this.#votedFor !== from) {
					this.#votedFor = from;
					await this.#saveHardState(false);
				}
				this.#resetElectionDeadline(now);
			}
		}
		this.#send(from, { type: "voteReply", term: this.#term, granted });
	}

	async #onVoteReply(from: string, message: VoteReplyMessage, now: number): Promise<void> {
		if (message.term > this.#term) {
			await this.#becomeFollower(message.term, now, "A member reported a newer term");
			return;
		}
		if (this.#role !== "candidate" || message.term !== this.#term || !message.granted || !this.#isVoter(from)) return;
		this.#votes.add(from);
		if (this.#votes.size >= quorumSize(this.#config)) await this.#lead(now, []);
	}

	async #onTimeoutNow(from: string, message: TimeoutNowMessage, now: number): Promise<void> {
		if (message.term !== this.#term || this.#role !== "follower" || from !== this.#leaderId || !this.#canStand()) return;
		await this.#startElection(now, true);
	}

	#newPeer(member: Member, now: number, synced: boolean): Peer {
		return {
			id: member.id,
			kind: member.kind,
			next: member.kind === "witness" ? 0 : this.#lastIndex + 1,
			match: 0,
			seq: 0,
			resetSeq: 0,
			probe: 0,
			inflight: [],
			lastSent: now - this.#heartbeatInterval,
			ackSentAt: -Infinity,
			lastSeen: -Infinity,
			synced,
			needsSnapshot: false,
			snapshot: null,
			snapshotSentAt: -Infinity,
			stream: null,
		};
	}

	#syncPeers(now: number): void {
		const wanted = new Set<string>();
		for (const member of this.#config.members) {
			if (member.id === this.id) continue;
			wanted.add(member.id);
			if (!this.#peers.has(member.id)) this.#peers.set(member.id, this.#newPeer(member, now, false));
		}
		for (const [id, peer] of [...this.#peers]) {
			if (wanted.has(id)) continue;
			this.#closeStream(peer);
			this.#peers.delete(id);
		}
	}

	async #lead(now: number, first: EntryBody[]): Promise<void> {
		this.#campaignTerm = 0;
		this.#votes = new Set();
		await this.#refreshTail(now);
		await this.#saveHardState(true);
		this.#termStartIndex = this.#lastIndex + 1;
		this.#leadSince = now;
		this.#leaseRevoked = false;
		this.#clockOffset = undefined;
		this.#degraded = false;
		this.#checkpoints = [];
		this.#transfer = null;
		this.#peers = new Map();
		for (const member of this.#config.members) {
			if (member.id !== this.id) this.#peers.set(member.id, this.#newPeer(member, now, true));
		}
		this.#setRole("leader");
		this.#setLeader(this.id);
		const entries = await this.#store.appendLocal(this.#term, [...first, { kind: "noop" }]);
		this.#noteEntries(entries, now);
		await this.#afterAppend(now);
	}

	#leaveLeadership(reason: string): void {
		for (const peer of this.#peers.values()) this.#closeStream(peer);
		this.#peers = new Map();
		this.#checkpoints = [];
		if (this.#degraded) {
			this.#degraded = false;
			this.#emit({ type: "degraded", degraded: false });
		}
		if (this.#transfer) {
			const transfer = this.#transfer;
			this.#transfer = null;
			if (transfer.sent) transfer.resolve();
			else transfer.reject(new ClusterError("not_leader", reason));
		}
	}

	async #becomeFollower(term: number, now: number, reason: string): Promise<void> {
		const wasLeader = this.#role === "leader";
		const newer = term > this.#term;
		if (newer) {
			this.#term = term;
			this.#votedFor = null;
		}
		this.#campaignTerm = 0;
		this.#prevotes = new Set();
		this.#votes = new Set();
		if (wasLeader) this.#leaveLeadership(reason);
		if (newer || wasLeader) await this.#saveHardState(false);
		this.#setRole("follower");
		if (newer || wasLeader) this.#setLeader(null);
		if (wasLeader) await this.#refreshTail(now);
		this.#resetElectionDeadline(now);
	}

	async #advanceCommit(): Promise<void> {
		if (this.#role !== "leader") return;
		const matches = votersOf(this.#config).map((voter) => (voter.id === this.id ? this.#lastIndex : (this.#peers.get(voter.id)?.match ?? 0)));
		const reached = reachedBy(matches, quorumSize(this.#config));
		if (reached > this.#commitIndex && reached >= this.#termStartIndex) await this.#setCommit(reached);
		else this.#settleWaiters();
	}

	#updateDegraded(now: number): void {
		if (this.#role !== "leader") return;
		const replicated = this.#replicatedIndex();
		while (this.#checkpoints.length > 0 && this.#checkpoints[0]!.index <= replicated) this.#checkpoints.shift();
		const oldest = this.#checkpoints[0];
		if (!this.#degraded) {
			if (!oldest) return;
			if (now - oldest.at < this.#soloTimeout && this.#reachableCopies(now) >= this.#minCopies) return;
			this.#degraded = true;
			this.#replicatedAtDegrade = replicated;
			this.#emit({ type: "degraded", degraded: true });
			this.#settleWaiters();
			return;
		}
		if (!oldest || (replicated > this.#replicatedAtDegrade && now - oldest.at <= this.#soloTimeout / 4)) {
			this.#degraded = false;
			this.#emit({ type: "degraded", degraded: false });
		}
	}

	async #broadcast(now: number, heartbeat: boolean): Promise<void> {
		for (const peer of [...this.#peers.values()]) {
			if (this.#role !== "leader") return;
			await this.#replicate(peer, now, heartbeat && now - peer.lastSent >= this.#heartbeatInterval);
		}
	}

	#appendMessage(peer: Peer, now: number, prevIndex: number, prevTerm: number, entries: Entry[]): AppendMessage {
		peer.seq += 1;
		peer.lastSent = now;
		const message: AppendMessage = {
			type: "append",
			term: this.#term,
			seq: peer.seq,
			prevIndex,
			prevTerm,
			entries,
			commit: this.#commitIndex,
			generation: this.#config.generation,
			sentAt: now,
			wallSentAt: this.#clock.wall(),
		};
		if (peer.clockOffset !== undefined) message.clockOffset = peer.clockOffset;
		return message;
	}

	async #replicate(peer: Peer, now: number, heartbeat: boolean): Promise<void> {
		if (peer.kind === "witness") {
			const target = this.#degraded ? this.#lastIndex : this.#replicatedIndex();
			if (!heartbeat && target < peer.next) return;
			const term = await this.#termAt(target);
			if (term === undefined) return;
			peer.next = target + 1;
			this.#send(peer.id, this.#appendMessage(peer, now, target, term, []));
			return;
		}

		if (peer.needsSnapshot || peer.next <= this.#snapshotIndex) {
			peer.needsSnapshot = true;
			await this.#replicateSnapshot(peer, now, heartbeat);
			return;
		}

		let sent = false;
		while (peer.next <= this.#lastIndex && peer.inflight.length < this.#maxInflight) {
			const prevIndex = peer.next - 1;
			const prevTerm = await this.#termAt(prevIndex);
			const entries = prevTerm === undefined ? [] : await this.#store.entries(peer.next, this.#lastIndex, this.#maxBatchBytes);
			if (prevTerm === undefined || entries.length === 0) break;
			const message = this.#appendMessage(peer, now, prevIndex, prevTerm, entries);
			peer.next += entries.length;
			peer.inflight.push(message.seq);
			this.#send(peer.id, message);
			sent = true;
		}
		if (sent || !heartbeat) return;

		const prevIndex = peer.next - 1;
		const prevTerm = await this.#termAt(prevIndex);
		if (prevTerm === undefined) return;
		this.#send(peer.id, this.#appendMessage(peer, now, prevIndex, prevTerm, []));
	}

	async #replicateSnapshot(peer: Peer, now: number, heartbeat: boolean): Promise<void> {
		if (this.#store.openSnapshot && this.#store.beginInstall) {
			await this.#replicateStream(peer, now, heartbeat);
			return;
		}
		if (peer.snapshot && peer.snapshot.index + peer.snapshot.entries.length < this.#snapshotIndex) peer.snapshot = null;
		if (!peer.snapshot) {
			const captured = await this.#store.snapshot(this.#commitIndex);
			await this.#refreshTail(now);
			peer.snapshot = { ...captured, config: cloneConfig(this.#configAt(captured.index)) };
			peer.snapshotSentAt = -Infinity;
		}
		if (now - peer.snapshotSentAt >= this.#electionTimeout) {
			peer.seq += 1;
			peer.lastSent = now;
			peer.snapshotSentAt = now;
			const message: SnapshotMessage = {
				type: "snapshot",
				term: this.#term,
				seq: peer.seq,
				snapshot: peer.snapshot,
				generation: this.#config.generation,
				sentAt: now,
				wallSentAt: this.#clock.wall(),
			};
			this.#send(peer.id, message);
			return;
		}
		if (heartbeat) this.#send(peer.id, this.#appendMessage(peer, now, this.#lastIndex, this.#lastTerm, []));
	}

	async #replicateStream(peer: Peer, now: number, heartbeat: boolean): Promise<void> {
		const silent = now - peer.lastSeen >= this.#electionTimeout * 2;
		if (silent) this.#closeStream(peer);
		if (!peer.stream && !silent) {
			const reader = await this.#store.openSnapshot!(this.#commitIndex);
			this.#streamId += 1;
			peer.stream = {
				id: this.#streamId,
				reader,
				config: cloneConfig(this.#configAt(reader.index)),
				number: 0,
				data: EMPTY_BYTES,
				last: false,
				firstSeq: 0,
				sentAt: now,
			};
			this.#sendChunk(peer, peer.stream, now, true);
			return;
		}
		if (peer.stream && now - peer.stream.sentAt >= this.#electionTimeout / 2) {
			this.#sendChunk(peer, peer.stream, now, false);
			return;
		}
		if (heartbeat) this.#send(peer.id, this.#appendMessage(peer, now, this.#lastIndex, this.#lastTerm, []));
	}

	#sendChunk(peer: Peer, stream: Stream, now: number, first: boolean): void {
		peer.seq += 1;
		peer.lastSent = now;
		stream.sentAt = now;
		if (first) stream.firstSeq = peer.seq;
		const message: SnapshotChunkMessage = {
			type: "snapshotChunk",
			term: this.#term,
			seq: peer.seq,
			generation: this.#config.generation,
			sentAt: now,
			wallSentAt: this.#clock.wall(),
			stream: stream.id,
			number: stream.number,
			index: stream.reader.index,
			indexTerm: stream.reader.term,
			data: stream.data,
			last: stream.last,
		};
		if (stream.number === 0) message.config = stream.config;
		this.#send(peer.id, message);
	}

	async #advanceStream(peer: Peer, message: AppendReplyMessage, now: number): Promise<void> {
		const stream = peer.stream;
		if (!stream || message.stream !== stream.id || message.seq < stream.firstSeq) return;
		if (message.next !== stream.number + 1 || stream.last) {
			this.#closeStream(peer);
			return;
		}
		let data: Uint8Array | null;
		try {
			data = await stream.reader.read(this.#maxBatchBytes);
		} catch (error) {
			this.#closeStream(peer);
			if (error instanceof ClusterError && error.code !== "halted") return;
			throw error;
		}
		await this.#refreshTail(now);
		stream.number += 1;
		stream.data = data ?? EMPTY_BYTES;
		stream.last = data === null;
		this.#sendChunk(peer, stream, now, true);
	}

	async #onAppendReply(from: string, message: AppendReplyMessage, now: number): Promise<void> {
		if (message.term > this.#term) {
			await this.#becomeFollower(message.term, now, "A member reported a newer term");
			return;
		}
		if (this.#role !== "leader" || message.term !== this.#term) return;
		const peer = this.#peers.get(from);
		if (!peer || message.seq > peer.seq) return;

		peer.lastSeen = now;
		if (message.sentAt > peer.ackSentAt && message.sentAt <= now) peer.ackSentAt = message.sentAt;
		peer.clockOffset = Math.round(message.wallAt - (message.wallSentAt + this.#clock.wall()) / 2);
		while (peer.inflight.length > 0 && peer.inflight[0]! <= message.seq) peer.inflight.shift();

		if (message.success) {
			peer.probe = 0;
			if (message.matchIndex > peer.match) peer.match = Math.min(message.matchIndex, this.#lastIndex);
			if (peer.kind === "node") {
				if (peer.next <= peer.match) peer.next = peer.match + 1;
				if (peer.match >= this.#lastIndex) peer.synced = true;
				if (peer.needsSnapshot && peer.snapshot && peer.match >= peer.snapshot.index + peer.snapshot.entries.length) {
					peer.snapshot = null;
					peer.needsSnapshot = false;
					peer.next = peer.match + 1;
				}
				if (peer.needsSnapshot && peer.stream && peer.match >= peer.stream.reader.index) {
					this.#closeStream(peer);
					peer.needsSnapshot = false;
					peer.next = peer.match + 1;
				}
			}
			await this.#advanceCommit();
			this.#updateDegraded(now);
			if (this.#transfer) await this.#driveTransfer(now);
			if (this.#role !== "leader") return;
			await this.#replicate(peer, now, false);
			if (peer.kind === "node") await this.#nudgeWitnesses(now);
			return;
		}

		if (peer.kind === "node" && peer.needsSnapshot && this.#store.openSnapshot) {
			if (message.stream !== undefined) {
				await this.#advanceStream(peer, message, now);
				return;
			}
			if (peer.stream) return;
			if (message.matchIndex >= this.#snapshotIndex && message.seq >= peer.resetSeq) {
				peer.needsSnapshot = false;
				peer.probe = 0;
				peer.next = Math.max(peer.match, message.matchIndex) + 1;
				peer.resetSeq = peer.seq + 1;
				peer.inflight = [];
			}
			await this.#replicate(peer, now, false);
			return;
		}
		if (peer.kind === "witness" || peer.needsSnapshot || message.seq < peer.resetSeq) return;
		if (message.matchIndex < 0) {
			peer.needsSnapshot = true;
		} else {
			peer.probe = peer.probe === 0 ? 1 : peer.probe * 2;
			peer.next = Math.max(peer.match + 1, Math.min(peer.next, message.matchIndex + 1) - (peer.probe - 1));
		}
		peer.resetSeq = peer.seq + 1;
		peer.inflight = [];
		await this.#replicate(peer, now, false);
	}

	async #nudgeWitnesses(now: number): Promise<void> {
		for (const peer of [...this.#peers.values()]) {
			if (this.#role !== "leader") return;
			if (peer.kind === "witness") await this.#replicate(peer, now, false);
		}
	}

	#reply(
		to: string,
		message: AppendMessage | SnapshotMessage | SnapshotChunkMessage,
		success: boolean,
		matchIndex: number,
		piece?: { stream: number; next: number },
	): void {
		const reply: AppendReplyMessage = {
			type: "appendReply",
			term: this.#term,
			seq: message.seq,
			success,
			matchIndex,
			sentAt: message.sentAt,
			wallSentAt: message.wallSentAt,
			wallAt: this.#clock.wall(),
		};
		if (piece) {
			reply.stream = piece.stream;
			reply.next = piece.next;
		}
		this.#send(to, reply);
	}

	async #acceptLeader(from: string, term: number, generation: number, now: number): Promise<boolean> {
		const own = this.#config.generation;
		if (generation < own) return false;
		if (this.#role === "leader" && term === this.#term && generation === own) {
			if (from < this.id) throw new ClusterError("halted", `Members ${from} and ${this.id} both lead term ${term}`);
			return false;
		}
		if (term > this.#term || this.#role !== "follower") await this.#becomeFollower(term, now, "Another member leads the cluster");
		this.#setLeader(from);
		this.#lastLeaderContact = now;
		this.#resetElectionDeadline(now);
		return true;
	}

	async #onAppend(from: string, message: AppendMessage, now: number): Promise<void> {
		if (message.term < this.#term) {
			this.#reply(from, message, false, this.#lastIndex);
			return;
		}
		const forced = message.generation > this.#config.generation;
		if (!(await this.#acceptLeader(from, message.term, message.generation, now))) return;
		if (message.clockOffset !== undefined) this.#clockOffset = message.clockOffset;
		if (this.#install) {
			if (message.entries.length === 0) {
				this.#reply(from, message, false, this.#lastIndex);
				return;
			}
			await this.#abortInstall();
		}

		let prevIndex = message.prevIndex;
		let entries = message.entries;
		for (let i = 0; i < entries.length; i += 1) {
			if (entries[i]!.index !== prevIndex + 1 + i) return;
		}

		if (prevIndex < this.#snapshotIndex) {
			if (forced) {
				this.#reply(from, message, false, -1);
				return;
			}
			const skip = this.#snapshotIndex - prevIndex;
			if (entries.length <= skip) {
				this.#reply(from, message, true, prevIndex + entries.length);
				return;
			}
			entries = entries.slice(skip);
			prevIndex = this.#snapshotIndex;
		} else if (prevIndex > this.#lastIndex) {
			this.#reply(from, message, false, this.#lastIndex);
			return;
		} else if ((await this.#termAt(prevIndex)) !== message.prevTerm) {
			if (prevIndex <= this.#commitIndex && !forced) throw this.#disagreement(from, prevIndex);
			this.#reply(from, message, false, prevIndex - 1);
			return;
		}

		const overlap = Math.min(entries.length, this.#lastIndex - prevIndex);
		let fresh = overlap;
		if (overlap > 0 && !(await this.#holds(entries[overlap - 1]!))) {
			let low = 0;
			let high = overlap - 1;
			while (low < high) {
				const middle = (low + high) >> 1;
				if (await this.#holds(entries[middle]!)) low = middle + 1;
				else high = middle;
			}
			fresh = low;
			const conflict = entries[fresh]!.index;
			if (conflict <= this.#commitIndex && !forced) throw this.#disagreement(from, conflict);
			await this.#truncate(conflict, forced);
		}
		const added = entries.slice(fresh);
		if (added.length > 0) {
			await this.#store.append(added);
			this.#noteEntries(added);
			this.#restoreWaiters(added);
		}

		const matchIndex = message.prevIndex + message.entries.length;
		await this.#setCommit(Math.min(message.commit, matchIndex));
		this.#reply(from, message, true, matchIndex);
	}

	async #holds(entry: Entry): Promise<boolean> {
		return (await this.#termAt(entry.index)) === entry.term;
	}

	#disagreement(leader: string, index: number): ClusterError {
		return new ClusterError("halted", `The log of ${this.id} disagrees with leader ${leader} at final entry ${index}`);
	}

	async #truncate(from: number, forced: boolean): Promise<void> {
		const previous = from - 1;
		const previousTerm = previous === this.#snapshotIndex ? this.#snapshotTerm : ((await this.#store.term(previous)) ?? 0);
		if (forced) {
			const lost = await this.#store.entries(from, this.#lastIndex, Number.MAX_SAFE_INTEGER);
			this.#emit({ type: "diverged", from, to: this.#lastIndex, final: Math.max(0, Math.min(this.#commitIndex, this.#lastIndex) - previous) });
			if (this.#options.onDiverged) await this.#options.onDiverged(lost);
		}
		await this.#store.truncate(from);
		this.#lastIndex = previous;
		this.#lastTerm = previousTerm;
		if (this.#commitIndex > previous) this.#commitIndex = previous;
		const before = this.#configs.length;
		while (this.#configs.length > 1 && this.#configIndex >= from) this.#configs.pop();
		if (this.#configs.length !== before) this.#emit({ type: "config", config: cloneConfig(this.#config), index: this.#configIndex });
		if (forced) {
			this.#failWaiters(
				(waiter) => new ClusterError("discarded", `Entry ${waiter.index} was removed before it became final`, { leaderId: this.#leaderId }),
				from,
			);
			return;
		}
		for (const waiter of this.#waiters) {
			if (waiter.index >= from) waiter.held = false;
		}
	}

	async #onSnapshot(from: string, message: SnapshotMessage, now: number): Promise<void> {
		if (message.term < this.#term) {
			this.#reply(from, message, false, this.#lastIndex);
			return;
		}
		const forced = message.generation > this.#config.generation;
		if (!(await this.#acceptLeader(from, message.term, message.generation, now))) return;
		await this.#abortInstall();
		const snapshot = message.snapshot;
		const end = snapshot.index + snapshot.entries.length;
		for (let i = 0; i < snapshot.entries.length; i += 1) {
			if (snapshot.entries[i]!.index !== snapshot.index + 1 + i) return;
		}
		const endTerm = snapshot.entries[snapshot.entries.length - 1]?.term ?? snapshot.term;
		if (!forced && (end <= this.#commitIndex || (end <= this.#lastIndex && (await this.#termAt(end)) === endTerm))) {
			this.#reply(from, message, true, end);
			return;
		}
		if (forced && this.#lastIndex > this.#snapshotIndex) {
			const first = this.#snapshotIndex + 1;
			const lost = await this.#store.entries(first, this.#lastIndex, Number.MAX_SAFE_INTEGER);
			this.#emit({ type: "diverged", from: first, to: this.#lastIndex, final: Math.max(0, this.#commitIndex - this.#snapshotIndex) });
			if (this.#options.onDiverged) await this.#options.onDiverged(lost);
		}
		const commitIndex = forced ? snapshot.index : Math.max(snapshot.index, Math.min(this.#commitIndex, end));
		await this.#store.install(snapshot);
		this.#snapshotIndex = snapshot.index;
		this.#snapshotTerm = snapshot.term;
		this.#lastIndex = snapshot.index;
		this.#lastTerm = snapshot.term;
		this.#commitIndex = commitIndex;
		this.#configs = [{ index: snapshot.index, config: cloneConfig(snapshot.config) }];
		this.#failWaiters(() => new ClusterError("unknown_outcome", "The node was reset from a snapshot before the entry was confirmed"));
		this.#emit({ type: "snapshot", index: snapshot.index });
		this.#emit({ type: "config", config: cloneConfig(snapshot.config), index: snapshot.index });
		this.#noteEntries(snapshot.entries);
		if (this.#store.commit) await this.#store.commit(commitIndex);
		this.#emit({ type: "commit", index: commitIndex });
		this.#reply(from, message, true, end);
	}

	async #onSnapshotChunk(from: string, message: SnapshotChunkMessage, now: number): Promise<void> {
		if (message.term < this.#term) {
			this.#reply(from, message, false, this.#lastIndex);
			return;
		}
		const forced = message.generation > this.#config.generation;
		if (!(await this.#acceptLeader(from, message.term, message.generation, now))) return;
		if (!this.#store.beginInstall) return;
		const piece = { stream: message.stream, next: -1 };

		let install = this.#install;
		if (install && (install.from !== from || install.term !== message.term || install.stream !== message.stream)) {
			await this.#abortInstall();
			install = null;
		}
		if (!install) {
			const done = this.#installed;
			if (done && done.from === from && done.term === message.term && done.stream === message.stream && done.number === message.number) {
				piece.next = message.number + 1;
				this.#reply(from, message, true, this.#lastIndex, piece);
				return;
			}
			if (message.number !== 0 || !message.config) {
				this.#reply(from, message, false, this.#lastIndex, piece);
				return;
			}
			const held = message.index <= this.#commitIndex || (message.index <= this.#lastIndex && (await this.#termAt(message.index)) === message.indexTerm);
			if (!forced && held) {
				piece.next = 0;
				this.#reply(from, message, true, message.index, piece);
				return;
			}
			let lost: Entry[] | null = null;
			if (forced && this.#lastIndex > this.#snapshotIndex) {
				lost = await this.#store.entries(this.#snapshotIndex + 1, this.#lastIndex, Number.MAX_SAFE_INTEGER);
			}
			const config = cloneConfig(message.config);
			const writer = await this.#store.beginInstall({ index: message.index, term: message.indexTerm, config: cloneConfig(config) });
			this.#install = {
				from,
				term: message.term,
				stream: message.stream,
				next: 1,
				index: message.index,
				indexTerm: message.indexTerm,
				config,
				forced,
				lost,
				writer,
			};
			piece.next = 1;
			this.#reply(from, message, false, this.#lastIndex, piece);
			return;
		}

		if (message.number !== install.next) {
			piece.next = install.next;
			this.#reply(from, message, false, this.#lastIndex, piece);
			return;
		}

		let tail: { lastIndex: number; lastTerm: number };
		try {
			if (!message.last) {
				await install.writer.write(message.data);
				install.next += 1;
				piece.next = install.next;
				this.#reply(from, message, false, this.#lastIndex, piece);
				return;
			}
			if (install.lost) {
				this.#emit({ type: "diverged", from: this.#snapshotIndex + 1, to: this.#lastIndex, final: Math.max(0, this.#commitIndex - this.#snapshotIndex) });
				if (this.#options.onDiverged) await this.#options.onDiverged(install.lost);
			}
			tail = await install.writer.finish();
		} catch (error) {
			this.#install = null;
			await install.writer.abort().catch(() => undefined);
			if (!(error instanceof ClusterError) || error.code !== "failed") throw error;
			this.#reply(from, message, false, this.#lastIndex, piece);
			return;
		}

		this.#install = null;
		this.#installed = { from, term: message.term, stream: message.stream, number: message.number };
		const commitIndex = install.forced ? install.index : Math.max(install.index, Math.min(this.#commitIndex, tail.lastIndex));
		this.#snapshotIndex = install.index;
		this.#snapshotTerm = install.indexTerm;
		this.#lastIndex = install.index;
		this.#lastTerm = install.indexTerm;
		this.#commitIndex = commitIndex;
		this.#configs = [{ index: install.index, config: cloneConfig(install.config) }];
		this.#failWaiters(() => new ClusterError("unknown_outcome", "The node was reset from a snapshot before the entry was confirmed"));
		this.#emit({ type: "snapshot", index: install.index });
		this.#emit({ type: "config", config: cloneConfig(install.config), index: install.index });
		let next = install.index + 1;
		while (next <= tail.lastIndex) {
			const batch = await this.#store.entries(next, tail.lastIndex, this.#maxBatchBytes);
			if (batch.length === 0) break;
			this.#noteEntries(batch);
			next = batch[batch.length - 1]!.index + 1;
		}
		if (this.#store.commit) await this.#store.commit(commitIndex);
		this.#emit({ type: "commit", index: commitIndex });
		piece.next = message.number + 1;
		this.#reply(from, message, true, this.#lastIndex, piece);
	}

	#configSettled(): boolean {
		return this.#configIndex <= this.#commitIndex && this.#commitIndex >= this.#termStartIndex;
	}

	async #proposeConfig(config: ClusterConfig, now: number): Promise<Entry> {
		if (voterDifference(this.#config, config) > 1) {
			throw new ClusterError("invalid", "A membership change may move only one vote at a time");
		}
		const entries = await this.#store.appendLocal(this.#term, [{ kind: "config", config }]);
		this.#noteEntries(entries, now);
		return entries[entries.length - 1]!;
	}

	async #changeMembership(change: (config: ClusterConfig) => void): Promise<void> {
		const waiting = await this.#run(async () => {
			this.#requireWritable();
			if (!this.#configSettled()) throw new ClusterError("not_ready", "An earlier membership change is still in flight");
			const now = this.#clock.now();
			const config = cloneConfig(this.#config);
			change(config);
			if (!this.#keepsMajority(config, now)) {
				throw new ClusterError("not_ready", "This change would leave the cluster without a majority of voters that answer");
			}
			const entry = await this.#proposeConfig(config, now);
			const promise = this.#wait(entry.index, entry.term, false, now + this.#confirmTimeout);
			await this.#afterAppend(now);
			return { promise };
		});
		await waiting.promise;
	}

	#keepsMajority(config: ClusterConfig, now: number): boolean {
		let answering = 0;
		for (const voter of votersOf(config)) {
			const peer = this.#peers.get(voter.id);
			if (voter.id === this.id || (peer && now - peer.lastSeen <= this.#heartbeatInterval * 4)) answering += 1;
		}
		return answering >= quorumSize(config);
	}

	#peerReady(peer: Peer, now: number): boolean {
		if (now - peer.lastSeen > this.#heartbeatInterval * 4) return false;
		return peer.kind === "witness" ? true : peer.synced && peer.match >= this.#commitIndex;
	}

	#voterChange(now: number): { id: string; voter: boolean } | null {
		const desired = desiredVoters(this.#config, this.id);
		const members = this.#config.members;
		const voters = members.filter((member) => member.voter);
		const extra = voters.find((member) => !desired.has(member.id));
		if (extra) return { id: extra.id, voter: false };

		const ready = members.filter((member) => {
			const peer = this.#peers.get(member.id);
			return !member.voter && desired.has(member.id) && !!peer && this.#peerReady(peer, now);
		});
		const votingNodes = voters.filter((member) => member.kind === "node").length;
		const next = ready.find((member) => member.kind === "node") ?? (votingNodes >= 2 ? ready.find((member) => member.kind === "witness") : undefined);
		if (voters.length % 2 === 1) return next && ready.length >= 2 ? { id: next.id, voter: true } : null;
		if (next) return { id: next.id, voter: true };

		const spare = voters.find((member) => member.kind === "witness") ?? this.#lastVotingNode(voters);
		return spare ? { id: spare.id, voter: false } : null;
	}

	#lastVotingNode(voters: Member[]): Member | undefined {
		let last: Member | undefined;
		for (const member of voters) {
			if (member.id === this.id || member.kind !== "node") continue;
			if (!last || member.id > last.id) last = member;
		}
		return last;
	}

	async #reconcileVoters(now: number): Promise<void> {
		if (!this.#configSettled()) return;
		const change = this.#voterChange(now);
		if (!change) return;
		const config = cloneConfig(this.#config);
		config.members.find((member) => member.id === change.id)!.voter = change.voter;
		if (!this.#keepsMajority(config, now)) return;
		await this.#proposeConfig(config, now);
		await this.#afterAppend(now);
	}

	#bestSuccessor(): string | undefined {
		let best: Peer | undefined;
		for (const peer of this.#peers.values()) {
			if (peer.kind !== "node" || !peer.synced) continue;
			if (!Number.isFinite(peer.lastSeen)) continue;
			if (!best || peer.match > best.match || (peer.match === best.match && this.#isVoter(peer.id) && !this.#isVoter(best.id))) best = peer;
		}
		return best?.id;
	}

	async #driveTransfer(now: number): Promise<void> {
		const transfer = this.#transfer;
		if (!transfer || this.#role !== "leader") return;
		const peer = this.#peers.get(transfer.target);
		if (now >= transfer.deadline || !peer) {
			this.#transfer = null;
			transfer.reject(new ClusterError("timeout", "The handover did not finish in time"));
			if (transfer.sent) await this.#becomeFollower(this.#term, now, "The handover did not finish in time");
			return;
		}
		if (transfer.sent || !this.#configSettled()) return;
		if (!this.#isVoter(transfer.target)) {
			if (!this.#peerReady(peer, now)) return;
			const config = cloneConfig(this.#config);
			config.members.find((member) => member.id === transfer.target)!.voter = true;
			await this.#proposeConfig(config, now);
			await this.#afterAppend(now);
			return;
		}
		if (peer.match < this.#lastIndex) return;
		transfer.sent = true;
		transfer.deadline = now + this.#electionTimeout;
		this.#leaseRevoked = true;
		const message: TimeoutNowMessage = { type: "timeoutNow", term: this.#term };
		this.#send(transfer.target, message);
	}
}

function positive(value: number | undefined, fallback: number, name: string): number {
	if (value === undefined) return fallback;
	if (!Number.isFinite(value) || value <= 0) throw new ClusterError("invalid", `${name} must be a positive number`);
	return value;
}
