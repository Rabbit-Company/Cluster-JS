import { ClusterError } from "./errors.ts";
import { comparePosition } from "./quorum.ts";
import type { AppendMessage, Clock, Message, PrevoteMessage, Transport, VoteMessage, WitnessState, WitnessStore } from "./types.ts";
import { isMessage } from "./validate.ts";

/** Options for {@link Witness}. */
export interface WitnessOptions {
	/** The id of this witness, unique in the cluster and the same after every restart. */
	id: string;
	/** Where the witness keeps its state. */
	store: WitnessStore;
	/** How the witness reaches other members. */
	transport: Transport;
	/** The clock to read. Default: `performance.now()` and `Date.now()`. */
	clock?: Clock;
	/** Milliseconds the witness stays loyal to a leader after it last heard from it. Use the same value as the nodes. Default: 2000. */
	electionTimeout?: number;
}

/** What a witness reports about itself. */
export interface WitnessStatus extends WitnessState {
	/** The id of the witness. */
	id: string;
	/** The leader the witness last heard from in its term, or `null`. */
	leaderId: string | null;
}

const defaultClock: Clock = { now: () => performance.now(), wall: () => Date.now() };

/**
 * A member that votes but holds no data.
 *
 * It remembers the newest term, who it voted for and how far the log went when a leader last reported.
 * It never votes for a node whose log ends before that point, so a node that missed writes cannot take over.
 * Two nodes and one witness survive the loss of any one of the three.
 */
export class Witness {
	/** The id of this witness. */
	readonly id: string;
	readonly #store: WitnessStore;
	readonly #transport: Transport;
	readonly #clock: Clock;
	readonly #electionTimeout: number;

	#queue: Promise<void> = Promise.resolve();
	#started = false;
	#halted: ClusterError | null = null;
	#state: WitnessState = { term: 0, votedFor: null, generation: 0, lastTerm: 0, lastIndex: 0 };
	#leaderId: string | null = null;
	#lastLeaderContact = 0;

	/**
	 * Creates a witness. Call {@link start} before anything else.
	 *
	 * @param options - The id, the store and the transport of the witness.
	 */
	constructor(options: WitnessOptions) {
		if (!options.id) throw new ClusterError("invalid", "A witness needs an id");
		const electionTimeout = options.electionTimeout ?? 2000;
		if (!Number.isFinite(electionTimeout) || electionTimeout <= 0) throw new ClusterError("invalid", "electionTimeout must be a positive number");
		this.id = options.id;
		this.#store = options.store;
		this.#transport = options.transport;
		this.#clock = options.clock ?? defaultClock;
		this.#electionTimeout = electionTimeout;
	}

	/** Loads the saved state and gets the witness ready. */
	start(): Promise<void> {
		return this.#run(async () => {
			if (this.#started) return;
			const saved = await this.#store.load();
			if (saved) this.#state = { ...saved };
			this.#lastLeaderContact = this.#clock.now();
			this.#started = true;
		});
	}

	/**
	 * Hands the witness a message from another member.
	 *
	 * @param from - The member that sent it, as the transport verified it.
	 * @param message - The message. Anything that is not a well-formed message is dropped.
	 */
	receive(from: string, message: Message): Promise<void> {
		return this.#run(async () => {
			if (!this.#started || from === this.id || !isMessage(message)) return;
			const now = this.#clock.now();
			if (message.type === "prevote") this.#onPrevote(from, message, now);
			else if (message.type === "vote") await this.#onVote(from, message, now);
			else if (message.type === "append") await this.#onAppend(from, message, now);
		});
	}

	/** Reports what the witness remembers. */
	status(): WitnessStatus {
		return { id: this.id, leaderId: this.#leaderId, ...this.#state };
	}

	#run(task: () => Promise<void>): Promise<void> {
		const result = this.#queue.then(async () => {
			if (this.#halted) throw this.#halted;
			try {
				await task();
			} catch (error) {
				this.#halted = new ClusterError("halted", "The witness stopped after a failure", { cause: error });
				throw this.#halted;
			}
		});
		this.#queue = result.then(
			() => undefined,
			() => undefined,
		);
		return result;
	}

	#send(to: string, message: Message): void {
		try {
			this.#transport.send(to, message);
		} catch {
			return;
		}
	}

	async #save(state: WitnessState): Promise<void> {
		await this.#store.save(state);
		this.#state = state;
	}

	#hasLiveLeader(now: number): boolean {
		return now - this.#lastLeaderContact < this.#electionTimeout;
	}

	#acceptableCandidate(generation: number, lastTerm: number, lastIndex: number): boolean {
		if (generation !== this.#state.generation) return generation > this.#state.generation;
		return comparePosition(lastTerm, lastIndex, this.#state.lastTerm, this.#state.lastIndex) >= 0;
	}

	#onPrevote(from: string, message: PrevoteMessage, now: number): void {
		const acceptable = this.#acceptableCandidate(message.generation, message.lastTerm, message.lastIndex);
		const granted = message.term > this.#state.term && acceptable && !this.#hasLiveLeader(now);
		this.#send(from, { type: "prevoteReply", term: message.term, granted, voterTerm: this.#state.term });
	}

	async #onVote(from: string, message: VoteMessage, now: number): Promise<void> {
		const acceptable = this.#acceptableCandidate(message.generation, message.lastTerm, message.lastIndex);
		if (message.term > this.#state.term) {
			const stale = message.generation < this.#state.generation;
			if (stale || (!message.transfer && this.#hasLiveLeader(now))) {
				this.#send(from, { type: "voteReply", term: this.#state.term, granted: false });
				return;
			}
			await this.#save({ ...this.#state, term: message.term, votedFor: acceptable ? from : null });
			this.#leaderId = null;
		}
		let granted = false;
		if (message.term === this.#state.term && acceptable && (this.#leaderId === null || this.#leaderId === from)) {
			if (this.#state.votedFor === null) await this.#save({ ...this.#state, votedFor: from });
			granted = this.#state.votedFor === from;
		}
		this.#send(from, { type: "voteReply", term: this.#state.term, granted });
	}

	async #onAppend(from: string, message: AppendMessage, now: number): Promise<void> {
		const reply = (success: boolean): void => {
			this.#send(from, {
				type: "appendReply",
				term: this.#state.term,
				seq: message.seq,
				success,
				matchIndex: success ? message.prevIndex : this.#state.lastIndex,
				sentAt: message.sentAt,
				wallSentAt: message.wallSentAt,
				wallAt: this.#clock.wall(),
			});
		};
		if (message.term < this.#state.term) {
			reply(false);
			return;
		}
		if (message.generation < this.#state.generation) return;

		const forced = message.generation > this.#state.generation;
		const ahead = comparePosition(message.prevTerm, message.prevIndex, this.#state.lastTerm, this.#state.lastIndex);
		const next: WitnessState = { ...this.#state };
		if (message.term > next.term) {
			next.term = message.term;
			next.votedFor = null;
		}
		if (forced || ahead > 0) {
			next.generation = message.generation;
			next.lastTerm = message.prevTerm;
			next.lastIndex = message.prevIndex;
		}
		if (next.term !== this.#state.term || forced || ahead > 0) await this.#save(next);
		this.#leaderId = from;
		this.#lastLeaderContact = now;
		reply(forced || ahead >= 0);
	}
}
