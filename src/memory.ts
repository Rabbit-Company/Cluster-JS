import { ClusterError } from "./errors.ts";
import { cloneConfig } from "./quorum.ts";
import { decodeMessage, encodeMessage } from "./codec.ts";
import type {
	ClusterConfig,
	Entry,
	EntryBody,
	HardState,
	LogState,
	LogStore,
	Snapshot,
	SnapshotData,
	SnapshotPoint,
	SnapshotReader,
	SnapshotWriter,
	WitnessState,
	WitnessStore,
} from "./types.ts";

const PIECE_STATE = 0;
const PIECE_ENTRIES = 1;
const INTERRUPTED = "The snapshot was interrupted and has to start again";

/** Options for {@link MemoryLogStore}. */
export interface MemoryLogStoreOptions {
	/** Captures the application's state for a snapshot. */
	capture?: () => Uint8Array;
	/** Replaces the application's state from a snapshot. */
	restore?: (data: Uint8Array) => void;
	/** Whether snapshots travel in pieces, the way a store for large state sends them. Default: `false`. */
	streamed?: boolean;
}

interface Row {
	entry: Entry;
	checksum: number;
}

/**
 * A log store that lives in memory, for tests and for trying the package out.
 *
 * It keeps a running checksum over every entry, so two stores can be compared without reading their logs:
 * the same checksum at the same index means the same history.
 */
export class MemoryLogStore implements LogStore {
	readonly #options: MemoryLogStoreOptions;
	#hardState: HardState = { term: 0, votedFor: null, leading: false };
	#snapshotIndex = 0;
	#snapshotTerm = 0;
	#snapshotConfig: ClusterConfig | null = null;
	#snapshotChecksum = 0;
	#commitIndex = 0;
	#rows: Row[] = [];
	#installing: object | null = null;

	/** Starts reading a snapshot in pieces. Only there when the store was created with `streamed`. */
	openSnapshot?: (commitIndex: number) => Promise<SnapshotReader>;
	/** Starts receiving a snapshot in pieces. Only there when the store was created with `streamed`. */
	beginInstall?: (point: SnapshotPoint) => Promise<SnapshotWriter>;

	/**
	 * Creates an empty store.
	 *
	 * @param options - How to capture and restore the application's state, when it has any outside the log.
	 */
	constructor(options: MemoryLogStoreOptions = {}) {
		this.#options = options;
		if (options.streamed) {
			this.openSnapshot = (commitIndex) => this.#openSnapshot(commitIndex);
			this.beginInstall = (point) => this.#beginInstall(point);
		}
	}

	/** The last entry in the log, or the snapshot point when the log is empty. */
	get lastIndex(): number {
		return this.#snapshotIndex + this.#rows.length;
	}

	/** The first entry the store still holds is the one after this. */
	get snapshotIndex(): number {
		return this.#snapshotIndex;
	}

	/** How far the log is final, as the node last reported. */
	get commitIndex(): number {
		return this.#commitIndex;
	}

	/** The saved hard state. */
	get hardState(): HardState {
		return { ...this.#hardState };
	}

	/**
	 * Returns one entry, or `undefined` when the store does not hold it.
	 *
	 * @param index - The index of the entry.
	 */
	get(index: number): Entry | undefined {
		return this.#rows[index - this.#snapshotIndex - 1]?.entry;
	}

	/**
	 * Returns the checksum of the log up to one entry, or `undefined` when the store does not hold that point.
	 *
	 * @param index - The index to read. Default: the end of the log.
	 */
	checksum(index: number = this.lastIndex): number | undefined {
		if (index === this.#snapshotIndex) return this.#snapshotChecksum;
		return this.#rows[index - this.#snapshotIndex - 1]?.checksum;
	}

	/**
	 * Adds a data entry the way an application does that writes straight into its own database.
	 * Pass the result to `ClusterNode.confirm` to learn when it is safe.
	 *
	 * @param data - What the entry carries.
	 * @returns The index and the term of the new entry.
	 * @throws {ClusterError} `not_leader` when the node of this store does not lead.
	 */
	write(data: Uint8Array): { index: number; term: number } {
		if (!this.#hardState.leading) throw new ClusterError("not_leader", "Only the leader may write");
		this.#installing = null;
		const entry = this.#push(this.#hardState.term, { kind: "data", data });
		return { index: entry.index, term: entry.term };
	}

	async open(): Promise<LogState> {
		this.#installing = null;
		const last = this.#rows[this.#rows.length - 1];
		const configs: Array<{ index: number; config: ClusterConfig }> = [];
		for (const row of this.#rows) {
			if (row.entry.kind === "config") configs.push({ index: row.entry.index, config: cloneConfig(row.entry.config) });
		}
		return {
			hardState: { ...this.#hardState },
			snapshotIndex: this.#snapshotIndex,
			snapshotTerm: this.#snapshotTerm,
			snapshotConfig: this.#snapshotConfig ? cloneConfig(this.#snapshotConfig) : null,
			lastIndex: this.lastIndex,
			lastTerm: last ? last.entry.term : this.#snapshotTerm,
			configs,
			commitIndex: this.#commitIndex,
		};
	}

	async saveHardState(state: HardState): Promise<void> {
		this.#installing = null;
		this.#hardState = { ...state };
	}

	async tail(): Promise<{ lastIndex: number; lastTerm: number }> {
		const last = this.#rows[this.#rows.length - 1];
		return { lastIndex: this.lastIndex, lastTerm: last ? last.entry.term : this.#snapshotTerm };
	}

	async term(index: number): Promise<number | undefined> {
		if (index === this.#snapshotIndex) return this.#snapshotTerm;
		return this.get(index)?.term;
	}

	async entries(from: number, to: number, maxBytes: number): Promise<Entry[]> {
		const result: Entry[] = [];
		let bytes = 0;
		for (let index = Math.max(from, this.#snapshotIndex + 1); index <= Math.min(to, this.lastIndex); index += 1) {
			const entry = this.get(index)!;
			bytes += entry.kind === "data" ? entry.data.byteLength : 64;
			if (result.length > 0 && bytes > maxBytes) break;
			result.push(entry);
		}
		return result;
	}

	async appendLocal(term: number, bodies: EntryBody[]): Promise<Entry[]> {
		this.#installing = null;
		return bodies.map((body) => this.#push(term, body));
	}

	async append(entries: Entry[]): Promise<void> {
		this.#installing = null;
		for (const entry of entries) {
			if (entry.index !== this.lastIndex + 1) throw new Error(`Entry ${entry.index} does not follow entry ${this.lastIndex}`);
			this.#rows.push({ entry, checksum: mix(this.checksum()!, entry) });
		}
	}

	async truncate(from: number): Promise<void> {
		if (from <= this.#snapshotIndex) throw new Error(`Entry ${from} is already part of the snapshot`);
		this.#installing = null;
		this.#rows.length = Math.min(this.#rows.length, from - this.#snapshotIndex - 1);
		if (this.#commitIndex > this.lastIndex) this.#commitIndex = this.lastIndex;
	}

	commit(index: number): void {
		if (index > this.#commitIndex) this.#commitIndex = Math.min(index, this.lastIndex);
	}

	async compact(index: number, term: number, config: ClusterConfig): Promise<void> {
		if (index <= this.#snapshotIndex) return;
		const checksum = this.checksum(index);
		if (checksum === undefined) throw new Error(`Entry ${index} is not in the log`);
		this.#installing = null;
		this.#rows.splice(0, index - this.#snapshotIndex);
		this.#snapshotIndex = index;
		this.#snapshotTerm = term;
		this.#snapshotConfig = cloneConfig(config);
		this.#snapshotChecksum = checksum;
	}

	async snapshot(commitIndex: number): Promise<SnapshotData> {
		const index = Math.min(Math.max(commitIndex, this.#snapshotIndex), this.lastIndex);
		const state = this.#options.capture ? this.#options.capture() : new Uint8Array(0);
		const data = new Uint8Array(4 + state.byteLength);
		new DataView(data.buffer).setUint32(0, this.checksum(index)!);
		data.set(state, 4);
		const entries = this.#rows.slice(index - this.#snapshotIndex).map((row) => row.entry);
		return { index, term: (await this.term(index))!, data, entries };
	}

	async install(snapshot: Snapshot): Promise<void> {
		const view = new DataView(snapshot.data.buffer, snapshot.data.byteOffset, snapshot.data.byteLength);
		this.#installing = null;
		this.#rows = [];
		this.#snapshotIndex = snapshot.index;
		this.#snapshotTerm = snapshot.term;
		this.#snapshotConfig = cloneConfig(snapshot.config);
		this.#snapshotChecksum = view.getUint32(0);
		this.#commitIndex = snapshot.index;
		for (const entry of snapshot.entries) this.#rows.push({ entry, checksum: mix(this.checksum()!, entry) });
		if (this.#options.restore) this.#options.restore(snapshot.data.slice(4));
	}

	async #openSnapshot(commitIndex: number): Promise<SnapshotReader> {
		const snapshot = await this.snapshot(commitIndex);
		let offset = 0;
		let position = 0;
		let closed = false;
		return {
			index: snapshot.index,
			term: snapshot.term,
			read: async (maxBytes: number): Promise<Uint8Array | null> => {
				if (closed) throw new ClusterError("failed", INTERRUPTED);
				if (offset < snapshot.data.length) {
					const size = Math.max(1, Math.min(maxBytes, snapshot.data.length - offset));
					const piece = new Uint8Array(size + 1);
					piece[0] = PIECE_STATE;
					piece.set(snapshot.data.subarray(offset, offset + size), 1);
					offset += size;
					return piece;
				}
				if (position >= snapshot.entries.length) return null;
				const batch: Entry[] = [];
				let bytes = 0;
				while (position < snapshot.entries.length) {
					const entry = snapshot.entries[position]!;
					bytes += entry.kind === "data" ? entry.data.byteLength : 64;
					if (batch.length > 0 && bytes > maxBytes) break;
					batch.push(entry);
					position += 1;
				}
				const piece = encodeMessage(
					{ type: "append", term: 0, seq: 0, prevIndex: 0, prevTerm: 0, entries: batch, commit: 0, generation: 0, sentAt: 0, wallSentAt: 0 },
					1,
				);
				piece[0] = PIECE_ENTRIES;
				return piece;
			},
			close: (): void => {
				closed = true;
			},
		};
	}

	async #beginInstall(point: SnapshotPoint): Promise<SnapshotWriter> {
		const token = {};
		const chunks: Uint8Array[] = [];
		const entries: Entry[] = [];
		this.#installing = token;
		const live = (): void => {
			if (this.#installing !== token) throw new ClusterError("failed", INTERRUPTED);
		};
		return {
			write: async (piece: Uint8Array): Promise<void> => {
				live();
				if (piece[0] === PIECE_STATE && entries.length === 0) {
					chunks.push(piece.slice(1));
					return;
				}
				const message = piece[0] === PIECE_ENTRIES ? decodeMessage(piece.subarray(1)) : null;
				if (!message || message.type !== "append") {
					this.#installing = null;
					throw new Error("The snapshot holds a piece this store does not know");
				}
				entries.push(...message.entries);
			},
			finish: async (): Promise<{ lastIndex: number; lastTerm: number }> => {
				live();
				let length = 0;
				for (const chunk of chunks) length += chunk.length;
				const data = new Uint8Array(length);
				let offset = 0;
				for (const chunk of chunks) {
					data.set(chunk, offset);
					offset += chunk.length;
				}
				await this.install({ index: point.index, term: point.term, config: point.config, data, entries });
				return await this.tail();
			},
			abort: async (): Promise<void> => {
				if (this.#installing === token) this.#installing = null;
			},
		};
	}

	#push(term: number, body: EntryBody): Entry {
		const entry: Entry = { index: this.lastIndex + 1, term, ...body };
		this.#rows.push({ entry, checksum: mix(this.checksum()!, entry) });
		return entry;
	}
}

/** A witness store that lives in memory, for tests and for trying the package out. */
export class MemoryWitnessStore implements WitnessStore {
	#state: WitnessState | null = null;

	async load(): Promise<WitnessState | null> {
		return this.#state ? { ...this.#state } : null;
	}

	async save(state: WitnessState): Promise<void> {
		this.#state = { ...state };
	}
}

function mix(previous: number, entry: Entry): number {
	let hash = previous ^ 0x811c9dc5;
	const add = (value: number): void => {
		hash = Math.imul(hash ^ (value & 0xff), 0x01000193);
		hash = Math.imul(hash ^ ((value >>> 8) & 0xff), 0x01000193);
		hash = Math.imul(hash ^ ((value >>> 16) & 0xff), 0x01000193);
		hash = Math.imul(hash ^ (value >>> 24), 0x01000193);
	};
	add(entry.index);
	add(entry.term);
	if (entry.kind === "data") {
		add(1);
		for (const byte of entry.data) hash = Math.imul(hash ^ byte, 0x01000193);
	} else if (entry.kind === "config") {
		add(2);
		const text = JSON.stringify(entry.config);
		for (let i = 0; i < text.length; i += 1) hash = Math.imul(hash ^ text.charCodeAt(i), 0x01000193);
	} else {
		add(3);
	}
	return hash >>> 0;
}
