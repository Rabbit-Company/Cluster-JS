/**
 * A log store that keeps the log inside your SQLite database and copies the tables themselves.
 *
 * Triggers record every row your application inserts, updates or deletes on the leader. The store turns each
 * transaction into log entries, the followers apply them to their own copy of the tables, and an entry that
 * never became final is undone row by row. Your application keeps using its own connection and its own SQL.
 *
 * The store works on a connection of its own, from `bun:sqlite` or `node:sqlite`, to a database file in WAL mode.
 *
 * @example
 * ```ts
 * import { Database } from "bun:sqlite";
 * import { ClusterNode } from "@rabbit-company/cluster";
 * import { SqliteLogStore } from "@rabbit-company/cluster/sqlite";
 *
 * const store = new SqliteLogStore({ database: new Database("data/app.db"), exclude: ["sessions"] });
 * const node = new ClusterNode({ id: "mail-1", store, transport, bootstrap: true });
 * await node.start();
 *
 * const mark = store.mark();
 * await sql`UPDATE accounts SET name = ${name} WHERE id = ${id}`;
 * const entry = await store.flush(mark);
 * if (entry) await node.confirm(entry.index, entry.term);
 * ```
 *
 * @module
 */
import { rmSync } from "node:fs";
import { ClusterError } from "./errors.ts";
import { cloneConfig } from "./quorum.ts";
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
} from "./types.ts";
import { isConfig } from "./validate.ts";
import type { BlobEntry, BlobIndex, BlobTask, BlobView } from "./blobs.ts";

/** A prepared statement of `bun:sqlite` or `node:sqlite`. */
export interface SqliteStatement {
	/** Runs the statement and returns every row. */
	all(...params: any[]): unknown[];
	/** Runs the statement. */
	run(...params: any[]): unknown;
	/** Runs the statement and returns the rows one at a time, where the driver offers that. */
	iterate?(...params: any[]): Iterable<unknown>;
}

/** A database of `bun:sqlite` or `node:sqlite`. */
export interface SqliteDatabase {
	/** Runs SQL that returns no rows. */
	exec(sql: string): unknown;
	/** Prepares a statement. */
	prepare(sql: string): SqliteStatement;
}

/**
 * Removes everything a {@link SqliteLogStore} keeps in a database: its own tables and the triggers that record
 * changes. Use it on a database that leaves its cluster and goes on alone, while no store has it open. The rows of
 * your own tables stay as they are, also the ones that were written but never flushed.
 *
 * @param database - A connection to the database.
 * @returns `true` when there was something to remove.
 */
export function removeSqliteLog(database: SqliteDatabase): boolean {
	const found = database
		.prepare(
			`SELECT type, name FROM sqlite_master
			WHERE (type = 'trigger' AND name LIKE 'cluster!_%' ESCAPE '!')
			OR (type = 'table' AND name IN ('cluster_control', 'cluster_log', 'cluster_pending', 'cluster_blobs', 'cluster_blob_tasks'))
			ORDER BY type DESC`,
		)
		.all() as Array<{ type: string; name: string }>;
	if (found.length === 0) return false;
	database.exec("BEGIN IMMEDIATE");
	try {
		for (const item of found) database.exec(`DROP ${item.type === "trigger" ? "TRIGGER" : "TABLE"} IF EXISTS ${quoteName(item.name)}`);
		database.exec("COMMIT");
	} catch (error) {
		database.exec("ROLLBACK");
		throw error;
	}
	return true;
}

/** Options of a {@link SqliteLogStore}. */
export interface SqliteLogStoreOptions {
	/** A connection for the store alone. Open a second one to the same file for your application. */
	database: SqliteDatabase;
	/** The tables to copy. Default: every table except the store's own and the ones in `exclude`. */
	tables?: string[];
	/** Tables that stay local to each node, such as caches and traces. */
	exclude?: string[];
	/**
	 * How hard the store pushes its writes to disk. `full` survives a power cut, `normal` survives a crash of the
	 * process and is faster. Default: `full`.
	 */
	synchronous?: "full" | "normal";
	/** The largest log entry in bytes. A bigger transaction is split into several entries that apply together. Default: 4 MiB. */
	maxEntryBytes?: number;
	/** Milliseconds the store waits for another connection to finish its write before it gives up. Default: 10000. */
	busyTimeout?: number;
	/**
	 * Keeps the index of the files that `ClusterBlobs` copies in this database, in the table `cluster_blobs`.
	 * Every node of a cluster must set it the same way. Default: `false`.
	 */
	blobs?: boolean;
	/**
	 * Columns of copied tables that every node keeps for itself, by table, as in `{ sessions: ["last_seen", "hits"] }`.
	 * A write that touches only such columns is neither recorded nor refused, so every node may make it, and nothing
	 * the leader sends changes them in a row a node already holds. A row that is new to a node starts with the values
	 * it had where it was written. A column of the primary key cannot be local, and names that match no table or
	 * column are skipped. Every node of a cluster must name the same columns. Default: none.
	 */
	localColumns?: Record<string, string[]>;
	/** Called after the store itself changed rows of copied tables. See {@link SqliteChange}. */
	onChange?: (change: SqliteChange) => void;
}

/** A value of a column as SQLite holds it. An integer too large for a number comes as a bigint. */
export type SqliteValue = string | number | bigint | Uint8Array | null;

/** One row the store changed in a copied table. */
export interface SqliteRowChange {
	/** The table of the row. */
	table: string;
	/** What happened to the row on this node. An update that moved a row to another key comes as a delete and an insert. */
	op: "insert" | "update" | "delete";
	/** The primary key of the row, in the order the key names its columns. For a table without a primary key it is the rowid. */
	key: SqliteValue[];
}

/**
 * Rows of copied tables that the store changed on this node, reported once they are visible to every connection.
 * What your application writes on the leader is not reported, because it made those writes itself.
 *
 * - `applied`: changes of the leader arrived. They may not be final yet, and an `undone` follows when they never become final.
 * - `undone`: changes that never became final were taken back. That includes what this node wrote as leader and did not flush.
 * - `snapshot`: the copied tables were replaced as a whole. `tables` names all of them and `rows` is empty.
 */
export interface SqliteChange {
	/** Why the rows changed. */
	cause: "applied" | "undone" | "snapshot";
	/** The tables whose rows changed. */
	tables: string[];
	/** The rows that changed, in the order they changed. */
	rows: SqliteRowChange[];
}

interface Table {
	columns: string[];
	key: string[];
	nullable: boolean;
	local: Set<string>;
}

interface Scan {
	cursor: string[] | null;
	nulls: boolean;
	done: boolean;
	limit: number;
}

interface Installer {
	point: SnapshotPoint;
	last: number;
	epoch: number;
	tables: Map<string, string[]>;
	file: string | null;
}

interface Plan {
	insert: string;
	update: string;
	remove: string;
	keep: string | null;
	keepParams: number;
	key: number[];
	width: number;
}

interface Part {
	t: Record<string, string[]>;
	c: Array<[string, number, string[] | null, string[] | null]>;
}

const MODE_FOLLOWING = 0;
const MODE_APPLYING = 1;
const MODE_LEADING = 2;
const KIND_NOOP = 0;
const KIND_CONFIG = 1;
const KIND_DATA = 2;
const FLAG_NONE = 0;
const FLAG_FINAL = 1;
const FLAG_PART = 2;
const OP_INSERT = 1;
const OP_UPDATE = 2;
const OP_DELETE = 3;
const PAGE = 500;
const PIECE_ROWS = 1;
const PIECE_SEQUENCES = 2;
const PIECE_ENTRIES = 3;
const FIRST_SCAN = 2;
const INTERRUPTED = "The snapshot was interrupted and has to start again";
const SWAP_CACHE_KIB = 65536;
const BLOBS = "cluster_blobs";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

function quoteName(name: string): string {
	return `"${name.replaceAll('"', '""')}"`;
}

function quoteText(text: string): string {
	return `'${text.replaceAll("'", "''")}'`;
}

function isBusy(error: unknown): boolean {
	if (typeof error !== "object" || error === null) return false;
	const record = error as Record<string, unknown>;
	return (
		record.code === "SQLITE_BUSY" ||
		record.errcode === 5 ||
		record.errno === 5 ||
		(typeof record.message === "string" && /database is locked|SQLITE_BUSY/u.test(record.message))
	);
}

function fromHex(text: string): Uint8Array {
	const bytes = new Uint8Array(text.length / 2);
	for (let index = 0; index < bytes.length; index += 1) bytes[index] = Number.parseInt(text.slice(index * 2, index * 2 + 2), 16);
	return bytes;
}

function bind(literal: unknown, out: unknown[]): void {
	if (typeof literal !== "string" || literal === "") throw new Error("A value in the entry is not an SQL literal");
	if (literal === "NULL") {
		out.push(0, null);
		return;
	}
	const first = literal.charCodeAt(0);
	if (first === 39) {
		if (literal.length < 2 || literal.charCodeAt(literal.length - 1) !== 39) throw new Error("A text value in the entry is not closed");
		out.push(0, literal.slice(1, -1).replaceAll("''", "'"));
		return;
	}
	if (first === 88) {
		if (!/^X'(?:[0-9A-Fa-f]{2})*'$/u.test(literal)) throw new Error("A blob value in the entry is not hex");
		out.push(0, fromHex(literal.slice(2, -1)));
		return;
	}
	if (/^-?\d+$/u.test(literal)) {
		out.push(1, literal);
		return;
	}
	if (!/^-?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/u.test(literal)) throw new Error("A value in the entry is not an SQL literal");
	out.push(2, literal);
}

function decode(literal: string): SqliteValue {
	if (literal === "NULL") return null;
	const first = literal.charCodeAt(0);
	if (first === 39) return literal.slice(1, -1).replaceAll("''", "'");
	if (first === 88) return fromHex(literal.slice(2, -1));
	if (/^-?\d+$/u.test(literal)) {
		const number = Number(literal);
		return Number.isSafeInteger(number) ? number : BigInt(literal);
	}
	return Number(literal);
}

function value(position: number): string {
	const tag = position * 2 + 1;
	const data = position * 2 + 2;
	return `CASE ?${tag} WHEN 1 THEN CAST(?${data} AS INTEGER) WHEN 2 THEN CAST(?${data} AS REAL) ELSE ?${data} END`;
}

function isLiterals(row: unknown, width: number): row is string[] {
	return Array.isArray(row) && row.length === width;
}

function textPiece(type: number, text: string): Uint8Array {
	const body = encoder.encode(text);
	const out = new Uint8Array(body.length + 1);
	out[0] = type;
	out.set(body, 1);
	return out;
}

function entriesPiece(rows: LogRow[]): Uint8Array {
	const head = encoder.encode(JSON.stringify(rows.map((row) => [row.idx, row.term, row.kind, row.data ? row.data.byteLength : -1])));
	let length = 5 + head.length;
	for (const row of rows) length += row.data ? row.data.byteLength : 0;
	const out = new Uint8Array(length);
	out[0] = PIECE_ENTRIES;
	new DataView(out.buffer).setUint32(1, head.length);
	out.set(head, 5);
	let offset = 5 + head.length;
	for (const row of rows) {
		if (!row.data) continue;
		out.set(row.data, offset);
		offset += row.data.byteLength;
	}
	return out;
}

function logRow(entry: Entry): LogRow {
	if (entry.kind === "noop") return { idx: entry.index, term: entry.term, kind: KIND_NOOP, data: null };
	if (entry.kind === "config") return { idx: entry.index, term: entry.term, kind: KIND_CONFIG, data: encoder.encode(JSON.stringify(entry.config)) };
	return { idx: entry.index, term: entry.term, kind: KIND_DATA, data: entry.data };
}

function readEntriesPiece(piece: Uint8Array): LogRow[] {
	const cut = "The snapshot holds entries that are cut off";
	if (piece.length < 5) throw new Error(cut);
	const headLength = new DataView(piece.buffer, piece.byteOffset, piece.byteLength).getUint32(1);
	if (5 + headLength > piece.length) throw new Error(cut);
	const head: unknown = JSON.parse(decoder.decode(piece.subarray(5, 5 + headLength)));
	if (!Array.isArray(head)) throw new Error("The snapshot holds entries that are not well formed");
	const rows: LogRow[] = [];
	let offset = 5 + headLength;
	for (const item of head as unknown[]) {
		if (!Array.isArray(item) || item.length !== 4 || !item.every((part) => Number.isSafeInteger(part))) {
			throw new Error("The snapshot holds entries that are not well formed");
		}
		const [idx, term, kind, length] = item as [number, number, number, number];
		let data: Uint8Array | null = null;
		if (length >= 0) {
			if (offset + length > piece.length) throw new Error(cut);
			data = new Uint8Array(piece.subarray(offset, offset + length));
			offset += length;
		}
		rows.push({ idx, term, kind, data });
	}
	if (offset !== piece.length) throw new Error("The snapshot holds entries that are not well formed");
	return rows;
}

function framed(pieces: Uint8Array[]): Uint8Array {
	let length = 0;
	for (const piece of pieces) length += 4 + piece.length;
	const out = new Uint8Array(length);
	const view = new DataView(out.buffer);
	let offset = 0;
	for (const piece of pieces) {
		view.setUint32(offset, piece.length);
		out.set(piece, offset + 4);
		offset += 4 + piece.length;
	}
	return out;
}

function unframed(data: Uint8Array): Uint8Array[] {
	const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
	const pieces: Uint8Array[] = [];
	let offset = 0;
	while (offset < data.length) {
		if (offset + 4 > data.length) throw new Error("The snapshot is cut off");
		const length = view.getUint32(offset);
		offset += 4;
		if (offset + length > data.length) throw new Error("The snapshot is cut off");
		pieces.push(data.subarray(offset, offset + length));
		offset += length;
	}
	return pieces;
}

/** A log store inside a SQLite database, which copies the tables of that database. */
export class SqliteLogStore implements LogStore {
	readonly #db: SqliteDatabase;
	readonly #options: SqliteLogStoreOptions;
	readonly #maxEntryBytes: number;
	readonly #busyTimeout: number;
	readonly #statements = new Map<string, SqliteStatement>();
	readonly #plans = new Map<string, Plan>();
	#tables = new Map<string, Table>();
	#hardState: HardState = { term: 0, votedFor: null, leading: false };
	#snapshotIndex = 0;
	#snapshotTerm = 0;
	#snapshotConfig: ClusterConfig | null = null;
	#lastIndex = 0;
	#lastTerm = 0;
	#commitIndex = 0;
	#savedCommitIndex = 0;
	#openGroup = 0;
	#foldedSeq = 0;
	#discardedSeq = 0;
	#epoch = 0;
	#installer: Installer | null = null;
	#opened = false;
	#closed = false;
	#collector: SqliteRowChange[] | null = null;
	readonly #listeners = new Set<(change: SqliteChange) => void>();

	/**
	 * Creates a store on a connection. Nothing is read or written before {@link open}, which the node calls.
	 *
	 * @param options - The connection and which tables to copy.
	 * @throws {ClusterError} `invalid` for options that make no sense.
	 */
	constructor(options: SqliteLogStoreOptions) {
		if (!options.database || typeof options.database.prepare !== "function" || typeof options.database.exec !== "function") {
			throw new ClusterError("invalid", "The store needs a database from bun:sqlite or node:sqlite");
		}
		const maxEntryBytes = options.maxEntryBytes ?? 4 * 1024 * 1024;
		const busyTimeout = options.busyTimeout ?? 10_000;
		if (!Number.isFinite(maxEntryBytes) || maxEntryBytes < 1024) throw new ClusterError("invalid", "maxEntryBytes must be at least 1024");
		if (!Number.isFinite(busyTimeout) || busyTimeout < 0) throw new ClusterError("invalid", "busyTimeout must not be negative");
		this.#db = options.database;
		this.#options = options;
		this.#maxEntryBytes = maxEntryBytes;
		this.#busyTimeout = busyTimeout;
	}

	/** The last entry in the log, or the snapshot point when the log is empty. */
	get lastIndex(): number {
		return this.#lastIndex;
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

	/** The tables the store copies. */
	get tables(): string[] {
		return [...this.#tables.keys()];
	}

	/**
	 * Calls a listener after the store itself changed rows of copied tables, next to `onChange`.
	 * Use it to bring caches and whatever else you derive from the tables in line with them.
	 *
	 * @param listener - Receives every change from now on.
	 * @returns A function that removes the listener.
	 */
	subscribe(listener: (change: SqliteChange) => void): () => void {
		this.#listeners.add(listener);
		return () => {
			this.#listeners.delete(listener);
		};
	}

	async open(): Promise<LogState> {
		this.#db.exec("PRAGMA journal_mode = WAL");
		this.#db.exec("PRAGMA busy_timeout = 0");
		this.#db.exec("PRAGMA foreign_keys = OFF");
		this.#db.exec(`PRAGMA synchronous = ${this.#options.synchronous === "normal" ? "NORMAL" : "FULL"}`);
		this.#installer = null;
		this.#dropStage(this.#stageFile());
		const configs: Array<{ index: number; config: ClusterConfig }> = [];
		const undone = await this.#locked(() => {
			this.#db.exec(
				`CREATE TABLE IF NOT EXISTS cluster_control (
					id INTEGER PRIMARY KEY CHECK (id = 1),
					mode INTEGER NOT NULL,
					term INTEGER NOT NULL,
					voted_for TEXT,
					snapshot_index INTEGER NOT NULL,
					snapshot_term INTEGER NOT NULL,
					snapshot_config TEXT,
					commit_index INTEGER NOT NULL
				);
				CREATE TABLE IF NOT EXISTS cluster_log (idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, kind INTEGER NOT NULL, flag INTEGER NOT NULL, data BLOB);
				CREATE TABLE IF NOT EXISTS cluster_pending (seq INTEGER PRIMARY KEY AUTOINCREMENT, tbl TEXT NOT NULL, op INTEGER NOT NULL, old TEXT, new TEXT);
				INSERT OR IGNORE INTO cluster_control (id, mode, term, voted_for, snapshot_index, snapshot_term, snapshot_config, commit_index)
				VALUES (1, 0, 0, NULL, 0, 0, NULL, 0);`,
			);
			if (this.#options.blobs) {
				this.#db.exec(
					`CREATE TABLE IF NOT EXISTS cluster_blobs (key TEXT PRIMARY KEY NOT NULL, size INTEGER NOT NULL, hash BLOB NOT NULL) WITHOUT ROWID;
					CREATE TABLE IF NOT EXISTS cluster_blob_tasks (id INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT, due INTEGER NOT NULL DEFAULT 0, tries INTEGER NOT NULL DEFAULT 0);
					CREATE INDEX IF NOT EXISTS cluster_blob_tasks_key ON cluster_blob_tasks (key);
					CREATE INDEX IF NOT EXISTS cluster_blob_tasks_due ON cluster_blob_tasks (due, id);`,
				);
			}
			this.#installTriggers();
			this.#setMode(MODE_APPLYING);
			const rows = this.#collect();
			try {
				this.#discardPending();
			} finally {
				this.#collector = null;
			}
			this.#setMode(MODE_FOLLOWING);
			return rows;
		});
		const control = this.#all("SELECT term, voted_for, snapshot_index, snapshot_term, snapshot_config, commit_index FROM cluster_control")[0] as {
			term: number;
			voted_for: string | null;
			snapshot_index: number;
			snapshot_term: number;
			snapshot_config: string | null;
			commit_index: number;
		};
		this.#hardState = { term: control.term, votedFor: control.voted_for, leading: false };
		this.#snapshotIndex = control.snapshot_index;
		this.#snapshotTerm = control.snapshot_term;
		this.#snapshotConfig = control.snapshot_config === null ? null : this.#parseConfig(control.snapshot_config);
		this.#readTail();
		this.#commitIndex = Math.min(this.#lastIndex, Math.max(control.commit_index, this.#snapshotIndex));
		this.#savedCommitIndex = control.commit_index;
		this.#openGroup = this.#findOpenGroup();
		for (const row of this.#all("SELECT idx, data FROM cluster_log WHERE kind = ? ORDER BY idx", KIND_CONFIG) as Array<{ idx: number; data: Uint8Array }>) {
			configs.push({ index: row.idx, config: this.#parseConfig(decoder.decode(row.data)) });
		}
		this.#opened = true;
		this.#report("undone", undone);
		return {
			hardState: { ...this.#hardState },
			snapshotIndex: this.#snapshotIndex,
			snapshotTerm: this.#snapshotTerm,
			snapshotConfig: this.#snapshotConfig ? cloneConfig(this.#snapshotConfig) : null,
			lastIndex: this.#lastIndex,
			lastTerm: this.#lastTerm,
			configs,
			commitIndex: this.#commitIndex,
		};
	}

	async saveHardState(state: HardState): Promise<void> {
		this.#endInstall();
		const undone = await this.#locked(
			() => {
				const rows = this.#collect();
				try {
					if (!state.leading) {
						this.#setMode(MODE_APPLYING);
						this.#discardPending();
					}
				} finally {
					this.#collector = null;
				}
				this.#run("UPDATE cluster_control SET term = ?, voted_for = ?, mode = ?", state.term, state.votedFor, state.leading ? MODE_LEADING : MODE_FOLLOWING);
				return rows;
			},
			() => {
				this.#hardState = { ...state };
			},
		);
		this.#report("undone", undone);
	}

	async tail(): Promise<{ lastIndex: number; lastTerm: number }> {
		return { lastIndex: this.#lastIndex, lastTerm: this.#lastTerm };
	}

	async term(index: number): Promise<number | undefined> {
		return this.#termAt(index);
	}

	async entries(from: number, to: number, maxBytes: number): Promise<Entry[]> {
		return this.#logRows(Math.max(from, this.#snapshotIndex + 1), Math.min(to, this.#lastIndex), maxBytes).map((row) => this.#entryOf(row));
	}

	async appendLocal(term: number, bodies: EntryBody[]): Promise<Entry[]> {
		for (const body of bodies) {
			if (body.kind === "data") {
				throw new ClusterError("invalid", "This store records the changes to its tables, so write to the database and call flush instead of propose");
			}
		}
		this.#endInstall();
		return await this.#locked(
			() => {
				const added: Entry[] = [];
				let index = this.#lastIndex;
				for (const body of bodies) {
					index += 1;
					const entry: Entry = { index, term, ...body };
					this.#insertEntry(entry);
					added.push(entry);
				}
				this.#saveCommitIndex();
				return added;
			},
			(entries) => {
				if (entries.length === 0) return;
				this.#lastIndex = (entries[entries.length - 1] as Entry).index;
				this.#lastTerm = term;
				this.#openGroup = 0;
			},
		);
	}

	async append(entries: Entry[]): Promise<void> {
		if (entries.length === 0) return;
		this.#endInstall();
		const applied = await this.#locked(
			() => {
				const state = { last: this.#lastIndex, open: this.#openGroup, rows: this.#collect() };
				try {
					this.#setMode(MODE_APPLYING);
					for (const entry of entries) this.#appendEntry(entry, state);
				} finally {
					this.#collector = null;
				}
				this.#setMode(this.#hardState.leading ? MODE_LEADING : MODE_FOLLOWING);
				this.#saveCommitIndex();
				return state;
			},
			(state) => {
				this.#lastIndex = state.last;
				this.#lastTerm = (entries[entries.length - 1] as Entry).term;
				this.#openGroup = state.open;
			},
		);
		this.#report("applied", applied.rows);
	}

	async truncate(from: number): Promise<void> {
		if (from <= this.#snapshotIndex) throw new Error(`Entry ${from} is already part of the snapshot`);
		if (from > this.#lastIndex) return;
		this.#endInstall();
		const undone = await this.#locked(
			() => {
				this.#setMode(MODE_APPLYING);
				const rows = this.#collect();
				try {
					let completing = false;
					for (let index = this.#lastIndex; index >= from; index -= 1) {
						const flag = this.#flagAt(index);
						if (flag === FLAG_FINAL) {
							completing = true;
							this.#applyStored(index, true);
						} else if (flag === FLAG_PART) {
							if (completing) this.#applyStored(index, true);
						} else {
							completing = false;
						}
					}
					for (let index = from - 1; completing && index > this.#snapshotIndex && this.#flagAt(index) === FLAG_PART; index -= 1) {
						this.#applyStored(index, true);
					}
				} finally {
					this.#collector = null;
				}
				this.#run("DELETE FROM cluster_log WHERE idx >= ?", from);
				this.#setMode(this.#hardState.leading ? MODE_LEADING : MODE_FOLLOWING);
				if (this.#commitIndex >= from) this.#commitIndex = from - 1;
				this.#saveCommitIndex();
				let start = 0;
				for (let index = from - 1; index > this.#snapshotIndex && this.#flagAt(index) === FLAG_PART; index -= 1) start = index;
				return { start, rows };
			},
			(done) => {
				this.#openGroup = done.start;
				this.#readTail();
				this.#epoch += 1;
			},
		);
		this.#report("undone", undone.rows);
	}

	commit(index: number): void {
		if (index > this.#commitIndex) this.#commitIndex = Math.min(index, this.#lastIndex);
	}

	async compact(index: number, term: number, config: ClusterConfig): Promise<void> {
		if (index <= this.#snapshotIndex) return;
		if (index > this.#lastIndex) throw new Error(`Entry ${index} is not in the log`);
		this.#endInstall();
		await this.#locked(
			() => {
				let target = index;
				let targetTerm = term;
				while (target > this.#snapshotIndex && this.#flagAt(target) === FLAG_PART) target -= 1;
				if (target <= this.#snapshotIndex) return null;
				if (target !== index) targetTerm = this.#termAt(target) as number;
				this.#run("DELETE FROM cluster_log WHERE idx <= ?", target);
				this.#run("UPDATE cluster_control SET snapshot_index = ?, snapshot_term = ?, snapshot_config = ?", target, targetTerm, JSON.stringify(config));
				this.#saveCommitIndex();
				return { index: target, term: targetTerm };
			},
			(point) => {
				if (!point) return;
				this.#snapshotIndex = point.index;
				this.#snapshotTerm = point.term;
				this.#snapshotConfig = cloneConfig(config);
			},
		);
	}

	async snapshot(commitIndex: number): Promise<SnapshotData> {
		const result = await this.#locked(
			() => {
				const folded = this.#hardState.leading ? this.#fold() : null;
				const last = folded ? folded.index : this.#lastIndex;
				let index = Math.min(Math.max(commitIndex, this.#snapshotIndex), last);
				while (index > this.#snapshotIndex && this.#flagAt(index) === FLAG_PART) index -= 1;
				const pieces: Uint8Array[] = [];
				for (const [name, table] of this.#tables) {
					const scan: Scan = { cursor: null, nulls: false, done: false, limit: FIRST_SCAN };
					for (;;) {
						const piece = this.#rowsPiece(name, table, scan, 1024 * 1024);
						if (!piece) break;
						pieces.push(piece);
					}
				}
				pieces.push(this.#sequencesPiece());
				const data = framed(pieces);
				const entries = (this.#all("SELECT idx, term, kind, data FROM cluster_log WHERE idx > ? ORDER BY idx", index) as LogRow[]).map((row) =>
					this.#entryOf(row),
				);
				return { folded, snapshot: { index, term: this.#termAt(index) as number, data, entries } };
			},
			(done) => {
				if (done.folded) this.#noteFold(done.folded);
			},
		);
		return result.snapshot;
	}

	async install(snapshot: Snapshot): Promise<void> {
		const pieces = unframed(snapshot.data);
		const installer = this.#beginInstall({ index: snapshot.index, term: snapshot.term, config: snapshot.config });
		try {
			for (const piece of pieces) this.#installPiece(installer, piece);
			this.#stageEntries(installer, snapshot.entries.map(logRow));
		} catch (error) {
			this.#endInstall();
			throw error;
		}
		await this.#installFinish(installer);
	}

	/**
	 * Starts reading a snapshot in pieces, so a database of any size reaches a member that is too far behind.
	 * The tables are read a few rows at a time while the application keeps writing, and the entries written
	 * meanwhile travel at the end, where the receiving store applies them over what it loaded.
	 *
	 * @param commitIndex - The last entry that is final.
	 * @returns The reader.
	 */
	async openSnapshot(commitIndex: number): Promise<SnapshotReader> {
		if (this.#closed) throw new ClusterError("halted", "The store is closed");
		let index = Math.min(Math.max(commitIndex, this.#snapshotIndex), this.#lastIndex);
		while (index > this.#snapshotIndex && this.#flagAt(index) === FLAG_PART) index -= 1;
		const term = this.#termAt(index) as number;
		const epoch = this.#epoch;
		const tables = [...this.#tables];
		const scan: Scan = { cursor: null, nulls: false, done: false, limit: FIRST_SCAN };
		let position = 0;
		let phase = 0;
		let next = index + 1;
		let end = index;
		let closed = false;
		const check = (): void => {
			if (this.#closed) throw new ClusterError("halted", "The store is closed");
			if (closed || this.#epoch !== epoch || this.#snapshotIndex > index) throw new ClusterError("failed", INTERRUPTED);
		};
		return {
			index,
			term,
			read: async (maxBytes: number): Promise<Uint8Array | null> => {
				check();
				while (phase === 0) {
					const item = tables[position];
					if (!item) {
						phase = 1;
						break;
					}
					const piece = this.#rowsPiece(item[0], item[1], scan, maxBytes);
					if (piece) return piece;
					position += 1;
					scan.cursor = null;
					scan.nulls = false;
					scan.done = false;
					scan.limit = FIRST_SCAN;
				}
				if (phase === 1) {
					phase = 2;
					return this.#sequencesPiece();
				}
				if (phase === 2) {
					await this.#locked(
						() => (this.#hardState.leading ? this.#fold() : null),
						(folded) => {
							if (folded) this.#noteFold(folded);
						},
					);
					check();
					end = this.#lastIndex;
					phase = 3;
				}
				if (phase === 3) {
					const rows = this.#logRows(next, end, maxBytes);
					const first = rows[0];
					if (first) {
						if (first.idx !== next) throw new ClusterError("failed", INTERRUPTED);
						next = (rows[rows.length - 1] as LogRow).idx + 1;
						return entriesPiece(rows);
					}
					if (next <= end) throw new ClusterError("failed", INTERRUPTED);
					phase = 4;
				}
				return null;
			},
			close: (): void => {
				closed = true;
			},
		};
	}

	/**
	 * Starts receiving a snapshot in pieces. The pieces are kept in a side database next to this one, so nothing
	 * shows and nobody waits while they arrive. {@link SnapshotWriter.finish} then replaces the tables and the log
	 * in one transaction, and other connections see the old data until it commits.
	 *
	 * @param point - The entry the snapshot replaces the log up to, and the membership at that entry.
	 * @returns The writer.
	 */
	async beginInstall(point: SnapshotPoint): Promise<SnapshotWriter> {
		const installer = this.#beginInstall(point);
		const live = (): void => {
			if (this.#installer === installer && this.#epoch === installer.epoch) return;
			if (this.#installer === installer) this.#endInstall();
			throw new ClusterError("failed", INTERRUPTED);
		};
		return {
			write: async (piece: Uint8Array): Promise<void> => {
				live();
				try {
					this.#installPiece(installer, piece);
				} catch (error) {
					this.#endInstall();
					throw error;
				}
			},
			finish: async (): Promise<{ lastIndex: number; lastTerm: number }> => {
				live();
				return await this.#installFinish(installer);
			},
			abort: async (): Promise<void> => {
				if (this.#installer === installer) this.#endInstall();
			},
		};
	}

	/**
	 * The index of the files that `ClusterBlobs` copies. Pass it as its `index`.
	 *
	 * @throws {ClusterError} `invalid` when the store was created without `blobs: true`.
	 */
	get blobs(): BlobIndex {
		if (!this.#options.blobs) throw new ClusterError("invalid", "The store was created without blobs: true");
		const entryOf = (row: { key: string; size: number; hash: Uint8Array }): BlobEntry => ({ key: row.key, size: row.size, hash: new Uint8Array(row.hash) });
		const one = (key: string): BlobEntry | null => {
			const row = this.#all("SELECT key, size, hash FROM cluster_blobs WHERE key = ?", key)[0] as { key: string; size: number; hash: Uint8Array } | undefined;
			return row ? entryOf(row) : null;
		};
		const record = async (change: () => boolean): Promise<{ changed: boolean; index: number; term: number }> => {
			const refuse = (): never => {
				throw new ClusterError("not_leader", "This node does not lead, so it cannot change the index of the files");
			};
			if (!this.#hardState.leading) refuse();
			const result = await this.#locked(
				() => {
					if (!this.#hardState.leading) refuse();
					const changed = change();
					return { changed, folded: this.#fold() };
				},
				(done) => {
					if (done.folded) this.#noteFold(done.folded);
				},
			);
			return { changed: result.changed, index: this.#lastIndex, term: this.#lastTerm };
		};
		return {
			get: async (key: string): Promise<BlobEntry | null> => one(key),
			list: async (after: string, limit: number): Promise<BlobEntry[]> =>
				(
					this.#all("SELECT key, size, hash FROM cluster_blobs WHERE key > ? ORDER BY key LIMIT ?", after, limit) as Array<{
						key: string;
						size: number;
						hash: Uint8Array;
					}>
				).map(entryOf),
			set: async (entries: BlobEntry[], replace = true): Promise<{ index: number; term: number }> => {
				const at = await record(() => {
					for (const entry of entries) {
						if (!replace && one(entry.key)) continue;
						this.#run(
							"INSERT INTO cluster_blobs (key, size, hash) VALUES (?, ?, ?) ON CONFLICT (key) DO UPDATE SET size = excluded.size, hash = excluded.hash",
							entry.key,
							entry.size,
							entry.hash,
						);
					}
					return true;
				});
				return { index: at.index, term: at.term };
			},
			remove: async (keys: string[]): Promise<{ index: number; term: number } | null> => {
				const at = await record(() => {
					let changed = false;
					for (const key of keys) {
						if (!one(key)) continue;
						this.#run("DELETE FROM cluster_blobs WHERE key = ?", key);
						changed = true;
					}
					return changed;
				});
				return at.changed ? { index: at.index, term: at.term } : null;
			},
			view: async (key: string): Promise<BlobView> => {
				if (this.#hardState.leading && this.#all("SELECT 1 AS found FROM cluster_pending LIMIT 1").length > 0) {
					await this.#locked(
						() => (this.#hardState.leading ? this.#fold() : null),
						(folded) => {
							if (folded) this.#noteFold(folded);
						},
					);
				}
				const task = this.#all("SELECT id, tries FROM cluster_blob_tasks WHERE key = ? ORDER BY id DESC LIMIT 1", key)[0] as
					{ id: number; tries: number } | undefined;
				return { entry: one(key), task: task ? { id: task.id, tries: task.tries } : null, position: this.#lastIndex, final: this.#commitIndex };
			},
			tasks: async (now: number, limit: number): Promise<BlobTask[]> =>
				(
					this.#all("SELECT id, key, tries FROM cluster_blob_tasks WHERE due <= ? ORDER BY due, id LIMIT ?", now, limit) as Array<{
						id: number;
						key: string | null;
						tries: number;
					}>
				).map((row) => ({ id: row.id, key: row.key, tries: row.tries })),
			enqueue: async (keys: Array<string | null>): Promise<void> => {
				await this.#locked(() => {
					for (const key of keys) {
						if (key === null) this.#run("DELETE FROM cluster_blob_tasks WHERE key IS NULL");
						else this.#run("DELETE FROM cluster_blob_tasks WHERE key = ?", key);
						this.#run("INSERT INTO cluster_blob_tasks (key) VALUES (?)", key);
					}
				});
			},
			finish: async (id: number): Promise<void> => {
				await this.#locked(() => {
					this.#run("DELETE FROM cluster_blob_tasks WHERE id = ?", id);
				});
			},
			defer: async (id: number, due: number): Promise<void> => {
				await this.#locked(() => {
					this.#run("UPDATE cluster_blob_tasks SET due = ?, tries = tries + 1 WHERE id = ?", due, id);
				});
			},
			state: async (): Promise<{ queued: number; position: number; final: number }> => {
				const row = this.#all("SELECT COUNT(*) AS queued FROM cluster_blob_tasks")[0] as { queued: number };
				const pending = this.#all("SELECT 1 AS found FROM cluster_pending LIMIT 1").length > 0;
				return { queued: row.queued, position: this.#lastIndex + (pending ? 1 : 0), final: this.#commitIndex };
			},
		};
	}

	/**
	 * Remembers where the record of changes stands. Take a mark before your writes and pass it to {@link flush} after them.
	 *
	 * @returns The mark.
	 */
	mark(): number {
		return this.#highWater();
	}

	/**
	 * Turns everything the application wrote since the mark into log entries. Call it after your transaction committed,
	 * then pass the result to `ClusterNode.confirm` and answer your client once that resolves.
	 *
	 * Writes of several callers that wait at the same time end up in the same entries, so the cluster pays for them once.
	 *
	 * @param mark - The value {@link mark} returned before the writes.
	 * @returns The entry to confirm, or `null` when nothing was written since the mark.
	 * @throws {ClusterError} `discarded` when the node lost the lead and the writes were undone, so it is safe to try them again
	 * on the new leader. `unknown_outcome` when it lost the lead and some of the writes may still become final.
	 */
	async flush(mark: number): Promise<{ index: number; term: number } | null> {
		const result = await this.#locked(
			() => {
				if (this.#highWater() <= mark) return { folded: null, tail: null };
				const pending = this.#all("SELECT 1 AS found FROM cluster_pending WHERE seq > ? LIMIT 1", mark).length > 0;
				if (!this.#hardState.leading || this.#discardedSeq > mark) {
					if (this.#foldedSeq <= mark && !pending) {
						throw new ClusterError("discarded", "This node stopped leading before the writes were recorded, and they were undone");
					}
					throw new ClusterError("unknown_outcome", "This node stopped leading while the writes were recorded");
				}
				return { folded: this.#fold(), tail: { index: this.#lastIndex, term: this.#lastTerm } };
			},
			(done) => {
				if (done.folded) this.#noteFold(done.folded);
			},
		);
		if (result.folded) return { index: result.folded.index, term: result.folded.term };
		return result.tail;
	}

	/**
	 * Stops the store. Every later call fails, and the connection stays open for you to close.
	 * Changes that were written but not flushed are undone when a store opens the database again.
	 */
	close(): void {
		this.#endInstall();
		this.#closed = true;
	}

	/**
	 * Runs your writes and resolves once the cluster holds them: it takes a mark, runs `change`, calls {@link flush}
	 * and waits for the node to confirm the entry.
	 *
	 * @param node - The node of this store.
	 * @param change - Writes to the database on any connection.
	 * @returns What `change` returned.
	 * @throws {ClusterError} What {@link flush} and `ClusterNode.confirm` throw. What `change` throws passes through.
	 */
	async write<T>(node: { confirm(index: number, term: number): Promise<unknown> }, change: () => T | Promise<T>): Promise<T> {
		const mark = this.mark();
		let result: T;
		try {
			result = await change();
		} catch (error) {
			await this.flush(mark).catch(() => undefined);
			throw error;
		}
		const entry = await this.flush(mark);
		if (entry) await node.confirm(entry.index, entry.term);
		return result;
	}

	/**
	 * Looks at the schema again and brings the recording triggers in line with it. Call it after you created or
	 * altered a table while the store was open.
	 */
	async refresh(): Promise<void> {
		await this.#locked(
			() => {
				const result = this.#hardState.leading ? this.#fold() : null;
				this.#installTriggers();
				return result;
			},
			(folded) => {
				if (folded) this.#noteFold(folded);
			},
		);
	}

	/**
	 * Runs schema changes with the recording triggers taken away, and puts them back afterwards. SQLite refuses to
	 * drop a column that a trigger names, and what a migration does to the data is not recorded: every node runs
	 * the same migration on its own copy.
	 *
	 * @param change - Makes the schema changes on any connection.
	 */
	async migrate(change: () => void | Promise<void>): Promise<void> {
		await this.#locked(
			() => {
				const result = this.#hardState.leading ? this.#fold() : null;
				for (const row of this.#all("SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'cluster!_%' ESCAPE '!'") as Array<{ name: string }>) {
					this.#db.exec(`DROP TRIGGER ${quoteName(row.name)}`);
				}
				return result;
			},
			(folded) => {
				if (folded) this.#noteFold(folded);
			},
		);
		try {
			await change();
		} finally {
			await this.#locked(() => this.#installTriggers());
		}
	}

	/**
	 * Runs changes on the store's own connection that are not recorded and not refused on a follower.
	 * Use it for what every node does on its own, such as filling a new column after a migration.
	 *
	 * @param change - Makes the changes with the database it is given, without waiting for anything.
	 */
	async unlogged(change: (database: SqliteDatabase) => void): Promise<void> {
		await this.#locked(() => {
			this.#setMode(MODE_APPLYING);
			change(this.#db);
			this.#setMode(this.#hardState.leading ? MODE_LEADING : MODE_FOLLOWING);
		});
	}

	#statement(sql: string): SqliteStatement {
		let statement = this.#statements.get(sql);
		if (!statement) {
			if (this.#statements.size >= 512) this.#statements.clear();
			statement = this.#db.prepare(sql);
			this.#statements.set(sql, statement);
		}
		return statement;
	}

	#all(sql: string, ...params: unknown[]): unknown[] {
		return this.#statement(sql).all(...params);
	}

	#run(sql: string, ...params: unknown[]): unknown {
		return this.#statement(sql).run(...params);
	}

	#collect(): SqliteRowChange[] | null {
		this.#collector = this.#options.onChange || this.#listeners.size > 0 ? [] : null;
		return this.#collector;
	}

	#report(cause: SqliteChange["cause"], rows: SqliteRowChange[] | null): void {
		if (cause !== "snapshot" && (!rows || rows.length === 0)) return;
		if (!this.#options.onChange && this.#listeners.size === 0) return;
		const tables = cause === "snapshot" ? [...this.#tables.keys()] : [...new Set((rows as SqliteRowChange[]).map((row) => row.table))];
		const change: SqliteChange = { cause, tables, rows: rows ?? [] };
		try {
			this.#options.onChange?.(change);
		} catch {}
		for (const listener of this.#listeners) {
			try {
				listener(change);
			} catch {}
		}
	}

	#note(name: string, op: SqliteRowChange["op"], key: number[], literals: string[]): void {
		(this.#collector as SqliteRowChange[]).push({ table: name, op, key: key.map((position) => decode(literals[position] as string)) });
	}

	async #locked<T>(work: () => T, apply?: (result: T) => void): Promise<T> {
		const deadline = Date.now() + this.#busyTimeout;
		for (;;) {
			if (this.#closed) throw new ClusterError("halted", "The store is closed");
			try {
				this.#db.exec("BEGIN IMMEDIATE");
			} catch (error) {
				if (!isBusy(error) || Date.now() >= deadline) throw error;
				await new Promise((resolve) => setTimeout(resolve, 2));
				continue;
			}
			try {
				const result = work();
				this.#db.exec("COMMIT");
				apply?.(result);
				return result;
			} catch (error) {
				try {
					this.#db.exec("ROLLBACK");
				} catch {}
				this.#plans.clear();
				this.#savedCommitIndex = -1;
				if (this.#opened) this.#reload();
				throw error;
			}
		}
	}

	#cacheSize(): number | null {
		const row = this.#db.prepare("PRAGMA cache_size").all()[0] as { cache_size?: unknown } | undefined;
		return row && typeof row.cache_size === "number" && Number.isSafeInteger(row.cache_size) ? row.cache_size : null;
	}

	#stageFile(): string | null {
		const rows = this.#db.prepare("PRAGMA database_list").all() as Array<{ name: string; file: string | null }>;
		const main = rows.find((row) => row.name === "main");
		return main && typeof main.file === "string" && main.file !== "" ? `${main.file}-cluster-snapshot` : null;
	}

	#dropStage(file: string | null): void {
		this.#statements.clear();
		try {
			this.#db.exec("DETACH DATABASE cluster_stage");
		} catch {}
		if (file === null) return;
		try {
			rmSync(file, { force: true });
		} catch {}
	}

	#beginInstall(point: SnapshotPoint): Installer {
		if (this.#closed) throw new ClusterError("halted", "The store is closed");
		if (!isConfig(point.config)) throw new Error("The snapshot has no well-formed membership");
		this.#endInstall();
		const file = this.#stageFile();
		this.#dropStage(file);
		this.#db.exec(`ATTACH DATABASE ${quoteText(file ?? ":memory:")} AS cluster_stage`);
		const installer: Installer = {
			point: { index: point.index, term: point.term, config: cloneConfig(point.config) },
			last: point.index,
			epoch: this.#epoch,
			tables: new Map(),
			file,
		};
		this.#installer = installer;
		try {
			this.#db.exec("PRAGMA cluster_stage.journal_mode = MEMORY");
			this.#db.exec("PRAGMA cluster_stage.synchronous = OFF");
			this.#db.exec(
				`CREATE TABLE cluster_stage.cluster_log (idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, kind INTEGER NOT NULL, flag INTEGER NOT NULL, data BLOB);
				CREATE TABLE cluster_stage.cluster_sequences (name TEXT PRIMARY KEY, seq INTEGER NOT NULL);`,
			);
		} catch (error) {
			this.#endInstall();
			throw error;
		}
		return installer;
	}

	#installPiece(installer: Installer, piece: Uint8Array): void {
		const type = piece[0];
		if (type !== PIECE_ROWS && type !== PIECE_SEQUENCES && type !== PIECE_ENTRIES) throw new Error("The snapshot has a format this store does not know");
		if (type === PIECE_ENTRIES) {
			this.#stageEntries(installer, readEntriesPiece(piece));
			return;
		}
		if (installer.last !== installer.point.index) throw new Error("The snapshot holds rows after its entries");
		let content: unknown;
		try {
			content = JSON.parse(decoder.decode(piece.subarray(1)));
		} catch (cause) {
			throw new Error("The snapshot is not readable", { cause });
		}
		if (typeof content !== "object" || content === null) throw new Error("The snapshot is not readable");
		this.#db.exec("BEGIN");
		try {
			if (type === PIECE_ROWS) this.#stageRows(installer, content as { t?: unknown; c?: unknown; r?: unknown });
			else this.#stageSequences((content as { s?: unknown }).s);
			this.#db.exec("COMMIT");
		} catch (error) {
			try {
				this.#db.exec("ROLLBACK");
			} catch {}
			throw error;
		}
	}

	#stageRows(installer: Installer, content: { t?: unknown; c?: unknown; r?: unknown }): void {
		const name = content.t;
		const columns = content.c;
		if (typeof name !== "string" || !Array.isArray(columns) || !Array.isArray(content.r) || !columns.every((column) => typeof column === "string")) {
			throw new Error("The snapshot holds rows that are not well formed");
		}
		const staged = installer.tables.get(name);
		if (!staged) {
			this.#plan(name, columns as string[]);
			const source = (columns as string[]).map((column) => (column === "rowid" ? 'rowid AS "rowid"' : quoteName(column))).join(", ");
			this.#db.exec(`CREATE TABLE cluster_stage.${quoteName(name)} AS SELECT ${source} FROM main.${quoteName(name)} WHERE 0`);
			installer.tables.set(name, [...(columns as string[])]);
		} else if (staged.length !== columns.length || staged.some((column, position) => column !== columns[position])) {
			throw new Error(`The snapshot names the columns of table ${name} in two ways`);
		}
		const names = (columns as string[]).map(quoteName).join(", ");
		const values = (columns as string[]).map((_, position) => value(position)).join(", ");
		const insert = `INSERT INTO cluster_stage.${quoteName(name)} (${names}) VALUES (${values})`;
		for (const row of content.r as unknown[]) {
			if (!isLiterals(row, columns.length)) throw new Error(`A row of ${name} in the snapshot does not match its columns`);
			const params: unknown[] = [];
			for (const literal of row) bind(literal, params);
			this.#run(insert, ...params);
		}
	}

	#stageSequences(sequences: unknown): void {
		if (typeof sequences !== "object" || sequences === null) return;
		for (const [name, seq] of Object.entries(sequences as Record<string, unknown>)) {
			if (typeof seq !== "number" || !Number.isSafeInteger(seq)) continue;
			this.#run("INSERT OR REPLACE INTO cluster_stage.cluster_sequences (name, seq) VALUES (?, ?)", name, seq);
		}
	}

	#stageEntries(installer: Installer, rows: LogRow[]): void {
		if (rows.length === 0) return;
		this.#db.exec("BEGIN");
		try {
			for (const row of rows) {
				if (row.idx !== installer.last + 1) throw new Error(`Entry ${row.idx} in the snapshot does not follow entry ${installer.last}`);
				let flag = FLAG_NONE;
				if (row.kind === KIND_DATA) {
					flag = row.data ? (row.data[0] as number) : FLAG_NONE;
					if (flag !== FLAG_FINAL && flag !== FLAG_PART) throw new Error(`Entry ${row.idx} in the snapshot does not hold changes to tables`);
				} else if (row.kind === KIND_CONFIG) {
					this.#parseConfig(decoder.decode(row.data ?? new Uint8Array(0)));
				} else if (row.kind !== KIND_NOOP) {
					throw new Error(`Entry ${row.idx} in the snapshot is of an unknown kind`);
				}
				this.#run("INSERT INTO cluster_stage.cluster_log (idx, term, kind, flag, data) VALUES (?, ?, ?, ?, ?)", row.idx, row.term, row.kind, flag, row.data);
				installer.last = row.idx;
			}
			this.#db.exec("COMMIT");
		} catch (error) {
			try {
				this.#db.exec("ROLLBACK");
			} catch {}
			throw error;
		}
	}

	async #installFinish(installer: Installer): Promise<{ lastIndex: number; lastTerm: number }> {
		const point = installer.point;
		this.#installer = null;
		const cache = this.#cacheSize();
		const small = cache !== null && (cache < 0 ? -cache < SWAP_CACHE_KIB : cache * 4 < SWAP_CACHE_KIB);
		try {
			if (small) this.#db.exec(`PRAGMA cache_size = -${SWAP_CACHE_KIB}`);
			await this.#locked(
				() => {
					this.#setMode(MODE_APPLYING);
					for (const row of this.#all("SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'cluster!_%' ESCAPE '!'") as Array<{
						name: string;
					}>) {
						this.#db.exec(`DROP TRIGGER ${quoteName(row.name)}`);
					}
					const kept: string[] = [];
					for (const [name, table] of this.#tables) {
						const target = `main.${quoteName(name)}`;
						const local = (installer.tables.get(name) ?? []).filter((column) => table.local.has(column));
						if (local.length > 0) {
							const stash = quoteName(`cluster_keep_${kept.length}`);
							const key = table.key.map(quoteName);
							const source = table.key.map((column) => (column === "rowid" ? 'rowid AS "rowid"' : quoteName(column)));
							this.#db.exec(`CREATE TABLE cluster_stage.${stash} AS SELECT ${[...source, ...local.map(quoteName)].join(", ")} FROM ${target}`);
							this.#db.exec(`CREATE INDEX cluster_stage.${quoteName(`cluster_keep_${kept.length}_key`)} ON ${stash} (${key.join(", ")})`);
							kept.push(
								`UPDATE ${target} SET ${local.map((column) => `${quoteName(column)} = kept.${quoteName(column)}`).join(", ")} FROM cluster_stage.${stash} AS kept WHERE ${key
									.map((column) => `${target}.${column} ${table.nullable ? "IS" : "="} kept.${column}`)
									.join(" AND ")}`,
							);
						}
						this.#db.exec(`DELETE FROM ${target}`);
					}
					for (const [name, columns] of installer.tables) {
						if (!this.#tables.has(name)) throw new Error(`The snapshot holds table ${name}, which this node does not copy. Upgrade this node`);
						const names = columns.map(quoteName).join(", ");
						this.#db.exec(`INSERT OR REPLACE INTO main.${quoteName(name)} (${names}) SELECT ${names} FROM cluster_stage.${quoteName(name)} ORDER BY _rowid_`);
					}
					for (const restore of kept) this.#db.exec(restore);
					const sequences = this.#db.prepare("SELECT name, seq FROM cluster_stage.cluster_sequences").all() as Array<{ name: string; seq: number }>;
					for (const row of sequences) {
						if (!this.#tables.has(row.name)) continue;
						const changed = this.#run("UPDATE sqlite_sequence SET seq = MAX(seq, ?) WHERE name = ?", row.seq, row.name) as { changes?: number | bigint };
						if (!changed || Number(changed.changes) === 0) this.#run("INSERT INTO sqlite_sequence (name, seq) VALUES (?, ?)", row.name, row.seq);
					}
					this.#db.exec("DELETE FROM main.cluster_log");
					this.#db.exec("DELETE FROM main.cluster_pending");
					this.#db.exec(
						"INSERT INTO main.cluster_log (idx, term, kind, flag, data) SELECT idx, term, kind, flag, data FROM cluster_stage.cluster_log ORDER BY idx",
					);
					this.#installTriggers();
					if (this.#options.blobs) {
						this.#db.exec("DELETE FROM cluster_blob_tasks WHERE key IS NULL");
						this.#db.exec("INSERT INTO cluster_blob_tasks (key) VALUES (NULL)");
					}
					let open = 0;
					let after = point.index;
					for (;;) {
						const rows = this.#all("SELECT idx, flag FROM main.cluster_log WHERE idx > ? ORDER BY idx LIMIT ?", after, PAGE) as Array<{
							idx: number;
							flag: number;
						}>;
						if (rows.length === 0) break;
						for (const row of rows) {
							after = row.idx;
							if (row.flag === FLAG_PART) {
								if (open === 0) open = row.idx;
								continue;
							}
							if (row.flag === FLAG_FINAL) {
								for (let index = open === 0 ? row.idx : open; index <= row.idx; index += 1) this.#applyStored(index, false);
							}
							open = 0;
						}
					}
					this.#run(
						"UPDATE cluster_control SET snapshot_index = ?, snapshot_term = ?, snapshot_config = ?, commit_index = ?, mode = ?",
						point.index,
						point.term,
						JSON.stringify(point.config),
						point.index,
						this.#hardState.leading ? MODE_LEADING : MODE_FOLLOWING,
					);
				},
				() => {
					this.#snapshotIndex = point.index;
					this.#snapshotTerm = point.term;
					this.#snapshotConfig = cloneConfig(point.config);
					this.#commitIndex = point.index;
					this.#savedCommitIndex = point.index;
					this.#readTail();
					this.#openGroup = this.#findOpenGroup();
				},
			);
			this.#report("snapshot", null);
		} finally {
			this.#dropStage(installer.file);
			if (small) {
				try {
					this.#db.exec(`PRAGMA cache_size = ${cache}`);
					this.#db.exec("PRAGMA shrink_memory");
				} catch {}
			}
		}
		return { lastIndex: this.#lastIndex, lastTerm: this.#lastTerm };
	}

	#endInstall(): void {
		const installer = this.#installer;
		if (!installer) return;
		this.#installer = null;
		this.#dropStage(installer.file);
	}

	#appendEntry(entry: Entry, state: { last: number; open: number }): void {
		if (entry.index !== state.last + 1) throw new Error(`Entry ${entry.index} does not follow entry ${state.last}`);
		state.last = entry.index;
		const flag = this.#insertEntry(entry);
		if (flag === FLAG_PART) {
			if (state.open === 0) state.open = entry.index;
			return;
		}
		if (flag === FLAG_FINAL) {
			for (let index = state.open; state.open !== 0 && index < entry.index; index += 1) this.#applyStored(index, false);
			this.#applyPart((entry as Entry & { kind: "data" }).data, false);
		}
		state.open = 0;
	}

	#logRows(from: number, to: number, maxBytes: number): LogRow[] {
		const result: LogRow[] = [];
		let bytes = 0;
		let next = from;
		while (next <= to) {
			const rows = this.#all("SELECT idx, term, kind, data FROM cluster_log WHERE idx >= ? AND idx <= ? ORDER BY idx LIMIT ?", next, to, 64) as LogRow[];
			if (rows.length === 0) break;
			for (const row of rows) {
				bytes += row.data ? row.data.byteLength : 64;
				if (result.length > 0 && bytes > maxBytes) return result;
				result.push(row);
			}
			next = (rows[rows.length - 1] as LogRow).idx + 1;
		}
		return result;
	}

	#rowsPiece(name: string, table: Table, scan: Scan, maxBytes: number): Uint8Array | null {
		const target = quoteName(name);
		const keys = table.key.map(quoteName);
		const image = `json_array(${table.columns.map((column) => `quote(${quoteName(column)})`).join(", ")})`;
		const positions = table.key.map((column) => table.columns.indexOf(column));
		const rows: string[] = [];
		let bytes = 0;
		if (table.nullable && !scan.nulls) {
			scan.nulls = true;
			const missing = keys.map((key) => `${key} IS NULL`).join(" OR ");
			for (const row of this.#all(`SELECT ${image} AS r FROM ${target} WHERE ${missing}`) as Array<{ r: string }>) {
				rows.push(row.r);
				bytes += row.r.length;
			}
		}
		while (!scan.done && bytes < maxBytes) {
			const params: unknown[] = [];
			const conditions: string[] = [];
			if (table.nullable) conditions.push(...keys.map((key) => `${key} IS NOT NULL`));
			if (scan.cursor) {
				for (const literal of scan.cursor) bind(literal, params);
				conditions.push(`(${keys.join(", ")}) > (${scan.cursor.map((_, position) => value(position)).join(", ")})`);
			}
			const where = conditions.length > 0 ? ` WHERE ${conditions.join(" AND ")}` : "";
			const select = `SELECT ${image} AS r FROM ${target}${where} ORDER BY ${keys.join(", ")}`;
			const statement = this.#statement(select);
			let last: string | undefined;
			let ended = true;
			if (typeof statement.iterate === "function") {
				const found = statement.iterate(...params) as Iterable<{ r: string }> & { return?: () => unknown };
				try {
					for (const row of found) {
						rows.push(row.r);
						bytes += row.r.length;
						last = row.r;
						if (bytes >= maxBytes) {
							ended = false;
							break;
						}
					}
				} finally {
					found.return?.();
				}
			} else {
				params.push(scan.limit);
				const page = this.#all(`${select} LIMIT ?${params.length}`, ...params) as Array<{ r: string }>;
				let largest = 1;
				for (const row of page) {
					rows.push(row.r);
					bytes += row.r.length;
					last = row.r;
					if (row.r.length > largest) largest = row.r.length;
				}
				ended = page.length < scan.limit;
				scan.limit = Math.max(1, Math.min(scan.limit * 4, 2000, Math.floor(maxBytes / largest)));
			}
			if (ended || last === undefined) {
				scan.done = true;
				break;
			}
			const literals = JSON.parse(last) as string[];
			scan.cursor = positions.map((position) => literals[position] as string);
		}
		if (rows.length === 0) return null;
		return textPiece(PIECE_ROWS, `{"t":${JSON.stringify(name)},"c":${JSON.stringify(table.columns)},"r":[${rows.join(",")}]}`);
	}

	#sequencesPiece(): Uint8Array {
		const sequences: Record<string, number> = {};
		for (const row of this.#all("SELECT name, seq FROM sqlite_sequence") as Array<{ name: string; seq: number }>) {
			if (this.#tables.has(row.name)) sequences[row.name] = row.seq;
		}
		return textPiece(PIECE_SEQUENCES, `{"s":${JSON.stringify(sequences)}}`);
	}

	#reload(): void {
		try {
			this.#readTail();
			this.#openGroup = this.#findOpenGroup();
			if (this.#commitIndex > this.#lastIndex) this.#commitIndex = this.#lastIndex;
		} catch {}
	}

	#setMode(mode: number): void {
		this.#run("UPDATE cluster_control SET mode = ?", mode);
	}

	#saveCommitIndex(): void {
		if (this.#commitIndex === this.#savedCommitIndex) return;
		this.#run("UPDATE cluster_control SET commit_index = ?", this.#commitIndex);
		this.#savedCommitIndex = this.#commitIndex;
	}

	#highWater(): number {
		const row = this.#all("SELECT seq FROM sqlite_sequence WHERE name = 'cluster_pending'")[0] as { seq: number } | undefined;
		return row ? row.seq : 0;
	}

	#readTail(): void {
		const row = this.#all("SELECT idx, term FROM cluster_log ORDER BY idx DESC LIMIT 1")[0] as { idx: number; term: number } | undefined;
		this.#lastIndex = row ? row.idx : this.#snapshotIndex;
		this.#lastTerm = row ? row.term : this.#snapshotTerm;
	}

	#termAt(index: number): number | undefined {
		if (index === this.#snapshotIndex) return this.#snapshotTerm;
		const row = this.#all("SELECT term FROM cluster_log WHERE idx = ?", index)[0] as { term: number } | undefined;
		return row?.term;
	}

	#flagAt(index: number): number {
		const row = this.#all("SELECT flag FROM cluster_log WHERE idx = ?", index)[0] as { flag: number } | undefined;
		return row ? row.flag : FLAG_NONE;
	}

	#findOpenGroup(): number {
		let start = 0;
		for (let index = this.#lastIndex; index > this.#snapshotIndex && this.#flagAt(index) === FLAG_PART; index -= 1) start = index;
		return start;
	}

	#parseConfig(text: string): ClusterConfig {
		const config: unknown = JSON.parse(text);
		if (!isConfig(config)) throw new Error("A stored membership is not well formed");
		return config;
	}

	#entryOf(row: LogRow): Entry {
		if (row.kind === KIND_NOOP) return { index: row.idx, term: row.term, kind: "noop" };
		if (row.kind === KIND_CONFIG) return { index: row.idx, term: row.term, kind: "config", config: this.#parseConfig(decoder.decode(row.data as Uint8Array)) };
		return { index: row.idx, term: row.term, kind: "data", data: new Uint8Array(row.data as Uint8Array) };
	}

	#insertEntry(entry: Entry): number {
		let kind = KIND_NOOP;
		let flag = FLAG_NONE;
		let data: Uint8Array | null = null;
		if (entry.kind === "config") {
			kind = KIND_CONFIG;
			data = encoder.encode(JSON.stringify(entry.config));
		} else if (entry.kind === "data") {
			kind = KIND_DATA;
			data = entry.data;
			flag = data[0] as number;
			if (flag !== FLAG_FINAL && flag !== FLAG_PART) throw new Error(`Entry ${entry.index} does not hold changes to tables`);
		}
		this.#run("INSERT INTO cluster_log (idx, term, kind, flag, data) VALUES (?, ?, ?, ?, ?)", entry.index, entry.term, kind, flag, data);
		return flag;
	}

	#noteFold(folded: { index: number; term: number; seq: number }): void {
		this.#lastIndex = folded.index;
		this.#lastTerm = folded.term;
		this.#foldedSeq = Math.max(this.#foldedSeq, folded.seq);
	}

	#fold(): { index: number; term: number; seq: number } | null {
		const term = this.#hardState.term;
		let index = this.#lastIndex;
		let seq = 0;
		let changes: string[] = [];
		let used = new Set<string>();
		let size = 0;
		const emit = (flag: number): void => {
			const header: Record<string, string[]> = {};
			for (const name of used) header[name] = (this.#tables.get(name) as Table).columns;
			const body = encoder.encode(`{"t":${JSON.stringify(header)},"c":[${changes.join(",")}]}`);
			const data = new Uint8Array(body.length + 1);
			data[0] = flag;
			data.set(body, 1);
			index += 1;
			this.#run("INSERT INTO cluster_log (idx, term, kind, flag, data) VALUES (?, ?, ?, ?, ?)", index, term, KIND_DATA, flag, data);
			changes = [];
			used = new Set();
			size = 0;
		};
		for (;;) {
			const rows = this.#all("SELECT seq, tbl, op, old, new FROM cluster_pending WHERE seq > ? ORDER BY seq LIMIT ?", seq, PAGE) as PendingRow[];
			if (rows.length === 0) break;
			for (const row of rows) {
				if (!this.#tables.has(row.tbl)) throw new Error(`A change to table ${row.tbl} was recorded, but the store does not copy that table`);
				if (size >= this.#maxEntryBytes) emit(FLAG_PART);
				const change = `[${JSON.stringify(row.tbl)},${row.op},${row.old ?? "null"},${row.new ?? "null"}]`;
				changes.push(change);
				used.add(row.tbl);
				size += change.length;
				seq = row.seq;
			}
		}
		if (changes.length === 0) return null;
		emit(FLAG_FINAL);
		this.#run("DELETE FROM cluster_pending WHERE seq <= ?", seq);
		this.#saveCommitIndex();
		return { index, term, seq };
	}

	#discardPending(): void {
		let before = Number.MAX_SAFE_INTEGER;
		let highest = 0;
		for (;;) {
			const rows = this.#all("SELECT seq, tbl, op, old, new FROM cluster_pending WHERE seq < ? ORDER BY seq DESC LIMIT ?", before, PAGE) as PendingRow[];
			if (rows.length === 0) break;
			for (const row of rows) {
				const table = this.#tables.get(row.tbl);
				if (!table) throw new Error(`A change to table ${row.tbl} was recorded, but the store does not copy that table`);
				const old = row.old === null ? null : (JSON.parse(row.old) as string[]);
				const next = row.new === null ? null : (JSON.parse(row.new) as string[]);
				this.#undo(row.tbl, table.columns, row.op, old, next);
				if (row.seq > highest) highest = row.seq;
				before = row.seq;
			}
		}
		if (highest === 0) return;
		this.#run("DELETE FROM cluster_pending");
		this.#discardedSeq = Math.max(this.#discardedSeq, highest);
		this.#epoch += 1;
	}

	#applyStored(index: number, reverse: boolean): void {
		const row = this.#all("SELECT data FROM cluster_log WHERE idx = ?", index)[0] as { data: Uint8Array | null } | undefined;
		if (!row?.data) throw new Error(`Entry ${index} is not in the log`);
		this.#applyPart(row.data, reverse);
	}

	#applyPart(data: Uint8Array, reverse: boolean): void {
		const part = JSON.parse(decoder.decode(data.subarray(1))) as Part;
		if (typeof part !== "object" || part === null || typeof part.t !== "object" || part.t === null || !Array.isArray(part.c)) {
			throw new Error("An entry does not hold a well-formed list of changes");
		}
		for (let position = 0; position < part.c.length; position += 1) {
			const change = part.c[reverse ? part.c.length - 1 - position : position];
			if (!Array.isArray(change)) throw new Error("An entry does not hold a well-formed list of changes");
			const [name, op, old, next] = change;
			const columns = part.t[name];
			if (!Array.isArray(columns)) throw new Error(`An entry changes table ${String(name)} without naming its columns`);
			if (reverse) this.#undo(name, columns, op, old, next);
			else this.#change(name, columns, op, old, next);
		}
	}

	#undo(name: string, columns: string[], op: number, old: string[] | null, next: string[] | null): void {
		if (op === OP_INSERT) this.#change(name, columns, OP_DELETE, next, null);
		else if (op === OP_DELETE) this.#change(name, columns, OP_INSERT, null, old);
		else this.#change(name, columns, OP_UPDATE, next, old);
	}

	#change(name: string, columns: string[], op: number, old: string[] | null, next: string[] | null): void {
		const plan = this.#plan(name, columns);
		const params: unknown[] = [];
		if (op === OP_INSERT) {
			if (!isLiterals(next, plan.width)) throw new Error(`An insert into ${name} does not match its columns`);
			for (const literal of next) bind(literal, params);
			const kept = plan.keep ? (this.#run(plan.keep, ...params.slice(0, plan.keepParams)) as { changes?: number | bigint }) : null;
			if (!kept || Number(kept.changes) === 0) this.#run(plan.insert, ...params);
			if (this.#collector) this.#note(name, "insert", plan.key, next);
			return;
		}
		if (!isLiterals(old, plan.width)) throw new Error(`A change to ${name} does not match its columns`);
		if (op === OP_DELETE) {
			for (const position of plan.key) bind(old[position], params);
			this.#run(plan.remove, ...params);
			if (this.#collector) this.#note(name, "delete", plan.key, old);
			return;
		}
		if (op !== OP_UPDATE || !isLiterals(next, plan.width)) throw new Error(`A change to ${name} is of an unknown kind`);
		for (const literal of next) bind(literal, params);
		const values = params.length;
		for (const position of plan.key) bind(old[position], params);
		const result = this.#run(plan.update, ...params) as { changes?: number | bigint };
		if (!result || Number(result.changes) === 0) this.#run(plan.insert, ...params.slice(0, values));
		if (!this.#collector) return;
		if (plan.key.every((position) => old[position] === next[position])) {
			this.#note(name, "update", plan.key, next);
			return;
		}
		this.#note(name, "delete", plan.key, old);
		this.#note(name, "insert", plan.key, next);
	}

	#plan(name: string, columns: string[]): Plan {
		const id = `${name}\u0000${columns.join("\u0000")}`;
		const cached = this.#plans.get(id);
		if (cached) return cached;
		const table = this.#tables.get(name);
		if (!table) throw new Error(`An entry changes table ${name}, which this node does not copy. Upgrade this node`);
		const known = new Set(table.columns);
		for (const column of columns) {
			if (typeof column !== "string" || !known.has(column)) {
				throw new Error(`An entry changes column ${String(column)} of table ${name}, which this node does not have. Upgrade this node`);
			}
		}
		const key = table.key.map((column) => {
			const position = columns.indexOf(column);
			if (position < 0) throw new Error(`An entry changes table ${name} without its key column ${column}`);
			return position;
		});
		const names = columns.map(quoteName);
		const target = quoteName(name);
		const where = key.map((position, offset) => `${names[position]} IS ${value(columns.length + offset)}`).join(" AND ");
		const copied = columns.map((_, position) => position).filter((position) => !table.local.has(columns[position] as string));
		const set = copied.map((position) => `${names[position]} = ${value(position)}`).join(", ");
		const plan: Plan = {
			insert: `INSERT OR REPLACE INTO ${target} (${names.join(", ")}) VALUES (${columns.map((_, position) => value(position)).join(", ")})`,
			update: `UPDATE OR REPLACE ${target} SET ${set} WHERE ${where}`,
			remove: `DELETE FROM ${target} WHERE ${key.map((position, offset) => `${names[position]} IS ${value(offset)}`).join(" AND ")}`,
			keep:
				copied.length < columns.length
					? `UPDATE OR REPLACE ${target} SET ${set} WHERE ${key.map((position) => `${names[position]} IS ${value(position)}`).join(" AND ")}`
					: null,
			keepParams: (Math.max(...copied) + 1) * 2,
			key,
			width: columns.length,
		};
		if (this.#plans.size >= 1024) this.#plans.clear();
		this.#plans.set(id, plan);
		return plan;
	}

	#installTriggers(): void {
		const excluded = new Set(this.#options.exclude ?? []);
		const wanted = this.#options.tables ? new Set(this.#options.tables) : null;
		const tables = new Map<string, Table>();
		const desired = new Map<string, string>();
		const listed = this.#db.prepare("PRAGMA table_list").all() as Array<{ schema: string; name: string; type: string; wr: number }>;
		for (const item of listed) {
			if (item.schema !== "main" || item.type !== "table") continue;
			const index = this.#options.blobs === true && item.name === BLOBS;
			if ((item.name.startsWith("cluster_") && !index) || item.name.startsWith("sqlite_") || excluded.has(item.name)) continue;
			if (wanted && !wanted.has(item.name) && !index) continue;
			const info = this.#db.prepare(`PRAGMA table_xinfo(${quoteName(item.name)})`).all() as Array<{
				name: string;
				type: string;
				notnull: number;
				pk: number;
				hidden: number;
			}>;
			const columns = info.filter((column) => column.hidden === 0).map((column) => column.name);
			const primary = info.filter((column) => column.pk > 0).sort((a, b) => a.pk - b.pk);
			let key = primary.map((column) => column.name);
			const alias = primary.length === 1 && (primary[0] as { type: string }).type.toUpperCase() === "INTEGER";
			const nullable = primary.length > 0 && !alias && Number(item.wr) !== 1 && primary.some((column) => Number(column.notnull) === 0);
			if (key.length === 0) {
				if (columns.some((column) => column.toLowerCase() === "rowid")) {
					throw new ClusterError("invalid", `Table ${item.name} has no primary key and a column named rowid, so its rows cannot be told apart`);
				}
				columns.unshift("rowid");
				key = ["rowid"];
			}
			const local = new Set((this.#options.localColumns?.[item.name] ?? []).filter((column) => columns.includes(column)));
			for (const column of key) {
				if (local.has(column)) {
					throw new ClusterError("invalid", `Column ${column} of table ${item.name} is part of its primary key, so it cannot be local`);
				}
			}
			tables.set(item.name, { columns, key, nullable, local });
			const copied =
				local.size > 0
					? ` OF ${columns
							.filter((column) => !local.has(column))
							.map(quoteName)
							.join(", ")}`
					: "";
			const target = quoteName(item.name);
			const label = quoteText(item.name);
			const guard = "SELECT RAISE(ABORT, 'cluster: this node does not lead, send the write to the leader') WHERE (SELECT mode FROM cluster_control) <> 2;";
			const image = (row: string): string => `json_array(${columns.map((column) => `quote(${row}.${quoteName(column)})`).join(", ")})`;
			const record = (op: number, old: string, next: string): string =>
				`INSERT INTO cluster_pending (tbl, op, old, new) VALUES (${label}, ${op}, ${old}, ${next});`;
			const trigger = (letter: string, event: string, statement: string): void => {
				const name = `cluster_${letter}_${item.name}`;
				desired.set(
					name,
					`CREATE TRIGGER ${quoteName(name)} AFTER ${event} ON ${target} WHEN (SELECT mode FROM cluster_control) <> 1 BEGIN ${guard} ${statement} END`,
				);
			};
			trigger("i", "INSERT", record(OP_INSERT, "NULL", image("NEW")));
			trigger("u", `UPDATE${copied}`, record(OP_UPDATE, image("OLD"), image("NEW")));
			trigger("d", "DELETE", record(OP_DELETE, image("OLD"), "NULL"));
		}
		if (wanted) {
			for (const name of wanted) {
				if (!tables.has(name)) throw new ClusterError("invalid", `Table ${name} does not exist or cannot be copied`);
			}
		}
		if (this.#options.blobs) {
			const task = (letter: string, event: string, row: string): void => {
				const name = `cluster_blobs_${letter}`;
				desired.set(
					name,
					`CREATE TRIGGER ${name} AFTER ${event} ON ${BLOBS} BEGIN DELETE FROM cluster_blob_tasks WHERE key = ${row}.key; INSERT INTO cluster_blob_tasks (key) VALUES (${row}.key); END`,
				);
			};
			task("i", "INSERT", "NEW");
			task("u", "UPDATE", "NEW");
			task("d", "DELETE", "OLD");
		}
		const existing = this.#db.prepare("SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'cluster!_%' ESCAPE '!'").all() as Array<{
			name: string;
			sql: string;
		}>;
		for (const row of existing) {
			if (desired.get(row.name) === row.sql) desired.delete(row.name);
			else this.#db.exec(`DROP TRIGGER ${quoteName(row.name)}`);
		}
		for (const sql of desired.values()) this.#db.exec(sql);
		this.#tables = tables;
		this.#plans.clear();
		this.#statements.clear();
		this.#epoch += 1;
	}
}

interface LogRow {
	idx: number;
	term: number;
	kind: number;
	data: Uint8Array | null;
}

interface PendingRow {
	seq: number;
	tbl: string;
	op: number;
	old: string | null;
	new: string | null;
}
