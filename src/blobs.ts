/**
 * Files that live next to the database, such as message bodies and uploads, kept the same on every node.
 *
 * The content of a file travels over the mesh in pieces. Which files exist is a table in the copied database,
 * so it follows the log like every other row. A file is written on the leader, handed to as many nodes as a write
 * to the database needs, and only then recorded. Every node keeps a list of the files it still has to fetch or
 * remove and works through it on its own, also after a restart or after it was away.
 *
 * @example
 * ```ts
 * import { ClusterBlobs } from "@rabbit-company/cluster/blobs";
 *
 * const store = new SqliteLogStore({ database, blobs: true });
 * const blobs = new ClusterBlobs({ directory: "data/blobs", node, mesh, index: store.blobs });
 * await blobs.start();
 *
 * await blobs.put("mail/2026/message-1.eml", bytes);
 * const content = await blobs.get("mail/2026/message-1.eml");
 * ```
 *
 * @module
 */
import { createHash, randomBytes } from "node:crypto";
import { mkdir, open, opendir, readFile, rename, rm, rmdir, stat, writeFile, type FileHandle } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { ClusterError } from "./errors.ts";
import type { ClusterEvent, ClusterStatus, Confirmation } from "./types.ts";

/** What the index holds about one file. */
export interface BlobEntry {
	/** The name of the file. */
	key: string;
	/** Its length in bytes. */
	size: number;
	/** The SHA-256 of its content. */
	hash: Uint8Array;
}

/** A file a node still has to look at, or a full comparison when `key` is `null`. */
export interface BlobTask {
	/** The id of the task. */
	id: number;
	/** The key of the file, or `null` for a full comparison. */
	key: string | null;
	/** How often the task was put off. */
	tries: number;
}

/** What a node knows about one file at one moment. */
export interface BlobView {
	/** The file as the index holds it, or `null` when the index has no such file. */
	entry: BlobEntry | null;
	/** The task that waits for this file, if any. */
	task: { id: number; tries: number } | null;
	/** The end of the log. Every change to the index so far is at or before it. */
	position: number;
	/** How far the log is final. */
	final: number;
}

/**
 * The index of the files, kept by the store that copies the database. `SqliteLogStore` provides one with `blobs: true`.
 *
 * `set` and `remove` work on the leader only and return the entry to confirm. Every change to the index, on any node
 * and also when one is undone, puts the file on the node's own list of tasks, which is not copied.
 */
export interface BlobIndex {
	/** Returns one file, or `null`. */
	get(key: string): Promise<BlobEntry | null>;
	/** Returns files in the order of their keys, starting after `after`. */
	list(after: string, limit: number): Promise<BlobEntry[]>;
	/**
	 * Records files on the leader. With `replace` set to `false` a file that is already recorded stays as it is.
	 * It returns the end of the log, also when nothing changed.
	 */
	set(entries: BlobEntry[], replace?: boolean): Promise<{ index: number; term: number }>;
	/** Removes files on the leader. Returns `null` when none of them was recorded. */
	remove(keys: string[]): Promise<{ index: number; term: number } | null>;
	/** Reads the file, its task and the state of the log in one step. */
	view(key: string): Promise<BlobView>;
	/** Returns the tasks that are due, oldest first. */
	tasks(now: number, limit: number): Promise<BlobTask[]>;
	/** Adds tasks. A file that already has one gets a new one in its place, and so does the full comparison, the key `null`. */
	enqueue(keys: Array<string | null>): Promise<void>;
	/** Removes a task that is done. */
	finish(id: number): Promise<void>;
	/** Puts a task off until `due`, a wall clock time in milliseconds. */
	defer(id: number, due: number): Promise<void>;
	/** Reports how many tasks wait, the end of the log and how far it is final. */
	state(): Promise<{ queued: number; position: number; final: number }>;
}

/** The part of a `ClusterNode` the files need. */
export interface BlobNode {
	/** The id of this member. */
	readonly id: string;
	/** How many nodes must hold a write right now, counting the leader. */
	readonly copiesNeeded: number;
	/** Reports the role, the leader and the membership. */
	status(): ClusterStatus;
	/** Waits until an entry is final. */
	confirm(index: number, term: number, options?: { timeout?: number }): Promise<Confirmation>;
	/** Listens to the node's events. The function it returns stops listening. */
	subscribe(listener: (event: ClusterEvent) => void): () => void;
}

/** The part of a `Mesh` the files need. */
export interface BlobTransport {
	/** Sets the handler for requests with this name. */
	handle(name: string, handler: (from: string, body: Uint8Array) => Uint8Array | void | Promise<Uint8Array | void>): void;
	/** Sends a request to a member and returns its answer. */
	request(to: string, name: string, body?: Uint8Array, options?: { timeout?: number }): Promise<Uint8Array>;
}

/** Options of {@link ClusterBlobs}. */
export interface ClusterBlobsOptions {
	/** The folder that holds the files. A file with the key `a/b.txt` is the file `a/b.txt` in it. */
	directory: string;
	/** The node of this member. */
	node: BlobNode;
	/** The mesh of this member. */
	mesh: BlobTransport;
	/** The index of the files, from the store of this member. */
	index: BlobIndex;
	/** The size of the pieces a file travels in, in bytes. Default: 256 KiB. */
	pieceBytes?: number;
	/** Milliseconds a write waits for other nodes and a request waits for its answer. Large files get more on top. Default: 30000. */
	timeout?: number;
	/** How many files a node fetches or removes at the same time. Default: 4. */
	concurrency?: number;
	/** Milliseconds between two full comparisons of the folder with the index. Default: one day. */
	sweepInterval?: number;
	/** Milliseconds a file that arrived but was never recorded is kept before it is removed. Default: one hour. */
	staleAfter?: number;
	/** Whether every file is pushed to disk before it counts. Default: `true`. */
	sync?: boolean;
	/** Called with what went wrong in the background. The work is tried again on its own. */
	onError?: (error: unknown) => void;
}

/** Writes one file in pieces. Nothing shows before `commit`. */
export interface BlobWriter {
	/** Adds bytes at the end. */
	write(chunk: Uint8Array): Promise<void>;
	/** Hands the file to the cluster and resolves once it is safe. */
	commit(): Promise<void>;
	/** Drops what was written. Safe to call more than once. */
	abort(): Promise<void>;
}

/** What {@link ClusterBlobs.status} reports. */
export interface BlobStatus {
	/** Whether the files that were in the folder before the cluster are all recorded. */
	adopted: boolean;
	/** How many files this node still has to fetch, check or remove. */
	queued: number;
	/** Whether a full comparison of the folder with the index is running. */
	sweeping: boolean;
}

const READ = "cluster:blob.read";
const OFFER = "cluster:blob.offer";
const ADOPT = "cluster:blob.adopt";
const POSITION = "cluster:blob.position";
const SEGMENT = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/u;
const HEX = /^[0-9a-f]{64}$/u;
const MAX_PIECE = 8 * 1024 * 1024;
const SLOWEST = 64;
const ADOPT_FILES = 64;
const ADOPT_BYTES = 64 * 1024 * 1024;
const REMEMBERED = 4096;
const MISSING = new Uint8Array([0]);
const EMPTY = new Uint8Array(0);

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

/**
 * Tells whether a text can name a file: 1 to 512 characters, parts divided by `/`, and every part made of
 * letters, digits, `.`, `_` and `-` with a letter or digit first.
 *
 * @param key - The text to check.
 */
export function isBlobKey(key: unknown): key is string {
	return typeof key === "string" && key.length >= 1 && key.length <= 512 && key.split("/").every((part) => SEGMENT.test(part));
}

function hex(bytes: Uint8Array): string {
	return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString("hex");
}

function isCount(value: unknown): value is number {
	return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function isMissing(error: unknown): boolean {
	const code = (error as NodeJS.ErrnoException | null)?.code;
	return code === "ENOENT" || code === "ENOTDIR";
}

function pack(value: unknown): Uint8Array {
	return encoder.encode(JSON.stringify(value));
}

function unpack(body: Uint8Array): Record<string, unknown> {
	let value: unknown;
	try {
		value = JSON.parse(decoder.decode(body));
	} catch {
		throw new ClusterError("invalid", "The request is not well formed");
	}
	if (typeof value !== "object" || value === null || Array.isArray(value)) throw new ClusterError("invalid", "The request is not well formed");
	return value as Record<string, unknown>;
}

function entryOf(key: unknown, size: unknown, hash: unknown): BlobEntry {
	if (!isBlobKey(key) || !isCount(size) || typeof hash !== "string" || !HEX.test(hash)) throw new ClusterError("invalid", "The request does not name a file");
	return { key, size, hash: new Uint8Array(Buffer.from(hash, "hex")) };
}

async function writeAll(file: FileHandle, chunk: Uint8Array): Promise<void> {
	let offset = 0;
	while (offset < chunk.byteLength) {
		const { bytesWritten } = await file.write(chunk, offset, chunk.byteLength - offset);
		offset += bytesWritten;
	}
}

async function readWhole(path: string): Promise<Uint8Array | null> {
	try {
		const data = await readFile(path);
		const whole = data.byteOffset === 0 && data.buffer.byteLength === data.byteLength;
		return whole ? new Uint8Array(data.buffer, 0, data.byteLength) : new Uint8Array(data);
	} catch (error) {
		if (isMissing(error) || (error as NodeJS.ErrnoException).code === "EISDIR") return null;
		throw error;
	}
}

async function restore(from: string, to: string): Promise<void> {
	let directory;
	try {
		directory = await opendir(from);
	} catch (error) {
		if (isMissing(error)) return;
		throw error;
	}
	for await (const item of directory) {
		const source = join(from, item.name);
		const target = join(to, item.name);
		if (item.isDirectory()) {
			await restore(source, target);
			continue;
		}
		if (!item.isFile() || (await stat(target).catch(() => null)) !== null) continue;
		await mkdir(to, { recursive: true });
		await rename(source, target);
	}
}

/**
 * Hands a folder back to the application once {@link ClusterBlobs} is done with it for good. Files from before the
 * cluster that still waited to be recorded return to their places, and the working folder `.cluster` is removed.
 * Use it on a member that leaves its cluster and goes on alone, while no `ClusterBlobs` runs on the folder. A later
 * start of `ClusterBlobs` then treats every file in the folder as one from before the cluster.
 *
 * @param directory - The folder that held the files.
 */
export async function releaseBlobs(directory: string): Promise<void> {
	const root = resolve(directory);
	const work = join(root, ".cluster");
	for (const name of ["moving", "legacy"]) await restore(join(work, name), root);
	await rm(work, { recursive: true, force: true });
}

/** Keeps files the same on every node of a cluster. */
export class ClusterBlobs {
	readonly #directory: string;
	readonly #incoming: string;
	readonly #legacy: string;
	readonly #marker: string;
	readonly #swept: string;
	readonly #node: BlobNode;
	readonly #mesh: BlobTransport;
	readonly #index: BlobIndex;
	readonly #pieceBytes: number;
	readonly #timeout: number;
	readonly #concurrency: number;
	readonly #sweepInterval: number;
	readonly #staleAfter: number;
	readonly #sync: boolean;
	readonly #onError: ((error: unknown) => void) | undefined;
	readonly #locks = new Map<string, Promise<void>>();
	readonly #stamps = new Map<string, { task: number; stamp: number }>();
	readonly #remembered = new Map<string, string>();
	readonly #publishing = new Set<string>();
	readonly #dropped = new Set<string>();
	#registering: { keys: Set<string>; done: Promise<void> } | null = null;
	#running = false;
	#adopted = false;
	#leftovers = false;
	#sweeping = false;
	#lastSweep = 0;
	#nextClean = 0;
	#wake: (() => void) | null = null;
	#poked = false;
	#unsubscribe: (() => void) | null = null;
	#jobs: Promise<void>[] = [];

	/**
	 * Creates the files of one member. Nothing happens before {@link start}.
	 *
	 * @param options - The folder, the node, the mesh and the index.
	 * @throws {ClusterError} `invalid` for options that make no sense.
	 */
	constructor(options: ClusterBlobsOptions) {
		const number = (value: number | undefined, fallback: number, name: string, least: number): number => {
			const chosen = value ?? fallback;
			if (!Number.isFinite(chosen) || chosen < least) throw new ClusterError("invalid", `${name} must be at least ${least}`);
			return chosen;
		};
		if (typeof options.directory !== "string" || options.directory === "") throw new ClusterError("invalid", "The files need a folder");
		this.#directory = resolve(options.directory);
		this.#incoming = join(this.#directory, ".cluster", "incoming");
		this.#legacy = join(this.#directory, ".cluster", "legacy");
		this.#marker = join(this.#directory, ".cluster", "adopted");
		this.#swept = join(this.#directory, ".cluster", "swept");
		this.#node = options.node;
		this.#mesh = options.mesh;
		this.#index = options.index;
		this.#pieceBytes = Math.min(MAX_PIECE, Math.floor(number(options.pieceBytes, 256 * 1024, "pieceBytes", 1)));
		this.#timeout = number(options.timeout, 30_000, "timeout", 1);
		this.#concurrency = Math.floor(number(options.concurrency, 4, "concurrency", 1));
		this.#sweepInterval = number(options.sweepInterval, 24 * 60 * 60 * 1000, "sweepInterval", 1);
		this.#staleAfter = number(options.staleAfter, 60 * 60 * 1000, "staleAfter", 0);
		this.#sync = options.sync !== false;
		this.#onError = options.onError;
		this.#mesh.handle(READ, (from, body) => {
			this.#requireNode(from);
			return this.#onRead(body);
		});
		this.#mesh.handle(OFFER, (from, body) => {
			this.#requireNode(from);
			return this.#onOffer(from, body);
		});
		this.#mesh.handle(ADOPT, (from, body) => {
			this.#requireNode(from);
			return this.#onAdopt(from, body);
		});
		this.#mesh.handle(POSITION, () => {
			const status = this.#node.status();
			if (status.role !== "leader") throw new ClusterError("not_leader", "This node does not lead", { leaderId: status.leaderId });
			return pack({ i: status.lastIndex });
		});
	}

	/**
	 * Opens the folder and starts the work in the background.
	 *
	 * Files that were in the folder before its first start are set aside in `.cluster/legacy`, recorded in the index
	 * one after the other and moved back to where they were. They stay readable on this node the whole time, so a
	 * server that becomes a cluster keeps what it has.
	 */
	async start(): Promise<void> {
		if (this.#running) return;
		await mkdir(this.#incoming, { recursive: true, mode: 0o700 });
		for (const name of await this.#names(this.#incoming)) {
			if (name.endsWith(".part")) await rm(join(this.#incoming, name), { force: true });
		}
		this.#adopted = (await stat(this.#marker).catch(() => null)) !== null;
		if (!this.#adopted) await this.#setAside();
		this.#leftovers = (await stat(this.#legacy).catch(() => null)) !== null;
		let swept = await stat(this.#swept).catch(() => null);
		if (!swept) {
			await writeFile(this.#swept, "", { mode: 0o600 });
			swept = await stat(this.#swept);
		}
		this.#lastSweep = Math.min(Date.now(), swept.mtimeMs);
		this.#running = true;
		this.#nextClean = Date.now() + this.#cleanEvery();
		this.#unsubscribe = this.#node.subscribe((event) => {
			if (event.type === "commit" || event.type === "snapshot" || event.type === "role") this.#poke();
		});
		this.#jobs = [this.#loop()];
		if (!this.#adopted) this.#jobs.push(this.#adoptLoop());
	}

	/** Stops the work in the background. Files stay where they are, and what is left to do goes on at the next start. */
	async stop(): Promise<void> {
		if (!this.#running) return;
		this.#running = false;
		this.#unsubscribe?.();
		this.#unsubscribe = null;
		this.#poke();
		await Promise.all(this.#jobs);
		this.#jobs = [];
	}

	/**
	 * Writes a file. It resolves once as many nodes hold the content as a write to the database needs and the cluster
	 * has recorded the file. A file with the same key is replaced.
	 *
	 * @param key - The name of the file, see {@link isBlobKey}.
	 * @param data - The content.
	 * @throws {ClusterError} `not_leader` on a node that does not lead, `timeout` when too few nodes took the file,
	 * and what `ClusterNode.confirm` throws.
	 */
	async put(key: string, data: Uint8Array): Promise<void> {
		const writer = await this.writer(key);
		try {
			await writer.write(data);
			await writer.commit();
		} catch (error) {
			await writer.abort().catch(() => undefined);
			throw error;
		}
	}

	/**
	 * Starts writing a file in pieces, for content that should not sit in memory at once.
	 *
	 * @param key - The name of the file.
	 * @returns The writer. Call `commit` to finish or `abort` to drop it.
	 * @throws {ClusterError} `not_leader` on a node that does not lead.
	 */
	async writer(key: string): Promise<BlobWriter> {
		this.#requireKey(key);
		this.#requireRunning();
		this.#requireLeader();
		await this.#requireFree(key);
		const part = this.#part();
		const file = await open(part, "wx", 0o600);
		const hash = createHash("sha256");
		let size = 0;
		let state: "open" | "closed" = "open";
		const drop = async (): Promise<void> => {
			await file.close().catch(() => undefined);
			await rm(part, { force: true }).catch(() => undefined);
		};
		return {
			write: async (chunk: Uint8Array): Promise<void> => {
				if (state !== "open") throw new ClusterError("invalid", "The file is already finished");
				await writeAll(file, chunk);
				hash.update(chunk);
				size += chunk.byteLength;
			},
			commit: async (): Promise<void> => {
				if (state !== "open") throw new ClusterError("invalid", "The file is already finished");
				state = "closed";
				const entry: BlobEntry = { key, size, hash: new Uint8Array(hash.digest()) };
				const staged = this.#staged(entry);
				this.#publishing.add(staged);
				try {
					try {
						if (this.#sync) await file.datasync();
						await file.close();
						await rename(part, staged);
						await this.#syncFolder(this.#incoming);
					} catch (error) {
						await drop();
						throw error;
					}
					await this.#exclusive(key, () => this.#publish(entry));
				} finally {
					this.#publishing.delete(staged);
				}
			},
			abort: async (): Promise<void> => {
				if (state !== "open") return;
				state = "closed";
				await drop();
			},
		};
	}

	/**
	 * Reads a file. A node that does not hold the content yet fetches it from another node first.
	 *
	 * @param key - The name of the file.
	 * @returns The content, or `null` when there is no such file.
	 * @throws {ClusterError} `unreachable` when the file exists but no node that can be reached holds it.
	 */
	async get(key: string): Promise<Uint8Array | null> {
		this.#requireKey(key);
		this.#requireRunning();
		const view = await this.#index.view(key);
		const entry = view.entry;
		if (!entry) return this.#adopted ? null : await readWhole(this.#aside(key));
		const settled = view.task === null;
		const local = await this.#read(entry, settled);
		if (local) return local;
		if (settled) {
			await this.#index.enqueue([key]);
			this.#poke();
		}
		await this.#exclusive(key, async () => {
			if (!(await this.#holds(entry))) await this.#pull(entry, this.#sources());
		});
		const fetched = await this.#read(entry, false);
		if (fetched) return fetched;
		throw new ClusterError("unreachable", `No node that can be reached holds the file ${key}`);
	}

	/**
	 * Tells whether a file exists.
	 *
	 * @param key - The name of the file.
	 */
	async exists(key: string): Promise<boolean> {
		this.#requireKey(key);
		this.#requireRunning();
		if (await this.#index.get(key)) return true;
		return !this.#adopted && (await this.#sizeOf(this.#aside(key))) !== null;
	}

	/**
	 * Removes a file from every node. Removing a file that does not exist is fine.
	 *
	 * @param key - The name of the file.
	 * @throws {ClusterError} `not_leader` on a node that does not lead, and what `ClusterNode.confirm` throws.
	 */
	async delete(key: string): Promise<void> {
		this.#requireKey(key);
		this.#requireRunning();
		this.#requireLeader();
		await this.#exclusive(key, async () => {
			if (this.#leftovers && !this.#adopted) {
				this.#dropped.add(key);
				const busy = this.#registering;
				if (busy?.keys.has(key)) await busy.done;
			}
			try {
				const at = await this.#index.remove([key]);
				if (at) {
					await this.#stamp(key, at.index);
					await this.#node.confirm(at.index, at.term);
					await this.#settle(key);
				}
				if (this.#leftovers) await rm(this.#aside(key), { force: true });
			} catch (error) {
				this.#dropped.delete(key);
				throw error;
			}
		});
	}

	/** Reports how far this node is with its files. */
	async status(): Promise<BlobStatus> {
		return { adopted: this.#adopted, queued: (await this.#index.state()).queued, sweeping: this.#sweeping };
	}

	#requireKey(key: string): void {
		if (!isBlobKey(key)) throw new ClusterError("invalid", "The key cannot name a file");
	}

	#requireRunning(): void {
		if (!this.#running) throw new ClusterError("halted", "The files are not started");
	}

	#requireLeader(): void {
		const status = this.#node.status();
		if (status.role !== "leader") throw new ClusterError("not_leader", "This node does not lead, so it cannot change files", { leaderId: status.leaderId });
	}

	async #requireFree(key: string): Promise<void> {
		const parts = key.split("/");
		let path = this.#directory;
		for (let index = 0; index < parts.length; index += 1) {
			path = join(path, parts[index] as string);
			const info = await stat(path).catch(() => null);
			if (!info) return;
			const last = index === parts.length - 1;
			if (last ? info.isDirectory() : !info.isDirectory()) {
				throw new ClusterError("invalid", `The key ${key} collides with ${last ? "a folder" : "a file"} of the same name`);
			}
		}
	}

	#live(key: string): string {
		return join(this.#directory, ...key.split("/"));
	}

	#aside(key: string): string {
		return join(this.#legacy, ...key.split("/"));
	}

	async #setAside(): Promise<void> {
		if ((await stat(this.#legacy).catch(() => null)) !== null) return;
		const moving = join(this.#directory, ".cluster", "moving");
		await mkdir(moving, { recursive: true, mode: 0o700 });
		for (const name of await this.#names(this.#directory)) {
			if (!name.startsWith(".")) await rename(join(this.#directory, name), join(moving, name));
		}
		await rename(moving, this.#legacy);
		await this.#syncFolder(dirname(this.#legacy));
		await this.#syncFolder(this.#directory);
	}

	#staged(entry: BlobEntry): string {
		return join(this.#incoming, `${createHash("sha256").update(entry.key).digest("hex").slice(0, 32)}.${hex(entry.hash)}`);
	}

	#part(): string {
		return join(this.#incoming, `${randomBytes(12).toString("hex")}.part`);
	}

	#poke(): void {
		this.#poked = true;
		this.#wake?.();
	}

	#report(error: unknown): void {
		try {
			this.#onError?.(error);
		} catch {}
	}

	#pause(milliseconds: number): Promise<void> {
		return new Promise((done) => setTimeout(done, milliseconds));
	}

	#exclusive<T>(key: string, work: () => Promise<T>): Promise<T> {
		const run = (this.#locks.get(key) ?? Promise.resolve()).then(work);
		const settled = run.then(
			() => undefined,
			() => undefined,
		);
		this.#locks.set(key, settled);
		void settled.then(() => {
			if (this.#locks.get(key) === settled) this.#locks.delete(key);
		});
		return run;
	}

	#remember(key: string, hash: Uint8Array): void {
		this.#remembered.delete(key);
		if (this.#remembered.size >= REMEMBERED) this.#remembered.delete(this.#remembered.keys().next().value as string);
		this.#remembered.set(key, hex(hash));
	}

	async #names(folder: string): Promise<string[]> {
		const names: string[] = [];
		try {
			for await (const item of await opendir(folder)) names.push(item.name);
		} catch (error) {
			if (!isMissing(error)) throw error;
		}
		return names;
	}

	async #syncFolder(folder: string): Promise<void> {
		if (!this.#sync) return;
		const handle = await open(folder, "r").catch(() => null);
		if (!handle) return;
		await handle.sync().catch(() => undefined);
		await handle.close();
	}

	async #place(from: string, to: string): Promise<void> {
		for (let attempt = 0; ; attempt += 1) {
			await mkdir(dirname(to), { recursive: true, mode: 0o700 });
			try {
				await rename(from, to);
				break;
			} catch (error) {
				if (attempt >= 2 || !isMissing(error) || (await this.#sizeOf(from)) === null) throw error;
			}
		}
		await this.#syncFolder(dirname(to));
	}

	async #prune(folder: string): Promise<void> {
		let current = folder;
		while (current.length > this.#directory.length && current.startsWith(this.#directory)) {
			try {
				await rmdir(current);
			} catch {
				return;
			}
			current = dirname(current);
		}
	}

	async #sizeOf(path: string): Promise<number | null> {
		const info = await stat(path).catch(() => null);
		return info && info.isFile() ? info.size : null;
	}

	async #hashOf(path: string): Promise<Uint8Array | null> {
		const file = await open(path, "r").catch(() => null);
		if (!file) return null;
		try {
			const hash = createHash("sha256");
			const buffer = new Uint8Array(1024 * 1024);
			for (;;) {
				const { bytesRead } = await file.read(buffer, 0, buffer.byteLength, null);
				if (bytesRead === 0) break;
				hash.update(buffer.subarray(0, bytesRead));
			}
			return new Uint8Array(hash.digest());
		} finally {
			await file.close();
		}
	}

	async #liveMatches(entry: BlobEntry): Promise<boolean> {
		const path = this.#live(entry.key);
		if ((await this.#sizeOf(path)) !== entry.size) return false;
		const wanted = hex(entry.hash);
		if (this.#remembered.get(entry.key) === wanted) return true;
		const found = await this.#hashOf(path);
		if (!found) return false;
		this.#remember(entry.key, found);
		return hex(found) === wanted;
	}

	async #waiting(entry: BlobEntry): Promise<string | null> {
		const staged = this.#staged(entry);
		if ((await this.#sizeOf(staged)) === entry.size) return staged;
		if (!this.#leftovers) return null;
		const aside = this.#aside(entry.key);
		if ((await this.#sizeOf(aside)) !== entry.size) return null;
		const found = await this.#hashOf(aside);
		return found && hex(found) === hex(entry.hash) ? aside : null;
	}

	async #holds(entry: BlobEntry): Promise<boolean> {
		return (await this.#waiting(entry)) !== null || (await this.#liveMatches(entry));
	}

	async #read(entry: BlobEntry, trustLive: boolean): Promise<Uint8Array | null> {
		if (!trustLive) {
			const waiting = await this.#waiting(entry);
			const data = waiting ? await readWhole(waiting) : null;
			if (data && data.byteLength === entry.size) return data;
		}
		const live = await readWhole(this.#live(entry.key));
		if (!live || live.byteLength !== entry.size) return null;
		if (trustLive) return live;
		return hex(new Uint8Array(createHash("sha256").update(live).digest())) === hex(entry.hash) ? live : null;
	}

	#sources(): string[] {
		const status = this.#node.status();
		const others = status.config.members.filter((member) => member.kind === "node" && member.id !== this.#node.id).map((member) => member.id);
		for (let index = others.length - 1; index > 0; index -= 1) {
			const other = Math.floor(Math.random() * (index + 1));
			[others[index], others[other]] = [others[other] as string, others[index] as string];
		}
		const leader = status.leaderId;
		if (leader && others.includes(leader)) return [leader, ...others.filter((id) => id !== leader)];
		return others;
	}

	#retryAt(tries: number): number {
		return Date.now() + Math.min(60_000, 1000 * 2 ** Math.min(tries, 6));
	}

	#patience(size: number): number {
		return this.#timeout + Math.ceil(size / SLOWEST);
	}

	async #pull(entry: BlobEntry, sources: string[]): Promise<boolean> {
		const wanted = hex(entry.hash);
		for (const source of sources) {
			if (!this.#running) return false;
			const part = this.#part();
			let file: FileHandle | null = null;
			try {
				file = await open(part, "wx", 0o600);
				const hash = createHash("sha256");
				let offset = 0;
				let found = true;
				while (offset < entry.size) {
					const length = Math.min(this.#pieceBytes, entry.size - offset);
					const answer = await this.#mesh.request(source, READ, pack({ k: entry.key, s: entry.size, h: wanted, o: offset, n: length }), {
						timeout: this.#timeout,
					});
					if (answer.byteLength !== length + 1 || answer[0] !== 1) {
						found = false;
						break;
					}
					const piece = answer.subarray(1);
					await writeAll(file, piece);
					hash.update(piece);
					offset += length;
				}
				if (!found || hash.digest("hex") !== wanted) continue;
				if (this.#sync) await file.datasync();
				await file.close();
				file = null;
				await rename(part, this.#staged(entry));
				await this.#syncFolder(this.#incoming);
				return true;
			} catch (error) {
				if (!(error instanceof ClusterError)) this.#report(error);
			} finally {
				if (file) await file.close().catch(() => undefined);
				await rm(part, { force: true }).catch(() => undefined);
			}
		}
		return false;
	}

	#requireNode(from: string): void {
		const member = this.#node.status().config.members.find((item) => item.id === from);
		if (member?.kind !== "node") throw new ClusterError("refused", "Only the data nodes of the cluster exchange files");
	}

	async #onRead(body: Uint8Array): Promise<Uint8Array> {
		const request = unpack(body);
		const entry = entryOf(request.k, request.s, request.h);
		const offset = request.o;
		const length = request.n;
		if (!isCount(offset) || !isCount(length) || length < 1 || length > MAX_PIECE || offset + length > entry.size) {
			throw new ClusterError("invalid", "The request asks for bytes the file does not have");
		}
		if (!this.#running) return MISSING;
		for (const path of [this.#staged(entry), this.#live(entry.key), this.#aside(entry.key)]) {
			const file = await open(path, "r").catch(() => null);
			if (!file) continue;
			try {
				const info = await file.stat();
				if (!info.isFile() || info.size !== entry.size) continue;
				const out = new Uint8Array(length + 1);
				out[0] = 1;
				let read = 0;
				while (read < length) {
					const { bytesRead } = await file.read(out, 1 + read, length - read, offset + read);
					if (bytesRead === 0) break;
					read += bytesRead;
				}
				if (read === length) return out;
			} finally {
				await file.close();
			}
		}
		return MISSING;
	}

	async #onOffer(from: string, body: Uint8Array): Promise<Uint8Array> {
		const request = unpack(body);
		const entry = entryOf(request.k, request.s, request.h);
		this.#requireRunning();
		await this.#exclusive(entry.key, async () => {
			if (await this.#holds(entry)) return;
			if (!(await this.#pull(entry, [from]))) throw new ClusterError("failed", `The file ${entry.key} could not be read from ${from}`);
		});
		return EMPTY;
	}

	async #onAdopt(from: string, body: Uint8Array): Promise<Uint8Array> {
		const request = unpack(body);
		if (!Array.isArray(request.e) || request.e.length > ADOPT_FILES) throw new ClusterError("invalid", "The request is not well formed");
		const entries = (request.e as unknown[]).map((item) => {
			if (!Array.isArray(item) || item.length !== 3) throw new ClusterError("invalid", "The request is not well formed");
			return entryOf(item[0], item[1], item[2]);
		});
		this.#requireRunning();
		this.#requireLeader();
		const fresh: BlobEntry[] = [];
		for (const entry of entries) {
			if (await this.#index.get(entry.key)) continue;
			await this.#exclusive(entry.key, async () => {
				if (await this.#holds(entry)) return;
				if (!(await this.#pull(entry, [from]))) throw new ClusterError("failed", `The file ${entry.key} could not be read from ${from}`);
			});
			fresh.push(entry);
		}
		if (fresh.length > 0) {
			const at = await this.#index.set(fresh, false);
			await this.#node.confirm(at.index, at.term);
			this.#poke();
		}
		return EMPTY;
	}

	async #publish(entry: BlobEntry): Promise<void> {
		this.#requireRunning();
		this.#requireLeader();
		await this.#spread(entry);
		const at = await this.#index.set([entry]);
		await this.#stamp(entry.key, at.index);
		await this.#node.confirm(at.index, at.term);
		await this.#settle(entry.key);
	}

	async #spread(entry: BlobEntry): Promise<void> {
		const body = pack({ k: entry.key, s: entry.size, h: hex(entry.hash) });
		const patience = this.#patience(entry.size);
		const deadline = Date.now() + patience;
		const holders = new Set<string>([this.#node.id]);
		const asking = new Set<string>();
		const again = new Map<string, number>();
		let wake: () => void = () => undefined;
		const ask = (id: string): void => {
			asking.add(id);
			this.#mesh
				.request(id, OFFER, body, { timeout: patience })
				.then(
					() => {
						holders.add(id);
					},
					() => {
						again.set(id, Date.now() + 1000);
					},
				)
				.finally(() => {
					asking.delete(id);
					wake();
				});
		};
		for (;;) {
			this.#requireRunning();
			const status = this.#node.status();
			if (status.role !== "leader") throw new ClusterError("not_leader", "This node stopped leading while it wrote the file", { leaderId: status.leaderId });
			const now = Date.now();
			for (const member of status.config.members) {
				if (member.kind !== "node" || member.id === this.#node.id || holders.has(member.id) || asking.has(member.id)) continue;
				if ((again.get(member.id) ?? 0) > now) continue;
				ask(member.id);
			}
			if (holders.size >= this.#node.copiesNeeded) return;
			if (now >= deadline) throw new ClusterError("timeout", `Too few nodes took the file ${entry.key} in time`);
			await new Promise<void>((done) => {
				const timer = setTimeout(done, 100);
				wake = (): void => {
					clearTimeout(timer);
					done();
				};
			});
		}
	}

	async #stamp(key: string, index: number): Promise<void> {
		const view = await this.#index.view(key);
		if (view.task && this.#stamps.get(key)?.task !== view.task.id) this.#stamps.set(key, { task: view.task.id, stamp: index });
	}

	async #settle(key: string): Promise<void> {
		const deadline = Date.now() + this.#timeout;
		while (this.#running && Date.now() < deadline) {
			if (await this.#reconcile(key)) return;
			await this.#pause(10);
		}
	}

	async #reconcile(key: string): Promise<boolean> {
		const view = await this.#index.view(key);
		if (!view.task) {
			this.#stamps.delete(key);
			return true;
		}
		let mark = this.#stamps.get(key);
		if (!mark || mark.task !== view.task.id) {
			mark = { task: view.task.id, stamp: view.position };
			this.#stamps.set(key, mark);
		}
		if (mark.stamp > view.position) mark.stamp = view.position;
		if (view.final < mark.stamp) return false;
		const live = this.#live(key);
		const entry = view.entry;
		try {
			if (!entry) {
				this.#remembered.delete(key);
				await rm(live, { force: true });
				await this.#prune(dirname(live));
			} else if (!(await this.#liveMatches(entry))) {
				let waiting = await this.#waiting(entry);
				if (!waiting && (await this.#pull(entry, this.#sources()))) waiting = this.#staged(entry);
				if (!waiting) {
					await this.#index.defer(view.task.id, this.#retryAt(view.task.tries));
					return false;
				}
				await this.#place(waiting, live);
				this.#remember(key, entry.hash);
			}
		} catch (error) {
			this.#report(error);
			await this.#index.defer(view.task.id, this.#retryAt(view.task.tries));
			return false;
		}
		if (this.#stamps.get(key) === mark) this.#stamps.delete(key);
		await this.#index.finish(view.task.id);
		return true;
	}

	async #loop(): Promise<void> {
		let sweep: Promise<void> | null = null;
		while (this.#running) {
			let progressed = false;
			try {
				const now = Date.now();
				if (now - this.#lastSweep >= this.#sweepInterval) {
					this.#lastSweep = now;
					await this.#index.enqueue([null]);
				}
				if (now >= this.#nextClean) {
					this.#nextClean = now + ((await this.#clean()) ? this.#cleanEvery() : Math.min(5000, this.#cleanEvery()));
				}
				const tasks = await this.#index.tasks(now, 64);
				let next = 0;
				const worker = async (): Promise<void> => {
					while (next < tasks.length && this.#running) {
						const task = tasks[next] as BlobTask;
						next += 1;
						const key = task.key;
						if (key === null) {
							if (!sweep) {
								sweep = this.#sweep(task.id)
									.catch(async (error: unknown) => {
										this.#report(error);
										await this.#index.defer(task.id, this.#retryAt(task.tries)).catch(() => undefined);
									})
									.finally(() => {
										sweep = null;
										this.#poke();
									});
							}
							continue;
						}
						if (!isBlobKey(key)) {
							await this.#index.finish(task.id);
							progressed = true;
							continue;
						}
						if (await this.#exclusive(key, () => this.#reconcile(key))) progressed = true;
					}
				};
				await Promise.all(Array.from({ length: Math.min(this.#concurrency, tasks.length) }, worker));
			} catch (error) {
				this.#report(error);
				await this.#pause(500);
			}
			if (progressed || !this.#running) continue;
			if (this.#poked) {
				this.#poked = false;
				await this.#pause(5);
				continue;
			}
			await new Promise<void>((done) => {
				const timer = setTimeout(done, 500);
				this.#wake = (): void => {
					clearTimeout(timer);
					done();
				};
			});
			this.#wake = null;
			this.#poked = false;
		}
		if (sweep) await sweep;
	}

	async #walk(folder: string, prefix: string, visit: (key: string) => Promise<boolean | void>, prune: boolean): Promise<number> {
		let left = 0;
		let directory;
		try {
			directory = await opendir(folder);
		} catch (error) {
			if (isMissing(error)) return 0;
			throw error;
		}
		for await (const item of directory) {
			left += 1;
			if (!this.#running) break;
			if (item.name.startsWith(".")) continue;
			const key = `${prefix}${item.name}`;
			if (item.isDirectory()) {
				const inside = await this.#walk(join(folder, item.name), `${key}/`, visit, prune);
				if (inside > 0 || !prune || !this.#running) continue;
				const removed = await rmdir(join(folder, item.name)).then(
					() => true,
					() => false,
				);
				if (removed) left -= 1;
			} else if (item.isFile() && isBlobKey(key)) {
				if ((await visit(key)) === true) left -= 1;
			}
		}
		return left;
	}

	async #sweep(task: number): Promise<void> {
		this.#sweeping = true;
		try {
			let after = "";
			while (this.#running) {
				const page = await this.#index.list(after, 500);
				if (page.length === 0) break;
				const missing: string[] = [];
				for (const entry of page) {
					after = entry.key;
					if ((await this.#sizeOf(this.#live(entry.key))) !== entry.size) missing.push(entry.key);
				}
				if (missing.length > 0) {
					await this.#index.enqueue(missing);
					this.#poke();
				}
			}
			if (this.#adopted) {
				let strays: string[] = [];
				const flush = async (): Promise<void> => {
					if (strays.length === 0) return;
					await this.#index.enqueue(strays);
					strays = [];
					this.#poke();
				};
				await this.#walk(
					this.#directory,
					"",
					async (key) => {
						if (await this.#index.get(key)) return;
						strays.push(key);
						if (strays.length >= 500) await flush();
					},
					true,
				);
				await flush();
			}
			if (!this.#running) return;
			await writeFile(this.#swept, "", { mode: 0o600 });
			await this.#index.finish(task);
		} finally {
			this.#sweeping = false;
		}
	}

	#cleanEvery(): number {
		return Math.max(1000, this.#staleAfter / 4);
	}

	async #caughtUp(): Promise<boolean> {
		const state = await this.#index.state();
		if (state.queued > 0 || state.final < state.position) return false;
		const status = this.#node.status();
		if (status.role === "leader") return true;
		if (!status.leaderId) return false;
		try {
			const answer = unpack(await this.#mesh.request(status.leaderId, POSITION, EMPTY, { timeout: this.#timeout }));
			if (!isCount(answer.i)) return false;
			const after = await this.#index.state();
			return after.queued === 0 && after.final >= after.position && after.final >= answer.i;
		} catch {
			return false;
		}
	}

	async #clean(): Promise<boolean> {
		const stale: string[] = [];
		const now = Date.now();
		for (const name of await this.#names(this.#incoming)) {
			const path = join(this.#incoming, name);
			if (this.#publishing.has(path)) continue;
			const info = await stat(path).catch(() => null);
			if (info && info.isFile() && now - info.mtimeMs > Math.max(this.#staleAfter, 2 * this.#patience(info.size))) stale.push(path);
		}
		const leftovers = this.#adopted && this.#leftovers;
		if (stale.length === 0 && !leftovers) return true;
		if (!(await this.#caughtUp())) return false;
		for (const path of stale) await rm(path, { force: true });
		if (leftovers) {
			await this.#walk(
				this.#legacy,
				"",
				async (key) => {
					await rm(this.#aside(key), { force: true });
					return true;
				},
				true,
			);
			await rmdir(this.#legacy).catch(() => undefined);
			this.#leftovers = false;
		}
		return true;
	}

	async #adoptLoop(): Promise<void> {
		let wait = 1000;
		while (this.#running && !this.#adopted) {
			try {
				await this.#adopt();
				if (!this.#running) return;
				await writeFile(this.#marker, "", { mode: 0o600 });
				await this.#syncFolder(dirname(this.#marker));
				this.#adopted = true;
				this.#dropped.clear();
				return;
			} catch (error) {
				if (!(error instanceof ClusterError)) this.#report(error);
			}
			const until = Date.now() + wait;
			while (this.#running && Date.now() < until) await this.#pause(Math.min(100, wait));
			wait = Math.min(30_000, wait * 2);
		}
	}

	async #adopt(): Promise<void> {
		let batch: BlobEntry[] = [];
		let known: string[] = [];
		let bytes = 0;
		const held: string[] = [];
		const flush = async (): Promise<void> => {
			if (known.length > 0) {
				await this.#index.enqueue(known);
				known = [];
				this.#poke();
			}
			const entries: BlobEntry[] = [];
			for (const entry of batch) {
				if (this.#dropped.has(entry.key)) held.push(entry.key);
				else entries.push(entry);
			}
			batch = [];
			bytes = 0;
			if (entries.length === 0) return;
			const work = this.#register(entries);
			const busy = {
				keys: new Set(entries.map((entry) => entry.key)),
				done: work.then(
					() => undefined,
					() => undefined,
				),
			};
			this.#registering = busy;
			try {
				await work;
			} finally {
				if (this.#registering === busy) this.#registering = null;
			}
		};
		await this.#walk(
			this.#legacy,
			"",
			async (key) => {
				if (await this.#index.get(key)) {
					known.push(key);
					if (known.length >= 500) await flush();
					return;
				}
				const path = this.#aside(key);
				const size = await this.#sizeOf(path);
				const hash = size === null ? null : await this.#hashOf(path);
				if (size === null || !hash) return;
				batch.push({ key, size, hash });
				bytes += size;
				if (batch.length >= ADOPT_FILES || bytes >= ADOPT_BYTES) await flush();
			},
			false,
		);
		if (this.#running) await flush();
		for (const key of held) await this.#exclusive(key, async () => undefined);
		if (held.some((key) => !this.#dropped.has(key))) throw new ClusterError("not_ready", "A file that could not be removed is still to be recorded");
	}

	async #register(entries: BlobEntry[]): Promise<void> {
		const status = this.#node.status();
		if (status.role === "leader") {
			const at = await this.#index.set(entries, false);
			await this.#node.confirm(at.index, at.term);
			this.#poke();
			return;
		}
		if (!status.leaderId) throw new ClusterError("not_ready", "No leader is known yet");
		let bytes = 0;
		for (const entry of entries) bytes += entry.size;
		await this.#mesh.request(status.leaderId, ADOPT, pack({ e: entries.map((entry) => [entry.key, entry.size, hex(entry.hash)]) }), {
			timeout: this.#patience(bytes),
		});
	}
}
