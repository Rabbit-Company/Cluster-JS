/**
 * Small files for what a member must keep across restarts when it has no database of its own:
 * its identity, the roster of its mesh and the state of a witness.
 *
 * Every write goes to a temporary file first, is pushed to disk and then renamed over the old file,
 * so a crash leaves either the old content or the new one and never half of it.
 *
 * @example
 * ```ts
 * import { Witness } from "@rabbit-company/cluster";
 * import { Mesh } from "@rabbit-company/cluster/mesh";
 * import { FileWitnessStore, loadIdentity, readRoster, writeRoster } from "@rabbit-company/cluster/files";
 *
 * const identity = await loadIdentity("data/identity.json");
 * const mesh = new Mesh({
 *   id: "witness-1",
 *   identity,
 *   roster: await readRoster("data/roster.json"),
 *   onEvent: (event) => {
 *     if (event.type === "roster") void writeRoster("data/roster.json", event.roster);
 *   },
 * });
 * const witness = new Witness({ id: "witness-1", store: new FileWitnessStore("data/witness.json"), transport: mesh.transport });
 * ```
 *
 * @module
 */
import { open, readFile, rename, rm } from "node:fs/promises";
import { dirname } from "node:path";
import { ClusterError } from "./errors.ts";
import { fingerprintOf, generateIdentity, type Identity } from "./identity.ts";
import { isRoster, type Roster } from "./mesh.ts";
import type { WitnessState, WitnessStore } from "./types.ts";

let counter = 0;
const queues = new Map<string, Promise<void>>();

async function readText(path: string): Promise<string | null> {
	try {
		return await readFile(path, "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
		throw error;
	}
}

function writeText(path: string, text: string, mode: number): Promise<void> {
	const written = (queues.get(path) ?? Promise.resolve()).then(() => replaceFile(path, text, mode));
	const settled = written.catch(() => undefined);
	queues.set(path, settled);
	void settled.then(() => {
		if (queues.get(path) === settled) queues.delete(path);
	});
	return written;
}

async function replaceFile(path: string, text: string, mode: number): Promise<void> {
	counter += 1;
	const temporary = `${path}.${process.pid}.${counter}.tmp`;
	const file = await open(temporary, "w", mode);
	try {
		await file.writeFile(text, "utf8");
		await file.sync();
	} catch (error) {
		await file.close().catch(() => undefined);
		await rm(temporary, { force: true }).catch(() => undefined);
		throw error;
	}
	await file.close();
	await rename(temporary, path);
	const folder = await open(dirname(path), "r").catch(() => null);
	if (folder) {
		await folder.sync().catch(() => undefined);
		await folder.close();
	}
}

function isCount(value: unknown): value is number {
	return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

/** A witness store in one small file. */
export class FileWitnessStore implements WitnessStore {
	readonly #path: string;

	/**
	 * Creates a store. The folder of the file must exist.
	 *
	 * @param path - The file to keep the state in.
	 */
	constructor(path: string) {
		this.#path = path;
	}

	/**
	 * Loads the saved state.
	 *
	 * @returns The state, or `null` when the file does not exist yet.
	 * @throws {ClusterError} `invalid` when the file is damaged. A witness must not start from nothing then,
	 * because it could vote a second time in a term it already voted in.
	 */
	async load(): Promise<WitnessState | null> {
		const text = await readText(this.#path);
		if (text === null) return null;
		let value: unknown;
		try {
			value = JSON.parse(text);
		} catch (cause) {
			throw new ClusterError("invalid", `The witness file ${this.#path} is damaged`, { cause });
		}
		const state = value as Partial<WitnessState> | null;
		if (
			typeof state !== "object" ||
			state === null ||
			!isCount(state.term) ||
			!isCount(state.generation) ||
			!isCount(state.lastTerm) ||
			!isCount(state.lastIndex) ||
			(state.votedFor !== null && typeof state.votedFor !== "string")
		) {
			throw new ClusterError("invalid", `The witness file ${this.#path} is damaged`);
		}
		return { term: state.term, votedFor: state.votedFor, generation: state.generation, lastTerm: state.lastTerm, lastIndex: state.lastIndex };
	}

	/**
	 * Saves the state. It is on disk by the time the promise resolves.
	 *
	 * @param state - The state to save.
	 */
	save(state: WitnessState): Promise<void> {
		return writeText(this.#path, JSON.stringify(state), 0o600);
	}
}

/**
 * Loads the identity of a member from a file, and creates the identity and the file when it does not exist.
 * The file holds the private key and is readable by its owner only.
 *
 * @param path - The file to keep the identity in. Its folder must exist.
 * @param name - The label written into a new certificate.
 * @returns The identity.
 * @throws {ClusterError} `invalid` when the file is damaged.
 */
export async function loadIdentity(path: string, name?: string): Promise<Identity> {
	const text = await readText(path);
	if (text === null) {
		const identity = await generateIdentity(name);
		await writeText(path, JSON.stringify(identity), 0o600);
		return identity;
	}
	let value: unknown;
	try {
		value = JSON.parse(text);
	} catch (cause) {
		throw new ClusterError("invalid", `The identity file ${path} is damaged`, { cause });
	}
	const identity = value as Partial<Identity> | null;
	if (
		typeof identity !== "object" ||
		identity === null ||
		typeof identity.certificate !== "string" ||
		typeof identity.privateKey !== "string" ||
		typeof identity.fingerprint !== "string"
	) {
		throw new ClusterError("invalid", `The identity file ${path} is damaged`);
	}
	if ((await fingerprintOf(identity.certificate)) !== identity.fingerprint) {
		throw new ClusterError("invalid", `The fingerprint in the identity file ${path} does not belong to its certificate`);
	}
	return { certificate: identity.certificate, privateKey: identity.privateKey, fingerprint: identity.fingerprint };
}

/**
 * Reads a roster that {@link writeRoster} saved.
 *
 * @param path - The file the roster is kept in.
 * @returns The roster, or `undefined` when the file does not exist yet.
 * @throws {ClusterError} `invalid` when the file is damaged.
 */
export async function readRoster(path: string): Promise<Roster | undefined> {
	const text = await readText(path);
	if (text === null) return undefined;
	let value: unknown;
	try {
		value = JSON.parse(text);
	} catch (cause) {
		throw new ClusterError("invalid", `The roster file ${path} is damaged`, { cause });
	}
	if (!isRoster(value)) throw new ClusterError("invalid", `The roster file ${path} is damaged`);
	return value;
}

/**
 * Saves a roster, for the `roster` events of a mesh.
 *
 * @param path - The file to keep the roster in. Its folder must exist.
 * @param roster - The roster to save.
 */
export async function writeRoster(path: string, roster: Roster): Promise<void> {
	await writeText(path, JSON.stringify(roster), 0o600);
}
