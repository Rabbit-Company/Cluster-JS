/**
 * A whole witness in one call: its identity, its place in the cluster, its connections and its state, all kept in one folder.
 *
 * This is what the `cluster-witness` command runs. Use it to run a witness inside a program of your own.
 * A witness holds no data of the application, so the same one serves every cluster built on this package.
 *
 * @example
 * ```ts
 * import { startWitness } from "@rabbit-company/cluster/witness-server";
 *
 * const witness = await startWitness({ directory: "data", joinCode: process.env.CLUSTER_JOIN });
 * console.log(`${witness.id} listens on port ${witness.port}`);
 * ```
 *
 * @module
 */
import { randomBytes } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { ClusterError } from "./errors.ts";
import { FileWitnessStore, loadIdentity, readRoster, writeRoster } from "./files.ts";
import { joinCluster, Mesh, parseAddress } from "./mesh.ts";
import type { MeshEvent, MeshStatus } from "./mesh.ts";
import { Witness } from "./witness.ts";
import type { WitnessStatus } from "./witness.ts";

/** The port a witness listens on when none is given. */
export const DEFAULT_WITNESS_PORT = 8026;

const NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/u;

/** Options of {@link startWitness}. */
export interface WitnessServerOptions {
	/** The folder the witness keeps its name, its identity, the members of the cluster and its votes in. It is created when it does not exist. */
	directory: string;
	/** A join code from a member of the cluster. Needed on the first start only, and not read again once the witness is a member. */
	joinCode?: string;
	/** The port to listen on. Default: 8026. */
	port?: number;
	/** The address to listen on. Default: `0.0.0.0`. */
	hostname?: string;
	/** Where the other members reach this witness, as `host:port`. Default: the address the cluster sees it connect from, with its port. */
	address?: string;
	/** The name of the witness in the cluster, up to 63 letters, digits, dots, dashes or underscores. Default: chosen on the first start. It cannot change once the witness is a member. */
	name?: string;
	/** Milliseconds the witness stays loyal to a leader after it last heard from it. Use the same value as the nodes of the cluster. Default: 2000. */
	electionTimeout?: number;
	/** Milliseconds to wait for the answer to the join request. Default: 30000. */
	joinTimeout?: number;
	/** Called for everything that happens on the connections of the witness. */
	onEvent?: (event: MeshEvent) => void;
}

/** What a running witness reports about itself. */
export interface WitnessServerStatus {
	/** The term, the vote and the leader the witness knows. */
	witness: WitnessStatus;
	/** The members of the cluster and the state of the connections to them. */
	mesh: MeshStatus;
}

/** A witness started by {@link startWitness}. */
export interface WitnessServer {
	/** The name of the witness in the cluster. It differs from the `name` option when the folder already held another one. */
	id: string;
	/** The port the witness listens on. */
	port: number;
	/** Whether this start used the join code. It is `false` when the folder already held a place in a cluster. */
	joined: boolean;
	/**
	 * Reports the state of the witness and of its connections.
	 *
	 * @returns The state right now.
	 */
	status(): WitnessServerStatus;
	/**
	 * Closes every connection and stops listening. The folder keeps everything for the next start.
	 *
	 * @returns A promise that resolves once the port is free and the folder is up to date.
	 */
	stop(): Promise<void>;
}

async function memberId(directory: string, name: string | undefined, member: boolean): Promise<string> {
	const path = join(directory, "member.json");
	let text: string | null = null;
	try {
		text = await readFile(path, "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
	}
	if (text !== null) {
		let saved: { id?: unknown } | null = null;
		try {
			saved = JSON.parse(text) as { id?: unknown } | null;
		} catch {}
		if (!saved || typeof saved.id !== "string" || !NAME.test(saved.id)) throw new ClusterError("invalid", `The member file ${path} is damaged`);
		if (member || name === undefined || name === saved.id) return saved.id;
	}
	const id = name ?? `witness-${randomBytes(4).toString("hex")}`;
	await writeFile(path, JSON.stringify({ id }), { mode: 0o600 });
	return id;
}

/**
 * Starts a witness that keeps everything it needs in one folder.
 *
 * On its first start it listens, then joins the cluster with the join code, so a port that is taken never costs a code.
 * On every later start it finds its place in the folder and connects again.
 *
 * @param options - The folder, the join code for the first start, and where to listen.
 * @returns The running witness.
 * @throws {ClusterError} `invalid` for options that are not well formed, a damaged file in the folder, or a first start without a join code.
 * Whatever {@link joinCluster} throws passes through, and so does what the listener throws, such as a port that is taken.
 */
export async function startWitness(options: WitnessServerOptions): Promise<WitnessServer> {
	const port = options.port ?? DEFAULT_WITNESS_PORT;
	if (!Number.isInteger(port) || port < 0 || port > 65535) throw new ClusterError("invalid", "The port must be a number from 0 to 65535");
	if (options.name !== undefined && !NAME.test(options.name)) {
		throw new ClusterError("invalid", "The name must be up to 63 letters, digits, dots, dashes or underscores and start with a letter or a digit");
	}
	if (options.address !== undefined && !parseAddress(options.address)) throw new ClusterError("invalid", "The address must be host:port");
	if (!options.directory) throw new ClusterError("invalid", "A witness needs a folder to keep its state in");

	await mkdir(options.directory, { recursive: true, mode: 0o700 });
	const rosterPath = join(options.directory, "roster.json");
	const saved = await readRoster(rosterPath);
	if (!saved && !options.joinCode) {
		throw new ClusterError("invalid", "A witness that starts for the first time needs a join code from a member of the cluster");
	}
	const id = await memberId(options.directory, options.name, saved !== undefined);
	const identity = await loadIdentity(join(options.directory, "identity.json"), id);

	let saving: Promise<void> = Promise.resolve();
	const mesh = new Mesh({
		id,
		identity,
		listen: { port, hostname: options.hostname ?? "0.0.0.0" },
		...(saved && { roster: saved }),
		onEvent: (event) => {
			if (event.type === "roster") saving = writeRoster(rosterPath, event.roster).catch(() => undefined);
			options.onEvent?.(event);
		},
	});
	const witness = new Witness({
		id,
		store: new FileWitnessStore(join(options.directory, "witness.json")),
		transport: mesh.transport,
		...(options.electionTimeout !== undefined && { electionTimeout: options.electionTimeout }),
	});
	await witness.start();
	mesh.attach(witness);
	await mesh.start();

	if (!saved) {
		try {
			const roster = await joinCluster({
				code: options.joinCode as string,
				id,
				kind: "witness",
				identity,
				...(options.address !== undefined ? { address: options.address } : { port: mesh.port as number }),
				...(options.joinTimeout !== undefined && { timeout: options.joinTimeout }),
			});
			await writeRoster(rosterPath, roster);
			mesh.setRoster(roster);
		} catch (error) {
			await mesh.stop().catch(() => undefined);
			await saving;
			throw error;
		}
	}

	return {
		id,
		port: mesh.port as number,
		joined: !saved,
		status: () => ({ witness: witness.status(), mesh: mesh.status() }),
		stop: async () => {
			await mesh.stop();
			await saving;
		},
	};
}
