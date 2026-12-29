import { ClusterError } from "./errors.ts";
import type { MeshEvent } from "./mesh.ts";
import { VERSION } from "./version.ts";
import { DEFAULT_WITNESS_PORT, startWitness } from "./witness-server.ts";
import type { WitnessServer, WitnessServerOptions } from "./witness-server.ts";

/** What the `cluster-witness` command was asked to do. */
export type WitnessCommand = { action: "help" } | { action: "version" } | { action: "run"; options: WitnessServerOptions; name: string | undefined };

/** Where the command writes its lines. */
export interface WitnessCommandOutput {
	/** Writes one line of normal output. */
	log(line: string): void;
	/** Writes one line about a problem. */
	error(line: string): void;
}

const FLAGS: Record<string, { variable: string; value: string; text: string }> = {
	"--join": { variable: "CLUSTER_JOIN", value: "<code>", text: "Join code from a member of the cluster. Needed on the first start only" },
	"--data": { variable: "CLUSTER_DATA", value: "<folder>", text: "Folder for the identity and the state of the witness. Default: ./data" },
	"--port": { variable: "CLUSTER_PORT", value: "<port>", text: `Port to listen on. Default: ${DEFAULT_WITNESS_PORT}` },
	"--host": { variable: "CLUSTER_HOST", value: "<address>", text: "Address to listen on. Default: 0.0.0.0" },
	"--address": {
		variable: "CLUSTER_ADDRESS",
		value: "<host:port>",
		text: "Where the other members reach this witness. Default: the address the cluster sees it connect from",
	},
	"--name": { variable: "CLUSTER_NAME", value: "<name>", text: "Name of the witness in the cluster. Default: chosen on the first start" },
	"--election-timeout": {
		variable: "CLUSTER_ELECTION_TIMEOUT",
		value: "<ms>",
		text: "Election timeout of the cluster in milliseconds, the same as on its servers. Default: 2000",
	},
};

/**
 * The help text of the `cluster-witness` command.
 *
 * @returns The text, one option per line.
 */
export function witnessHelp(): string {
	const rows = Object.entries(FLAGS).map(([flag, { variable, value, text }]) => [`${flag} ${value}`, variable, text] as const);
	const first = Math.max(...rows.map((row) => row[0].length));
	const second = Math.max(...rows.map((row) => row[1].length));
	return [
		`cluster-witness ${VERSION}`,
		"",
		"Runs a witness for a cluster built on @rabbit-company/cluster. A witness holds no data and only helps choose the leader.",
		"",
		"Usage: cluster-witness [options]",
		"",
		"Every option can also be set with the environment variable next to it. An option on the command line wins.",
		"",
		...rows.map((row) => `  ${row[0].padEnd(first)}  ${row[1].padEnd(second)}  ${row[2]}`),
		`  ${"--help".padEnd(first)}  ${"".padEnd(second)}  Show this text`,
		`  ${"--version".padEnd(first)}  ${"".padEnd(second)}  Show the version`,
	].join("\n");
}

function whole(value: string, what: string, low: number, high: number): number {
	const number = /^\d+$/u.test(value) ? Number(value) : Number.NaN;
	if (!Number.isSafeInteger(number) || number < low || number > high) throw new ClusterError("invalid", `${what} must be a number from ${low} to ${high}`);
	return number;
}

/**
 * Reads the options of the `cluster-witness` command from its arguments and the environment.
 *
 * @param args - The arguments after the name of the command.
 * @param env - The environment variables.
 * @returns What to do, with the options of the witness when it is to run.
 * @throws {ClusterError} `invalid` for an option that is unknown, has no value or has a value that is not well formed.
 */
export function parseWitnessArguments(args: string[], env: Record<string, string | undefined>): WitnessCommand {
	const given = new Map<string, string>();
	for (let index = 0; index < args.length; index += 1) {
		const argument = args[index] as string;
		if (argument === "--help" || argument === "-h") return { action: "help" };
		if (argument === "--version" || argument === "-v") return { action: "version" };
		const split = argument.indexOf("=");
		const flag = split === -1 ? argument : argument.slice(0, split);
		if (!Object.hasOwn(FLAGS, flag)) throw new ClusterError("invalid", `Unknown option ${flag}`);
		let value: string | undefined;
		if (split === -1) {
			index += 1;
			value = args[index];
		} else {
			value = argument.slice(split + 1);
		}
		if (value === undefined || value === "") throw new ClusterError("invalid", `The option ${flag} needs a value`);
		given.set(flag, value);
	}
	const read = (flag: string): string | undefined => {
		const value = given.get(flag) ?? env[(FLAGS[flag] as { variable: string }).variable]?.trim();
		return value === undefined || value === "" ? undefined : value;
	};

	const port = read("--port");
	const timeout = read("--election-timeout");
	const options: WitnessServerOptions = { directory: read("--data") ?? "./data" };
	const joinCode = read("--join");
	const hostname = read("--host");
	const address = read("--address");
	const name = read("--name");
	if (joinCode !== undefined) options.joinCode = joinCode;
	if (port !== undefined) options.port = whole(port, "The port", 1, 65535);
	if (hostname !== undefined) options.hostname = hostname;
	if (address !== undefined) options.address = address;
	if (name !== undefined) options.name = name;
	if (timeout !== undefined) options.electionTimeout = whole(timeout, "The election timeout", 1, 3_600_000);
	return { action: "run", options, name };
}

function explain(error: unknown, options: WitnessServerOptions): string {
	const code = (error as { code?: unknown } | null)?.code;
	if (code === "EADDRINUSE") return `Port ${options.port ?? DEFAULT_WITNESS_PORT} is already in use on this machine`;
	if (code === "EACCES") return `This user may not listen on port ${options.port ?? DEFAULT_WITNESS_PORT} or write to ${options.directory}`;
	if (error instanceof ClusterError) {
		if (error.code === "refused") return "The join code is wrong, was used before or has expired. Create a new one";
		if (error.code === "unreachable" || error.code === "timeout") {
			return "The member that made the join code did not answer. Check that its cluster port is open to this machine and create the code on the leading member";
		}
		return error.message;
	}
	return error instanceof Error ? error.message : String(error);
}

/**
 * Runs the `cluster-witness` command until it is told to stop.
 *
 * @param args - The arguments after the name of the command.
 * @param env - The environment variables.
 * @param output - Where to write. Default: the console.
 * @param stop - A signal that ends the witness. Without one it runs until the process ends.
 * @returns The exit code: 0 after help, the version or a clean stop, 1 when the witness could not start, 2 for options that are not well formed.
 */
export async function runWitnessCommand(
	args: string[],
	env: Record<string, string | undefined>,
	output: WitnessCommandOutput = console,
	stop?: AbortSignal,
): Promise<number> {
	let command: WitnessCommand;
	try {
		command = parseWitnessArguments(args, env);
	} catch (error) {
		output.error(error instanceof Error ? error.message : String(error));
		output.error("Run cluster-witness --help for the options");
		return 2;
	}
	if (command.action === "help") {
		output.log(witnessHelp());
		return 0;
	}
	if (command.action === "version") {
		output.log(VERSION);
		return 0;
	}

	const turnedAway = new Map<string, string>();
	const onEvent = (event: MeshEvent): void => {
		if (event.type === "connected") {
			turnedAway.delete(event.id);
			output.log(`Connected to ${event.id}`);
		} else if (event.type === "disconnected") {
			output.log(`Lost the connection to ${event.id} (${event.reason})`);
		} else if (event.type === "rejected") {
			const from = event.id ?? event.address ?? "another member";
			if (turnedAway.get(from) === event.reason) return;
			turnedAway.set(from, event.reason);
			output.error(
				event.reason === "not_member"
					? `${from} does not count this witness as a member. If it was removed from the cluster, stop it and empty its data folder`
					: `Turned away by ${from}: ${event.reason}`,
			);
		}
	};

	let server: WitnessServer;
	try {
		server = await startWitness({ ...command.options, onEvent });
	} catch (error) {
		output.error(explain(error, command.options));
		return 1;
	}

	const members = server.status().mesh.roster.members.length;
	if (server.joined) output.log(`Witness ${server.id} joined a cluster of ${members} members`);
	else if (command.options.joinCode) {
		output.log("The join code was not used, because this witness is already a member of a cluster");
	}
	if (command.name !== undefined && command.name !== server.id) {
		output.log(`This witness keeps the name ${server.id}. A witness that is a member cannot be renamed`);
	}
	output.log(`Cluster witness ${VERSION} runs as ${server.id} on ${command.options.hostname ?? "0.0.0.0"}:${server.port}`);

	await new Promise<void>((resolve) => {
		if (!stop) return;
		if (stop.aborted) resolve();
		else stop.addEventListener("abort", () => resolve(), { once: true });
	});
	await server.stop().catch(() => undefined);
	output.log(`Witness ${server.id} stopped`);
	return 0;
}
