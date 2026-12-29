import { afterEach, describe, expect, test, setDefaultTimeout } from "bun:test";
import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ClusterNode, MemoryLogStore } from "../src/cluster.ts";
import { Mesh, generateIdentity, joinCluster } from "../src/mesh.ts";
import { VERSION } from "../src/version.ts";
import { parseWitnessArguments, runWitnessCommand, witnessHelp } from "../src/witness-cli.ts";
import { startWitness } from "../src/witness-server.ts";
import type { WitnessServer } from "../src/witness-server.ts";

interface Running {
	id: string;
	mesh: Mesh;
	node: ClusterNode;
	stop(): Promise<void>;
}

setDefaultTimeout(30_000);

const ROOT = join(import.meta.dir, "..");
const open: Array<{ stop(): Promise<void> | void }> = [];
const folders: string[] = [];

afterEach(async () => {
	for (const item of open.splice(0)) await item.stop();
	for (const folder of folders.splice(0)) rmSync(folder, { recursive: true, force: true });
});

function folder(): string {
	const path = mkdtempSync(join(tmpdir(), "cluster-witness-"));
	folders.push(path);
	return path;
}

async function until(check: () => boolean, what: string, timeout = 10_000): Promise<void> {
	const deadline = Date.now() + timeout;
	while (!check()) {
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await new Promise((resolve) => setTimeout(resolve, 10));
	}
}

async function runNode(id: string, through?: Running): Promise<Running> {
	const identity = await generateIdentity(id);
	const mesh = new Mesh({ id, identity, listen: { port: 0, hostname: "127.0.0.1" }, reconnectDelay: 20, maxReconnectDelay: 100 });
	await mesh.start();
	const address = `127.0.0.1:${mesh.port}`;
	if (through) mesh.setRoster(await joinCluster({ code: through.mesh.createJoinCode(), id, identity, address }));
	const node = new ClusterNode({
		id,
		store: new MemoryLogStore(),
		transport: mesh.transport,
		address,
		fingerprint: identity.fingerprint,
		heartbeatInterval: 30,
		electionTimeout: 300,
		soloTimeout: 300,
		bootstrap: !through,
	});
	await node.start();
	mesh.attach(node);
	const timer = setInterval(() => void node.tick().catch(() => undefined), 10);
	let stopped = false;
	const running: Running = {
		id,
		mesh,
		node,
		stop: async () => {
			if (stopped) return;
			stopped = true;
			clearInterval(timer);
			await mesh.stop();
		},
	};
	open.push(running);
	return running;
}

async function pair(): Promise<[Running, Running]> {
	const first = await runNode("n1");
	await until(() => first.node.status().role === "leader", "the first leader");
	const second = await runNode("n2", first);
	await until(() => second.node.status().config.members.length === 2 && second.node.status().leaderId === "n1", "the second node to follow");
	return [first, second];
}

async function witnessFor(node: Running, directory: string, name?: string): Promise<WitnessServer> {
	const witness = await startWitness({
		directory,
		joinCode: node.mesh.createJoinCode(),
		port: 0,
		hostname: "127.0.0.1",
		electionTimeout: 300,
		...(name && { name }),
	});
	open.push(witness);
	return witness;
}

const linked = (witness: WitnessServer): number => witness.status().mesh.peers.filter((peer) => peer.connected).length;

describe("a witness that runs on its own", () => {
	test("joins with a code, is recorded at the address the cluster sees and lets one of two nodes take over", async () => {
		const [first, second] = await pair();
		const witness = await witnessFor(first, folder());

		expect(witness.joined).toBe(true);
		expect(witness.id).toMatch(/^witness-[0-9a-f]{8}$/u);
		const recorded = first.node.status().config.members.find((member) => member.id === witness.id);
		expect(recorded).toMatchObject({ kind: "witness", address: `127.0.0.1:${witness.port}` });
		await until(() => linked(witness) === 2, "the witness to reach both nodes");
		await until(() => second.node.status().config.members.filter((member) => member.voter).length === 3, "three voters");
		await until(() => witness.status().witness.leaderId === "n1", "the witness to know the leader");

		await first.stop();
		await until(() => second.node.status().role === "leader", "the second node to lead with the vote of the witness");
		expect(witness.status().witness.votedFor).toBe("n2");
	});

	test("finds its place again after a restart, without a code and under the name it joined with", async () => {
		const [first] = await pair();
		const directory = folder();
		const witness = await witnessFor(first, directory, "watcher");
		expect(witness.id).toBe("watcher");
		await until(() => linked(witness) === 2 && witness.status().witness.term > 0, "the witness to reach both nodes and hear the leader");
		await witness.stop();
		expect(readdirSync(directory).toSorted()).toEqual(["identity.json", "member.json", "roster.json", "witness.json"]);

		const again = await startWitness({ directory, port: 0, hostname: "127.0.0.1", electionTimeout: 300, name: "renamed", joinCode: "cj1unused" });
		open.push(again);
		expect(again.joined).toBe(false);
		expect(again.id).toBe("watcher");
		await until(() => linked(again) === 2, "the witness to reach both nodes again");
	});

	test("a first start without a code is refused and writes nothing", async () => {
		const directory = folder();
		await expect(startWitness({ directory, port: 0 })).rejects.toMatchObject({ code: "invalid" });
		expect(readdirSync(directory)).toEqual([]);
	});

	test("a port that is taken does not cost the join code", async () => {
		const [first] = await pair();
		const blocker = net.createServer();
		await new Promise<void>((resolve) => blocker.listen(0, "127.0.0.1", resolve));
		open.push({ stop: () => new Promise<void>((resolve) => blocker.close(() => resolve())) });
		const taken = (blocker.address() as net.AddressInfo).port;
		const directory = folder();
		const code = first.mesh.createJoinCode();

		await expect(startWitness({ directory, joinCode: code, port: taken, hostname: "127.0.0.1" })).rejects.toMatchObject({ code: "EADDRINUSE" });
		expect(first.node.status().config.members.length).toBe(2);

		const witness = await startWitness({ directory, joinCode: code, port: 0, hostname: "127.0.0.1", electionTimeout: 300 });
		open.push(witness);
		expect(witness.joined).toBe(true);
		expect(first.node.status().config.members.length).toBe(3);
	});

	test("a wrong code leaves the port free and the name open to change", async () => {
		const [first] = await pair();
		const directory = folder();
		const used = first.mesh.createJoinCode();
		await joinCluster({ code: used, id: "someone", kind: "witness", identity: await generateIdentity("someone") });

		await expect(startWitness({ directory, joinCode: used, port: 0, hostname: "127.0.0.1", name: "first-name" })).rejects.toMatchObject({ code: "refused" });
		expect(JSON.parse(readFileSync(join(directory, "member.json"), "utf8"))).toEqual({ id: "first-name" });

		const witness = await witnessFor(first, directory, "second-name");
		expect(witness.id).toBe("second-name");
	});

	test("options that are not well formed are refused", async () => {
		const directory = folder();
		await expect(startWitness({ directory, joinCode: "cj1x", port: 70000 })).rejects.toMatchObject({ code: "invalid" });
		await expect(startWitness({ directory, joinCode: "cj1x", name: "has space" })).rejects.toMatchObject({ code: "invalid" });
		await expect(startWitness({ directory, joinCode: "cj1x", address: "no-port" })).rejects.toMatchObject({ code: "invalid" });
		await expect(startWitness({ directory, joinCode: "not a code", port: 0, hostname: "127.0.0.1" })).rejects.toMatchObject({ code: "invalid" });
		await expect(startWitness({ directory: "", joinCode: "cj1x" })).rejects.toMatchObject({ code: "invalid" });
	});
});

describe("the cluster-witness command", () => {
	test("reads options from the command line first and from the environment second", () => {
		expect(parseWitnessArguments([], {})).toEqual({ action: "run", options: { directory: "./data" }, name: undefined });
		expect(
			parseWitnessArguments(["--port", "9000", "--name=w1", "--data", "/var/lib/witness"], {
				CLUSTER_JOIN: " cj1code ",
				CLUSTER_PORT: "8000",
				CLUSTER_HOST: "127.0.0.1",
				CLUSTER_ADDRESS: "witness.example:9000",
				CLUSTER_ELECTION_TIMEOUT: "1500",
				CLUSTER_NAME: "",
			}),
		).toEqual({
			action: "run",
			options: {
				directory: "/var/lib/witness",
				joinCode: "cj1code",
				port: 9000,
				hostname: "127.0.0.1",
				address: "witness.example:9000",
				name: "w1",
				electionTimeout: 1500,
			},
			name: "w1",
		});
		expect(parseWitnessArguments(["--port", "1", "--help"], {})).toEqual({ action: "help" });
		expect(parseWitnessArguments(["-v"], {})).toEqual({ action: "version" });
	});

	test("refuses options it does not know, options without a value and numbers that are none", () => {
		expect(() => parseWitnessArguments(["--role", "node"], {})).toThrow("Unknown option --role");
		expect(() => parseWitnessArguments(["--port"], {})).toThrow("The option --port needs a value");
		expect(() => parseWitnessArguments(["--join="], {})).toThrow("The option --join needs a value");
		expect(() => parseWitnessArguments(["--port", "0"], {})).toThrow("The port must be a number from 1 to 65535");
		expect(() => parseWitnessArguments([], { CLUSTER_PORT: "80a" })).toThrow("The port must be a number from 1 to 65535");
		expect(() => parseWitnessArguments(["--election-timeout", "-5"], {})).toThrow("The election timeout must be a number");
	});

	test("names every option and its environment variable in the help", () => {
		const help = witnessHelp();
		for (const word of ["--join", "--data", "--port", "--host", "--address", "--name", "--election-timeout", "CLUSTER_JOIN", "CLUSTER_DATA", VERSION]) {
			expect(help).toContain(word);
		}
	});

	test("joins, says what happens and stops when told to", async () => {
		const [first] = await pair();
		const lines: string[] = [];
		const output = { log: (line: string) => void lines.push(line), error: (line: string) => void lines.push(`error: ${line}`) };
		const controller = new AbortController();
		const directory = folder();
		const done = runWitnessCommand(
			["--data", directory, "--host", "127.0.0.1", "--port", String(await freePort()), "--name", "w1", "--election-timeout", "300"],
			{ CLUSTER_JOIN: first.mesh.createJoinCode() },
			output,
			controller.signal,
		);

		await until(() => lines.includes("Connected to n1") && lines.includes("Connected to n2"), "the witness to reach both nodes");
		expect(lines).toContain("Witness w1 joined a cluster of 3 members");
		expect(lines.some((line) => line.startsWith(`Cluster witness ${VERSION} runs as w1 on 127.0.0.1:`))).toBe(true);
		controller.abort();
		expect(await done).toBe(0);
		expect(lines.at(-1)).toBe("Witness w1 stopped");
		expect(lines.some((line) => line.startsWith("error:"))).toBe(false);
	});

	test("explains a code that does not work and a wrong option, with the exit codes to match", async () => {
		const [first] = await pair();
		const lines: string[] = [];
		const output = { log: (line: string) => void lines.push(line), error: (line: string) => void lines.push(line) };
		const used = first.mesh.createJoinCode();
		await joinCluster({ code: used, id: "someone", kind: "witness", identity: await generateIdentity("someone") });
		const port = String(await freePort());

		expect(await runWitnessCommand(["--data", folder(), "--host", "127.0.0.1", "--port", port, "--join", used], {}, output)).toBe(1);
		expect(lines).toEqual(["The join code is wrong, was used before or has expired. Create a new one"]);
		expect(await runWitnessCommand(["--data", folder(), "--host", "127.0.0.1", "--port", port, "--join", "nonsense"], {}, output)).toBe(1);
		expect(lines.at(-1)).toBe("This is not a join code");
		expect(await runWitnessCommand(["--data", folder()], {}, output)).toBe(1);
		expect(lines.at(-1)).toBe("A witness that starts for the first time needs a join code from a member of the cluster");
		expect(await runWitnessCommand(["--prot", "1"], {}, output)).toBe(2);
		expect(lines.slice(-2)).toEqual(["Unknown option --prot", "Run cluster-witness --help for the options"]);
		expect(await runWitnessCommand(["--version"], {}, output)).toBe(0);
		expect(lines.at(-1)).toBe(VERSION);
	});

	test("runs as a program and ends cleanly on a signal", async () => {
		const [first] = await pair();
		const child = Bun.spawn(
			[process.execPath, join(ROOT, "src/cluster-witness.ts"), "--data", folder(), "--host", "127.0.0.1", "--port", String(await freePort())],
			{ env: { PATH: process.env.PATH ?? "", CLUSTER_JOIN: first.mesh.createJoinCode(), CLUSTER_ELECTION_TIMEOUT: "300" }, stdout: "pipe", stderr: "pipe" },
		);
		open.push({ stop: () => void child.kill("SIGKILL") });
		let output = "";
		void (async () => {
			const decoder = new TextDecoder();
			for await (const chunk of child.stdout) output += decoder.decode(chunk, { stream: true });
		})();

		await until(() => output.includes("Connected to n1"), "the program to reach the leader");
		await until(() => first.node.status().config.members.some((member) => member.kind === "witness" && member.voter), "the witness to vote");
		child.kill("SIGTERM");
		expect(await child.exited).toBe(0);
		expect(output).toContain("stopped");
	});
});

describe("the version", () => {
	test("is the same in the code, in package.json and in jsr.json", () => {
		expect(JSON.parse(readFileSync(join(ROOT, "package.json"), "utf8")).version).toBe(VERSION);
		expect(JSON.parse(readFileSync(join(ROOT, "jsr.json"), "utf8")).version).toBe(VERSION);
	});
});

async function freePort(): Promise<number> {
	const server = net.createServer();
	await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
	const port = (server.address() as net.AddressInfo).port;
	await new Promise<void>((resolve) => server.close(() => resolve()));
	return port;
}
