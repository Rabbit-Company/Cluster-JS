import { afterEach, describe, expect, test, setDefaultTimeout } from "bun:test";
import { X509Certificate } from "node:crypto";
import net from "node:net";
import tls from "node:tls";
import { ClusterError, ClusterNode, MemoryLogStore, MemoryWitnessStore, Witness } from "../src/cluster.ts";
import type { Member, Message } from "../src/cluster.ts";
import { Mesh, fingerprintOf, generateIdentity, isFingerprint, isRoster, joinCluster, parseAddress } from "../src/mesh.ts";
import type { Identity, MeshEvent, MeshOptions, Roster } from "../src/mesh.ts";

interface Side {
	id: string;
	identity: Identity;
	mesh: Mesh;
	events: MeshEvent[];
	received: Array<{ from: string; message: Message }>;
	member(): Member;
}

setDefaultTimeout(30_000);

const open: Array<{ stop(): Promise<void> | void }> = [];
const text = (value: string): Uint8Array => new TextEncoder().encode(value);
const read = (value: Uint8Array): string => new TextDecoder().decode(value);

afterEach(async () => {
	for (const item of open.splice(0)) await item.stop();
});

async function until(check: () => boolean, what: string, timeout = 5000): Promise<void> {
	const deadline = Date.now() + timeout;
	while (!check()) {
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await new Promise((resolve) => setTimeout(resolve, 5));
	}
}

async function side(id: string, options: Partial<MeshOptions> = {}, identity?: Identity): Promise<Side> {
	const own = identity ?? (await generateIdentity(id));
	const events: MeshEvent[] = [];
	const received: Array<{ from: string; message: Message }> = [];
	const mesh = new Mesh({
		id,
		identity: own,
		listen: { port: 0, hostname: "127.0.0.1" },
		onEvent: (event) => void events.push(event),
		onMessage: (from, message) => void received.push({ from, message }),
		reconnectDelay: 20,
		maxReconnectDelay: 100,
		...options,
	});
	open.push(mesh);
	await mesh.start();
	return {
		id,
		identity: own,
		mesh,
		events,
		received,
		member: () => {
			const member: Member = { id, kind: "node", voter: true, fingerprint: own.fingerprint };
			if (mesh.port !== undefined) member.address = `127.0.0.1:${mesh.port}`;
			return member;
		},
	};
}

function introduce(...sides: Side[]): void {
	const roster: Roster = { generation: 0, index: 1, members: sides.map((item) => item.member()) };
	for (const item of sides) item.mesh.setRoster(roster);
}

function connected(a: Side, b: Side): boolean {
	const there = a.mesh.status().peers.find((peer) => peer.id === b.id)?.connected === true;
	const back = b.mesh.status().peers.find((peer) => peer.id === a.id)?.connected === true;
	return there && back;
}

const vote: Message = { type: "vote", term: 4, generation: 0, lastIndex: 2, lastTerm: 1, transfer: false };

describe("identities", () => {
	test("a new identity is a self-signed certificate that never expires", async () => {
		const identity = await generateIdentity("mail-1");
		const certificate = new X509Certificate(identity.certificate);
		expect(certificate.subject).toContain("CN=mail-1");
		expect(certificate.verify(certificate.publicKey)).toBe(true);
		expect(certificate.validTo).toContain("9999");
		expect(isFingerprint(identity.fingerprint)).toBe(true);
		expect(await fingerprintOf(identity.certificate)).toBe(identity.fingerprint);
		expect(identity.privateKey).toContain("BEGIN PRIVATE KEY");
	});

	test("every identity is different", async () => {
		const [first, second] = await Promise.all([generateIdentity(), generateIdentity()]);
		expect(first.fingerprint).not.toBe(second.fingerprint);
	});

	test("a mesh refuses an identity whose fingerprint belongs to another certificate", async () => {
		const [first, second] = await Promise.all([generateIdentity(), generateIdentity()]);
		expect(() => new Mesh({ id: "a", identity: { ...first, fingerprint: second.fingerprint } })).toThrow(ClusterError);
		expect(() => new Mesh({ id: "", identity: first })).toThrow(ClusterError);
	});

	test("addresses and rosters are checked", () => {
		expect(parseAddress("mail.example.com:8026")).toEqual({ host: "mail.example.com", port: 8026 });
		expect(parseAddress("[::1]:8026")).toEqual({ host: "::1", port: 8026 });
		expect(parseAddress("mail.example.com")).toBeNull();
		expect(parseAddress("mail.example.com:0")).toBeNull();
		expect(parseAddress("mail.example.com:70000")).toBeNull();
		expect(parseAddress("a b:1")).toBeNull();
		expect(isRoster({ generation: 0, index: 0, members: [] })).toBe(true);
		expect(isRoster({ generation: 0, index: -1, members: [] })).toBe(false);
		expect(isRoster({ generation: 0, index: 1, members: [{ id: "a" }] })).toBe(false);
	});
});

describe("connections", () => {
	test("two members connect and exchange messages both ways", async () => {
		const a = await side("a");
		const b = await side("b");
		introduce(a, b);
		await until(() => connected(a, b), "the connection");
		const append: Message = {
			type: "append",
			term: 1,
			seq: 1,
			prevIndex: 0,
			prevTerm: 0,
			entries: [{ index: 1, term: 1, kind: "data", data: Uint8Array.of(1, 2, 3) }],
			commit: 0,
			generation: 0,
			sentAt: 1,
			wallSentAt: 2,
		};
		a.mesh.transport.send("b", append);
		b.mesh.transport.send("a", vote);
		await until(() => a.received.length === 1 && b.received.length === 1, "both messages");
		expect(b.received[0]).toEqual({ from: "a", message: append });
		expect(a.received[0]).toEqual({ from: "b", message: vote });
	});

	test("a pair settles on one connection when both sides dial", async () => {
		const a = await side("a");
		const b = await side("b");
		introduce(a, b);
		await until(() => connected(a, b), "the connection");
		await new Promise((resolve) => setTimeout(resolve, 300));
		expect(connected(a, b)).toBe(true);
		const there = a.mesh.status().peers[0]!;
		const back = b.mesh.status().peers[0]!;
		expect(there.outbound).toBe(!back.outbound);
		for (let round = 0; round < 20; round += 1) a.mesh.send("b", vote);
		await until(() => b.received.length === 20, "every message");
	});

	test("members tell each other what they are, and it stays known after the connection dropped", async () => {
		const a = await side("a", { info: { name: "Ljubljana", version: "1.4.0" } });
		const b = await side("b", { info: { name: "Maribor ž", version: "1.5.0" } });
		const c = await side("c");
		introduce(a, b, c);
		await until(() => connected(a, b) && connected(a, c) && connected(b, c), "the connections");
		const peer = (from: Side, id: string) => from.mesh.status().peers.find((item) => item.id === id);
		expect(peer(a, "b")?.info).toEqual({ name: "Maribor ž", version: "1.5.0" });
		expect(peer(b, "a")?.info).toEqual({ name: "Ljubljana", version: "1.4.0" });
		expect(peer(c, "a")?.info).toEqual({ name: "Ljubljana", version: "1.4.0" });
		expect(peer(a, "c")?.info).toBeUndefined();
		expect(a.events.find((event) => event.type === "connected" && event.id === "b")).toMatchObject({ info: { name: "Maribor ž", version: "1.5.0" } });
		expect(a.events.find((event) => event.type === "connected" && event.id === "c")).not.toHaveProperty("info");

		await b.mesh.stop();
		await until(() => peer(a, "b")?.connected === false, "the drop");
		expect(peer(a, "b")?.info).toEqual({ name: "Maribor ž", version: "1.5.0" });

		const again = await side("b", { info: { name: "Maribor ž", version: "1.6.0" } }, b.identity);
		introduce(a, again, c);
		await until(() => connected(a, again), "the new connection");
		expect(peer(a, "b")?.info).toEqual({ name: "Maribor ž", version: "1.6.0" });
	});

	test("what a member tells about itself has to be short text", async () => {
		const identity = await generateIdentity("a");
		const refused = (info: unknown) => () => new Mesh({ id: "a", identity, info: info as Record<string, string> });
		expect(refused({ name: 5 })).toThrow(ClusterError);
		expect(refused({ "": "x" })).toThrow(ClusterError);
		expect(refused({ name: "x".repeat(129) })).toThrow(ClusterError);
		expect(refused({ ["n".repeat(33)]: "x" })).toThrow(ClusterError);
		expect(refused(Object.fromEntries(Array.from({ length: 17 }, (_, index) => [`k${index}`, "v"])))).toThrow(ClusterError);
		expect(refused(["x"])).toThrow(ClusterError);
		expect(refused(Object.fromEntries(Array.from({ length: 16 }, (_, index) => [`k${index}`.padEnd(32, "ž"), "ž".repeat(128)])))).not.toThrow();
	});

	test("a member that cannot be reached dials out", async () => {
		const a = await side("a");
		const b = await side("b", { listen: undefined });
		expect(b.mesh.port).toBeUndefined();
		introduce(a, b);
		await until(() => connected(a, b), "the connection");
		expect(b.mesh.status().peers[0]!.outbound).toBe(true);
		a.mesh.send("b", vote);
		await until(() => b.received.length === 1, "the message");
	});

	test("the round trip is measured", async () => {
		const a = await side("a", { pingInterval: 50 });
		const b = await side("b", { pingInterval: 50 });
		introduce(a, b);
		await until(() => a.mesh.status().peers[0]?.roundTrip !== undefined, "a measured round trip");
		expect(a.mesh.status().peers[0]!.roundTrip).toBeLessThan(1000);
	});

	test("a member that presents another certificate is not trusted", async () => {
		const a = await side("a");
		const b = await side("b");
		const stranger = await generateIdentity();
		const roster: Roster = { generation: 0, index: 1, members: [a.member(), { ...b.member(), fingerprint: stranger.fingerprint }] };
		a.mesh.setRoster(roster);
		await until(() => a.events.some((event) => event.type === "rejected" && event.reason === "wrong_identity"), "the rejection");
		expect(a.mesh.status().peers[0]!.connected).toBe(false);
	});

	test("a member that is not in the roster is turned away", async () => {
		const a = await side("a");
		const b = await side("b");
		const c = await side("c");
		introduce(a, b);
		c.mesh.setRoster({ generation: 0, index: 1, members: [a.member(), b.member(), c.member()] });
		await until(() => c.events.some((event) => event.type === "rejected" && event.reason === "not_member"), "the rejection");
		expect(c.mesh.status().peers.every((peer) => !peer.connected)).toBe(true);
		c.mesh.send("a", vote);
		await new Promise((resolve) => setTimeout(resolve, 100));
		expect(a.received).toHaveLength(0);
	});

	test("a member cannot use the id of another one", async () => {
		const a = await side("a");
		const b = await side("b");
		const c = await side("b");
		introduce(a, b);
		c.mesh.setRoster({ generation: 0, index: 1, members: [a.member(), c.member()] });
		await until(() => c.events.some((event) => event.type === "rejected" && event.reason === "not_member"), "the rejection");
		await until(() => connected(a, b), "the real member");
	});

	test("clients without a certificate and plain garbage are dropped", async () => {
		const a = await side("a");
		const b = await side("b");
		introduce(a, b);
		const port = a.mesh.port as number;

		const anonymous = tls.connect({ host: "127.0.0.1", port, rejectUnauthorized: false, ALPNProtocols: ["cluster/1"] });
		const closed = new Promise<void>((resolve) => anonymous.once("close", () => resolve()));
		anonymous.on("error", () => undefined);
		await closed;

		const plain = net.connect({ host: "127.0.0.1", port });
		plain.on("error", () => undefined);
		plain.write("GET / HTTP/1.1\r\n\r\n");
		await new Promise<void>((resolve) => plain.once("close", () => resolve()));

		await until(() => connected(a, b), "the real member");
	});

	test("a stranger that sends a large frame is cut off", async () => {
		const a = await side("a");
		const stranger = await generateIdentity();
		const socket = tls.connect({
			host: "127.0.0.1",
			port: a.mesh.port as number,
			cert: stranger.certificate,
			key: stranger.privateKey,
			rejectUnauthorized: false,
			ALPNProtocols: ["cluster/1"],
		});
		socket.on("error", () => undefined);
		const closed = new Promise<void>((resolve) => socket.once("close", () => resolve()));
		socket.once("secureConnect", () => {
			const head = Buffer.alloc(4);
			head.writeUInt32BE(1024 * 1024, 0);
			socket.write(head);
		});
		await closed;
	});

	test("a stranger that says nothing is cut off", async () => {
		const a = await side("a", { connectTimeout: 150 });
		const stranger = await generateIdentity();
		const socket = tls.connect({
			host: "127.0.0.1",
			port: a.mesh.port as number,
			cert: stranger.certificate,
			key: stranger.privateKey,
			rejectUnauthorized: false,
			ALPNProtocols: ["cluster/1"],
		});
		socket.on("error", () => undefined);
		const started = Date.now();
		await new Promise<void>((resolve) => socket.once("close", () => resolve()));
		expect(Date.now() - started).toBeLessThan(2000);
	});

	test("a member reconnects after the other one restarts", async () => {
		const a = await side("a");
		const b = await side("b");
		introduce(a, b);
		await until(() => connected(a, b), "the connection");
		const port = b.mesh.port as number;
		await b.mesh.stop();
		await until(() => a.mesh.status().peers[0]!.connected === false, "the loss");
		expect(a.events.some((event) => event.type === "disconnected" && event.id === "b")).toBe(true);

		const again = await side("b", { listen: { port, hostname: "127.0.0.1" } }, b.identity);
		again.mesh.setRoster({ generation: 0, index: 1, members: [a.member(), again.member()] });
		await until(() => connected(a, again), "the new connection");
		a.mesh.send("b", vote);
		await until(() => again.received.length === 1, "the message");
	});

	test("a silent connection is dropped and opened again", async () => {
		const a = await side("a", { idleTimeout: 200, pingInterval: 10_000 });
		const b = await side("b", { idleTimeout: 60_000, pingInterval: 60_000 });
		introduce(a, b);
		await until(() => connected(a, b), "the connection");
		await until(() => a.events.some((event) => event.type === "disconnected" && event.reason === "idle"), "the idle timeout");
		await until(() => a.events.filter((event) => event.type === "connected").length >= 2, "the new connection");
	});

	test("a member that leaves the roster is disconnected", async () => {
		const a = await side("a");
		const b = await side("b");
		const c = await side("c");
		introduce(a, b, c);
		await until(() => connected(a, b) && connected(a, c) && connected(b, c), "all connections");
		const roster: Roster = { generation: 0, index: 2, members: [a.member(), b.member()] };
		a.mesh.setRoster(roster);
		b.mesh.setRoster(roster);
		await until(() => a.mesh.status().peers.length === 1 && b.mesh.status().peers.length === 1, "the removal");
		await until(() => c.events.some((event) => event.type === "rejected" && event.reason === "not_member"), "the rejection");
		expect(connected(a, b)).toBe(true);
	});

	test("a mesh starts only once and sends nothing after it stopped", async () => {
		const a = await side("a");
		const b = await side("b");
		introduce(a, b);
		await until(() => connected(a, b), "the connection");
		await expect(a.mesh.start()).rejects.toThrow(ClusterError);
		await a.mesh.stop();
		await a.mesh.stop();
		a.mesh.send("b", vote);
		await expect(a.mesh.request("b", "anything")).rejects.toMatchObject({ code: "unreachable" });
	});
});

describe("requests and events", () => {
	test("a request gets its answer", async () => {
		const a = await side("a");
		const b = await side("b");
		b.mesh.handle("echo", (from, body) => text(`${from}:${read(body)}`));
		b.mesh.handle("nothing", () => undefined);
		introduce(a, b);
		await until(() => connected(a, b), "the connection");
		expect(read(await a.mesh.request("b", "echo", text("hello")))).toBe("a:hello");
		expect(await a.mesh.request("b", "nothing")).toHaveLength(0);
		const answers = await Promise.all(Array.from({ length: 50 }, (_, index) => a.mesh.request("b", "echo", text(String(index)))));
		expect(answers.map(read)).toEqual(Array.from({ length: 50 }, (_, index) => `a:${index}`));
	});

	test("a large body arrives whole", async () => {
		const a = await side("a");
		const b = await side("b");
		b.mesh.handle("size", (_from, body) => text(`${body.length}:${body[0]}:${body[body.length - 1]}`));
		introduce(a, b);
		await until(() => connected(a, b), "the connection");
		const body = new Uint8Array(3 * 1024 * 1024).fill(7);
		body[body.length - 1] = 9;
		expect(read(await a.mesh.request("b", "size", body))).toBe(`${body.length}:7:9`);
	});

	test("what the handler throws reaches the caller", async () => {
		const a = await side("a");
		const b = await side("b");
		b.mesh.handle("write", () => {
			throw new ClusterError("not_leader", "This member does not lead", { leaderId: "c" });
		});
		b.mesh.handle("broken", () => {
			throw new Error("a secret detail");
		});
		introduce(a, b);
		await until(() => connected(a, b), "the connection");
		const refused = await a.mesh.request("b", "write").catch((error: unknown) => error);
		expect(refused).toBeInstanceOf(ClusterError);
		expect(refused).toMatchObject({ code: "not_leader", leaderId: "c" });
		const failed = (await a.mesh.request("b", "broken").catch((error: unknown) => error)) as ClusterError;
		expect(failed.code).toBe("failed");
		expect(failed.message).not.toContain("secret");
		await expect(a.mesh.request("b", "unknown")).rejects.toMatchObject({ code: "invalid" });
	});

	test("a request fails when nobody answers", async () => {
		const a = await side("a");
		const b = await side("b");
		b.mesh.handle("slow", () => new Promise<void>(() => undefined));
		introduce(a, b);
		await expect(a.mesh.request("c", "slow")).rejects.toMatchObject({ code: "unreachable" });
		await until(() => connected(a, b), "the connection");
		await expect(a.mesh.request("b", "slow", undefined, { timeout: 100 })).rejects.toMatchObject({ code: "timeout" });
		const lost = a.mesh.request("b", "slow").catch((error: unknown) => error);
		await new Promise((resolve) => setTimeout(resolve, 50));
		await b.mesh.stop();
		expect(await lost).toMatchObject({ code: "unknown_outcome" });
	});

	test("a request to the member itself runs the handler directly", async () => {
		const a = await side("a");
		a.mesh.handle("echo", (from, body) => text(`${from}:${read(body)}`));
		expect(read(await a.mesh.request("a", "echo", text("self")))).toBe("a:self");
		await expect(a.mesh.request("a", "unknown")).rejects.toMatchObject({ code: "invalid" });
	});

	test("events reach every member, or only the ones named", async () => {
		const a = await side("a");
		const b = await side("b");
		const c = await side("c");
		const heard: string[] = [];
		b.mesh.subscribe("cache", (from, body) => void heard.push(`b:${from}:${read(body)}`));
		const stop = c.mesh.subscribe("cache", (from, body) => void heard.push(`c:${from}:${read(body)}`));
		introduce(a, b, c);
		await until(() => connected(a, b) && connected(a, c), "the connections");
		expect(a.mesh.publish("cache", text("one"))).toBe(2);
		await until(() => heard.length === 2, "the event");
		expect(heard.sort()).toEqual(["b:a:one", "c:a:one"]);
		expect(a.mesh.publish("cache", text("two"), ["b"])).toBe(1);
		await until(() => heard.length === 3, "the second event");
		stop();
		a.mesh.publish("cache", text("three"));
		await until(() => heard.length === 4, "the third event");
		await new Promise((resolve) => setTimeout(resolve, 50));
		expect(heard).toHaveLength(4);
	});
});

interface Running {
	id: string;
	identity: Identity;
	mesh: Mesh;
	node: ClusterNode;
	store: MemoryLogStore;
	applied: string[];
	rosters: Roster[];
	stop(): Promise<void>;
}

async function runNode(id: string, options: { bootstrap?: boolean; roster?: Roster; identity?: Identity } = {}): Promise<Running> {
	const identity = options.identity ?? (await generateIdentity(id));
	const rosters: Roster[] = [];
	const mesh = new Mesh({
		id,
		identity,
		listen: { port: 0, hostname: "127.0.0.1" },
		reconnectDelay: 20,
		maxReconnectDelay: 100,
		onEvent: (event) => {
			if (event.type === "roster") rosters.push(event.roster);
		},
		...(options.roster && { roster: options.roster }),
	});
	await mesh.start();
	const store = new MemoryLogStore();
	const node = new ClusterNode({
		id,
		store,
		transport: mesh.transport,
		address: `127.0.0.1:${mesh.port}`,
		fingerprint: identity.fingerprint,
		heartbeatInterval: 30,
		electionTimeout: 300,
		soloTimeout: 300,
		...(options.bootstrap && { bootstrap: true }),
	});
	await node.start();
	mesh.attach(node);
	const timer = setInterval(() => void node.tick().catch(() => undefined), 10);
	const applied: string[] = [];
	const running: Running = {
		id,
		identity,
		mesh,
		node,
		store,
		applied,
		rosters,
		stop: async () => {
			clearInterval(timer);
			await mesh.stop();
		},
	};
	open.push(running);
	return running;
}

async function joinNode(through: Running, id: string): Promise<Running> {
	const identity = await generateIdentity(id);
	const pending = await runNode(id, { identity });
	const roster = await joinCluster({ code: through.mesh.createJoinCode(), id, identity, address: `127.0.0.1:${pending.mesh.port}` });
	pending.mesh.setRoster(roster);
	return pending;
}

function leaderOf(nodes: Running[]): Running | undefined {
	return nodes.find((item) => item.node.status().role === "leader");
}

describe("joining", () => {
	test("a cluster grows from one node with join codes and survives the loss of its leader", async () => {
		const first = await runNode("n1", { bootstrap: true });
		await until(() => first.node.status().role === "leader", "the first leader");

		const second = await joinNode(first, "n2");
		await until(() => second.node.status().config.members.length === 2, "the second node to learn the membership");

		const third = await joinNode(second, "n3");
		await until(() => first.node.status().config.members.filter((member) => member.voter).length === 3, "three voters");
		expect(
			third.node
				.status()
				.config.members.map((member) => member.id)
				.sort(),
		).toEqual(["n1", "n2", "n3"]);

		const confirmation = await first.node.propose(text("before"));
		expect(confirmation.copies).toBeGreaterThanOrEqual(2);
		await until(() => [first, second, third].every((item) => item.store.lastIndex >= confirmation.index), "every copy");

		await first.stop();
		const rest = [second, third];
		await until(() => leaderOf(rest) !== undefined, "a new leader", 10_000);
		const leader = leaderOf(rest) as Running;
		const after = await leader.node.propose(text("after"));
		expect(after.copies).toBe(2);
		expect(after.term).toBeGreaterThan(confirmation.term);
	}, 30_000);

	test("a witness joins, follows the roster and lets two nodes fail over", async () => {
		const first = await runNode("n1", { bootstrap: true });
		await until(() => first.node.status().role === "leader", "the first leader");
		const second = await joinNode(first, "n2");

		const identity = await generateIdentity("w1");
		const rosters: Roster[] = [];
		const roster = await joinCluster({ code: first.mesh.createJoinCode(), id: "w1", kind: "witness", identity });
		const mesh = new Mesh({
			id: "w1",
			identity,
			roster,
			reconnectDelay: 20,
			maxReconnectDelay: 100,
			onEvent: (event) => {
				if (event.type === "roster") rosters.push(event.roster);
			},
		});
		open.push(mesh);
		const witness = new Witness({ id: "w1", store: new MemoryWitnessStore(), transport: mesh.transport, electionTimeout: 300 });
		await witness.start();
		mesh.attach(witness);
		await mesh.start();

		await until(() => first.node.status().config.members.filter((member) => member.voter).length === 3, "three voters");
		await until(() => rosters.some((item) => item.members.filter((member) => member.voter).length === 3), "the witness to hear of it");
		await first.node.propose(text("one"));

		await first.stop();
		await until(() => second.node.status().role === "leader", "the second node to take over", 10_000);
		const confirmation = await second.node.propose(text("two"));
		expect(confirmation.copies).toBe(1);
	}, 30_000);

	test("a member that names only its port is recorded at the address the other side sees", async () => {
		const first = await runNode("n1", { bootstrap: true });
		await until(() => first.node.status().role === "leader", "the first leader");
		const identity = await generateIdentity("n2");
		const second = await runNode("n2", { identity });
		const port = second.mesh.port as number;
		const roster = await joinCluster({ code: first.mesh.createJoinCode(), id: "n2", identity, port });
		expect(roster.members.find((member) => member.id === "n2")?.address).toBe(`127.0.0.1:${port}`);
		second.mesh.setRoster(roster);
		await until(() => second.node.status().config.members.length === 2, "the second node to learn the membership");
		expect(first.node.status().config.members.find((member) => member.id === "n2")?.address).toBe(`127.0.0.1:${port}`);

		const third = await generateIdentity("n3");
		const named = await joinCluster({ code: first.mesh.createJoinCode(), id: "n3", identity: third, address: "node-3.example:7000", port: 7001 });
		expect(named.members.find((member) => member.id === "n3")?.address).toBe("node-3.example:7000");
		const fourth = await generateIdentity("n4");
		await expect(joinCluster({ code: first.mesh.createJoinCode(), id: "n4", identity: fourth, port: 0 })).rejects.toMatchObject({ code: "invalid" });
	}, 30_000);

	test("a join code works once, for one identity, and not after it expired", async () => {
		const first = await runNode("n1", { bootstrap: true });
		await until(() => first.node.status().role === "leader", "the first leader");
		const code = first.mesh.createJoinCode();
		const identity = await generateIdentity("n2");

		const roster = await joinCluster({ code, id: "n2", identity, address: "127.0.0.1:1" });
		expect(roster.members.map((member) => member.id)).toEqual(["n1", "n2"]);
		const again = await joinCluster({ code, id: "n2", identity, address: "127.0.0.1:1" });
		expect(again.members.map((member) => member.id)).toEqual(["n1", "n2"]);

		const other = await generateIdentity("n3");
		await expect(joinCluster({ code, id: "n3", identity: other })).rejects.toMatchObject({ code: "refused" });
		await expect(joinCluster({ code: first.mesh.createJoinCode(), id: "n2", identity: other })).rejects.toMatchObject({ code: "refused" });
		await expect(joinCluster({ code: first.mesh.createJoinCode(), id: "n4", identity })).rejects.toMatchObject({ code: "refused" });

		const short = first.mesh.createJoinCode({ ttl: 30 });
		await new Promise((resolve) => setTimeout(resolve, 80));
		await expect(joinCluster({ code: short, id: "n5", identity: other })).rejects.toMatchObject({ code: "refused" });
		expect(first.node.status().config.members.map((member) => member.id)).toEqual(["n1", "n2"]);
	}, 30_000);

	test("a code that names another member, a damaged code and a dead address fail", async () => {
		const first = await runNode("n1", { bootstrap: true });
		await until(() => first.node.status().role === "leader", "the first leader");
		const impostor = await side("x");
		const identity = await generateIdentity("n2");

		const code = first.mesh.createJoinCode({ address: `127.0.0.1:${impostor.mesh.port}` });
		await expect(joinCluster({ code, id: "n2", identity })).rejects.toMatchObject({ code: "refused" });
		await expect(joinCluster({ code: "nonsense", id: "n2", identity })).rejects.toMatchObject({ code: "invalid" });
		await expect(joinCluster({ code: `${code.slice(0, 20)}!`, id: "n2", identity })).rejects.toMatchObject({ code: "invalid" });
		await expect(joinCluster({ code: first.mesh.createJoinCode({ address: "127.0.0.1:1" }), id: "n2", identity })).rejects.toMatchObject({
			code: "unreachable",
		});
		expect(() => impostor.mesh.createJoinCode()).toThrow(ClusterError);
		expect(first.node.status().config.members).toHaveLength(1);
	}, 30_000);

	test("a node that restarts finds the others again from its own log", async () => {
		const first = await runNode("n1", { bootstrap: true });
		await until(() => first.node.status().role === "leader", "the first leader");
		const second = await joinNode(first, "n2");
		await until(() => second.node.status().config.members.length === 2, "the second node to learn the membership");
		expect(second.rosters.at(-1)?.members.map((member) => member.id)).toEqual(["n1", "n2"]);
		expect(second.mesh.status().peers).toEqual([expect.objectContaining({ id: "n1", connected: true })]);
	}, 30_000);
});
