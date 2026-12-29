import { afterEach, describe, expect, test, setDefaultTimeout } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ClusterError, ClusterNode } from "../src/cluster.ts";
import type { ClusterEvent, ClusterStatus } from "../src/cluster.ts";
import { loadIdentity } from "../src/files.ts";
import { LeaderCalls, LeaderJobs, RequestForwarder, isWriteRequest } from "../src/leader.ts";
import type { ForwardInfo, LeaderNode, LeaderTransport } from "../src/leader.ts";
import { Mesh, joinCluster } from "../src/mesh.ts";
import { SqliteLogStore } from "../src/sqlite.ts";

interface Server {
	id: string;
	folder: string;
	app: Database;
	store: SqliteLogStore;
	mesh: Mesh;
	node: ClusterNode;
	calls: LeaderCalls;
	forwarder: RequestForwarder;
	seen: Array<{ request: Request; info: ForwardInfo; body: string }>;
	stop(): Promise<void>;
}

setDefaultTimeout(30_000);

const servers: Server[] = [];
const folders: string[] = [];
const encoder = new TextEncoder();
const decoder = new TextDecoder();

afterEach(async () => {
	for (const server of servers.splice(0)) await server.stop();
	for (const folder of folders.splice(0)) rmSync(folder, { recursive: true, force: true });
});

async function until(check: () => boolean | Promise<boolean>, what: string, timeout = 10_000): Promise<void> {
	const deadline = Date.now() + timeout;
	while (!(await check())) {
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await new Promise((resolve) => setTimeout(resolve, 10));
	}
}

async function server(id: string, through?: Server, timeout = 5000): Promise<Server> {
	const folder = mkdtempSync(join(tmpdir(), "cluster-leader-"));
	folders.push(folder);
	const path = join(folder, "app.db");
	const app = new Database(path);
	app.exec("PRAGMA journal_mode = WAL");
	app.exec("PRAGMA busy_timeout = 5000");
	app.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL, writer TEXT NOT NULL)");
	const database = new Database(path);
	const store = new SqliteLogStore({ database, synchronous: "normal" });
	const identity = await loadIdentity(join(folder, "identity.json"), id);
	const mesh = new Mesh({ id, identity, listen: { port: 0, hostname: "127.0.0.1" }, reconnectDelay: 20, maxReconnectDelay: 100 });
	await mesh.start();
	const address = `127.0.0.1:${mesh.port}`;
	if (through) mesh.setRoster(await joinCluster({ code: through.mesh.createJoinCode(), id, identity, address }));
	const node = new ClusterNode({
		id,
		store,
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
	const calls = new LeaderCalls({ node, mesh, timeout });
	const insert = app.prepare("INSERT INTO notes (body, writer) VALUES (?, ?)");
	calls.handle("note", async (body, from) => {
		await store.write(node, () => {
			insert.run(decoder.decode(body), from);
		});
		return encoder.encode(`written by ${id} for ${from}`);
	});
	calls.handle("fail", () => {
		throw new ClusterError("refused", "No");
	});
	calls.handle("crash", () => {
		throw new Error("secret detail");
	});
	const seen: Server["seen"] = [];
	const forwarder = new RequestForwarder({
		calls,
		maxBodyBytes: 1000,
		handler: async (request, info) => {
			const body = await request.clone().text();
			seen.push({ request, info, body });
			const url = new URL(request.url);
			if (url.pathname === "/note") {
				await store.write(node, () => {
					insert.run(body, info.from);
				});
				const headers = new Headers({ "Content-Type": "application/json", "X-Handled-By": id });
				headers.append("Set-Cookie", "a=1; Path=/");
				headers.append("Set-Cookie", "b=2; Path=/");
				return new Response(JSON.stringify({ ok: true, by: id }), { status: 201, headers });
			}
			if (url.pathname === "/empty") return new Response(null, { status: 204 });
			if (url.pathname === "/big") return new Response("x".repeat(2000));
			return new Response("not found", { status: 404 });
		},
	});
	let stopped = false;
	const made: Server = {
		id,
		folder,
		app,
		store,
		mesh,
		node,
		calls,
		forwarder,
		seen,
		stop: async () => {
			if (stopped) return;
			stopped = true;
			clearInterval(timer);
			await mesh.stop();
			store.close();
			database.close();
			app.close();
		},
	};
	servers.push(made);
	return made;
}

async function trio(timeout?: number): Promise<[Server, Server, Server]> {
	const first = await server("l1", undefined, timeout);
	await until(() => first.node.status().role === "leader", "the first leader");
	const second = await server("l2", first, timeout);
	const third = await server("l3", first, timeout);
	await until(() => first.node.status().config.members.filter((member) => member.voter).length === 3, "three voters");
	await until(() => second.node.status().leaderId === first.id && third.node.status().leaderId === first.id, "followers that know the leader");
	return [first, second, third];
}

async function gone(left: Server, ...rest: Server[]): Promise<void> {
	await left.stop();
	await until(() => rest.every((item) => item.mesh.status().peers.every((peer) => peer.id !== left.id || !peer.connected)), `${left.id} to be gone`);
}

function notes(item: Server): string[] {
	return (item.app.prepare("SELECT body, writer FROM notes ORDER BY id").all() as Array<{ body: string; writer: string }>).map(
		(row) => `${row.body}/${row.writer}`,
	);
}

function fakeNode(start: Partial<ClusterStatus> = {}): LeaderNode & { set(change: Partial<ClusterStatus>): void; emit(event: ClusterEvent): void } {
	let status = {
		id: "f1",
		role: "follower",
		term: 1,
		leaderId: null,
		lastIndex: 0,
		commitIndex: 0,
		snapshotIndex: 0,
		leaseValid: false,
		degraded: false,
		config: { generation: 0, members: [] },
		configIndex: 0,
		members: [],
		...start,
	} as ClusterStatus;
	const listeners = new Set<(event: ClusterEvent) => void>();
	return {
		id: "f1",
		status: () => status,
		subscribe: (listener) => {
			listeners.add(listener);
			return () => listeners.delete(listener);
		},
		set: (change) => {
			status = { ...status, ...change };
		},
		emit: (event) => {
			for (const listener of listeners) listener(event);
		},
	};
}

describe("calls to the leader", () => {
	test("a call from any member runs on the leader, and the caller sees the write at once", async () => {
		const [first, second, third] = await trio();
		const led = new Set([first.id]);
		for (const item of [first, second, third]) {
			item.node.subscribe((event) => {
				if (event.type === "role" && event.role === "leader") led.add(item.id);
			});
		}
		for (let round = 0; round < 20; round += 1) {
			const caller = [second, third, first][round % 3] as Server;
			const answer = decoder.decode(await caller.calls.call("note", encoder.encode(`note ${round}`)));
			const writer = answer.slice("written by ".length, answer.indexOf(" for "));
			expect(answer).toBe(`written by ${writer} for ${caller.id}`);
			expect([...led]).toContain(writer);
			expect(notes(caller)).toHaveLength(round + 1);
			expect(notes(caller)[round]).toBe(`note ${round}/${caller.id}`);
		}
		await until(() => notes(second).length === 20 && notes(third).length === 20, "every note everywhere");
		expect(notes(second)).toEqual(notes(first));
	});

	test("a call waits for a new leader when the old one is gone", async () => {
		const [first, second, third] = await trio();
		await gone(first, second, third);
		const answer = decoder.decode(await second.calls.call("note", encoder.encode("after the failover")));
		expect(["written by l2 for l2", "written by l3 for l2"]).toContain(answer);
		await until(() => notes(third).includes("after the failover/l2"), "the note on the other node");
	});

	test("a call fails with a timeout when no leader turns up", async () => {
		const first = await server("l1", undefined, 600);
		await until(() => first.node.status().role === "leader", "the first leader");
		const second = await server("l2", first, 600);
		await until(() => second.node.status().leaderId === first.id, "a follower that knows the leader");
		await gone(first, second);
		const started = Date.now();
		await expect(second.calls.call("note", encoder.encode("lost"))).rejects.toMatchObject({ code: "timeout" });
		expect(Date.now() - started).toBeGreaterThanOrEqual(550);
		expect(Date.now() - started).toBeLessThan(3000);
	});

	test("what a handler throws reaches the caller and the call is not tried again", async () => {
		const [first, second] = await trio();
		let runs = 0;
		first.calls.handle("count", () => {
			runs += 1;
			throw new ClusterError("refused", "Not this time");
		});
		await expect(second.calls.call("count")).rejects.toMatchObject({ code: "refused", message: "Not this time" });
		expect(runs).toBe(1);
		await expect(first.calls.call("fail")).rejects.toMatchObject({ code: "refused" });
		const crash = await second.calls.call("crash").catch((error: unknown) => error);
		expect(crash).toBeInstanceOf(ClusterError);
		expect((crash as ClusterError).code).toBe("failed");
		expect((crash as ClusterError).message).not.toContain("secret");
		await expect(second.calls.call("nothing")).rejects.toMatchObject({ code: "invalid" });
		await expect(second.calls.call("")).rejects.toMatchObject({ code: "invalid" });
		expect(() => second.calls.handle("x".repeat(256), () => undefined)).toThrow(ClusterError);
	});

	test("a member that does not lead turns a call down", async () => {
		const [first, second, third] = await trio();
		const packed = new Uint8Array([4, ...encoder.encode("note"), ...encoder.encode("direct")]);
		await expect(first.mesh.request(second.id, "cluster:call", packed)).rejects.toMatchObject({ code: "not_leader", leaderId: first.id });
		await expect(third.mesh.request(first.id, "cluster:call", new Uint8Array([9, 1]))).rejects.toMatchObject({ code: "invalid" });
		await expect(third.mesh.request(first.id, "cluster:call", new Uint8Array(0))).rejects.toMatchObject({ code: "invalid" });
		expect(notes(first)).toEqual([]);
	});

	test("members that point at each other do not make a call spin", async () => {
		const node = fakeNode({ leaderId: "b" });
		let requests = 0;
		const mesh: LeaderTransport = {
			handle: () => undefined,
			request: async (to) => {
				requests += 1;
				throw new ClusterError("not_leader", "Not me", { leaderId: to === "b" ? "c" : "b" });
			},
		};
		const calls = new LeaderCalls({ node, mesh, timeout: 300, retryDelay: 50 });
		await expect(calls.call("anything")).rejects.toMatchObject({ code: "timeout" });
		expect(requests).toBeGreaterThan(3);
		expect(requests).toBeLessThan(40);
	});

	test("a call follows the hint to the real leader and waits until it has caught up", async () => {
		const node = fakeNode({ leaderId: "b" });
		const asked: string[] = [];
		const mesh: LeaderTransport = {
			handle: () => undefined,
			request: async (to) => {
				asked.push(to);
				if (to === "b") throw new ClusterError("not_leader", "Not me", { leaderId: "c" });
				const answer = new Uint8Array(8 + 2);
				new DataView(answer.buffer).setFloat64(0, 7);
				answer.set(encoder.encode("ok"), 8);
				return answer;
			},
		};
		const calls = new LeaderCalls({ node, mesh, catchUpTimeout: 5000 });
		let done = false;
		const call = calls.call("anything").then((answer) => {
			done = true;
			return decoder.decode(answer);
		});
		await new Promise((resolve) => setTimeout(resolve, 80));
		expect(asked).toEqual(["b", "c"]);
		expect(done).toBe(false);
		node.set({ commitIndex: 7 });
		node.emit({ type: "commit", index: 7 });
		expect(await call).toBe("ok");
		expect(await calls.reached(7)).toBe(true);
		expect(await calls.reached(8, 30)).toBe(false);
		const quick = new LeaderCalls({ node, mesh, catchUpTimeout: 40 });
		node.set({ commitIndex: 0 });
		expect(decoder.decode(await quick.call("anything"))).toBe("ok");
		expect(decoder.decode(await calls.call("anything", new Uint8Array(0), { catchUp: false }))).toBe("ok");
	});
});

describe("forwarded requests", () => {
	test("only reading methods count as reads", () => {
		for (const method of ["GET", "HEAD", "OPTIONS"]) expect(isWriteRequest(new Request("http://x/", { method }))).toBe(false);
		for (const method of ["POST", "PUT", "PATCH", "DELETE"]) expect(isWriteRequest(new Request("http://x/", { method }))).toBe(true);
	});

	test("a follower hands a request to the leader and passes the answer on", async () => {
		const [first, second] = await trio();
		const request = new Request("https://mail.example.com/note?x=1", {
			method: "POST",
			headers: { "Content-Type": "text/plain", Authorization: "Bearer token", Cookie: "session=abc" },
			body: "from the follower",
		});
		const response = await second.forwarder.forward(request, { client: "203.0.113.9" });
		expect(response.status).toBe(201);
		expect(await response.json()).toEqual({ ok: true, by: "l1" });
		expect(response.headers.get("x-handled-by")).toBe("l1");
		expect(response.headers.getSetCookie()).toEqual(["a=1; Path=/", "b=2; Path=/"]);
		expect(second.seen).toHaveLength(0);
		expect(first.seen).toHaveLength(1);
		const got = first.seen[0]!;
		expect(got.request.method).toBe("POST");
		expect(got.request.url).toBe("https://mail.example.com/note?x=1");
		expect(got.request.headers.get("authorization")).toBe("Bearer token");
		expect(got.request.headers.get("cookie")).toBe("session=abc");
		expect(got.body).toBe("from the follower");
		expect(got.info).toEqual({ from: "l2", client: "203.0.113.9" });
		expect(notes(second)).toEqual(["from the follower/l2"]);
	});

	test("the leader answers its own requests without a detour", async () => {
		const [first] = await trio();
		const response = await first.forwarder.forward(new Request("http://x/note", { method: "POST", body: "local" }));
		expect(response.status).toBe(201);
		expect(first.seen[0]!.info).toEqual({ from: "l1", client: null });
		expect(notes(first)).toEqual(["local/l1"]);
	});

	test("answers without a body, unknown paths and large bodies come through as they should", async () => {
		const [first, second] = await trio();
		const empty = await second.forwarder.forward(new Request("http://x/empty", { method: "DELETE" }));
		expect(empty.status).toBe(204);
		expect(await empty.text()).toBe("");
		const missing = await second.forwarder.forward(new Request("http://x/nothing", { method: "POST", body: "{}" }));
		expect(missing.status).toBe(404);
		expect(await missing.text()).toBe("not found");
		const large = await second.forwarder.forward(new Request("http://x/note", { method: "POST", body: "y".repeat(1001) }));
		expect(large.status).toBe(413);
		const answer = await second.forwarder.forward(new Request("http://x/big", { method: "POST", body: "small" }));
		expect(answer.status).toBe(502);
		expect(first.seen.map((item) => new URL(item.request.url).pathname)).toEqual(["/empty", "/nothing", "/big"]);
	});

	test("a request gets a 503 when there is no leader to take it", async () => {
		const first = await server("l1", undefined, 400);
		await until(() => first.node.status().role === "leader", "the first leader");
		const second = await server("l2", first, 400);
		await until(() => second.node.status().leaderId === first.id, "a follower that knows the leader");
		const pending = second.forwarder.forward(new Request("http://x/note", { method: "POST", body: "cut off" }));
		await first.stop();
		const cut = await pending;
		expect([201, 504]).toContain(cut.status);
		await gone(first, second);
		const response = await second.forwarder.forward(new Request("http://x/note", { method: "POST", body: "lost" }));
		expect(response.status).toBe(503);
		expect(response.headers.get("retry-after")).toBe("1");
		expect(notes(second)).not.toContain("lost/l2");
	});

	test("a forwarded request that is not well formed is refused", async () => {
		const [first, second] = await trio();
		const send = (head: unknown): Promise<Uint8Array> => {
			const text = encoder.encode(JSON.stringify(head));
			const body = new Uint8Array(4 + text.length);
			new DataView(body.buffer).setUint32(0, text.length);
			body.set(text, 4);
			const label = encoder.encode("cluster:http");
			return second.mesh.request(first.id, "cluster:call", new Uint8Array([label.length, ...label, ...body]));
		};
		for (const head of [
			{},
			{ m: "POST", u: 5, h: [], c: null },
			{ m: "POST", u: "http://x/", h: [["a"]], c: null },
			{ m: "POST", u: "http://x/", h: [], c: 7 },
			[],
		]) {
			await expect(send(head)).rejects.toMatchObject({ code: "invalid" });
		}
		expect(first.seen).toHaveLength(0);
	});
});

describe("jobs on the leader", () => {
	const wait = (milliseconds: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, milliseconds));

	test("a job runs only while the node leads and its lease holds", async () => {
		const node = fakeNode();
		const jobs = new LeaderJobs({ node, checkInterval: 5 });
		let runs = 0;
		jobs.every("tick", 10, () => {
			runs += 1;
		});
		jobs.start();
		await wait(50);
		expect(runs).toBe(0);
		expect(jobs.leading).toBe(false);
		node.set({ role: "leader", leaseValid: false });
		await wait(50);
		expect(runs).toBe(0);
		node.set({ leaseValid: true });
		await wait(80);
		expect(jobs.leading).toBe(true);
		const reached = runs;
		expect(reached).toBeGreaterThan(2);
		node.set({ leaseValid: false });
		await wait(30);
		const stopped = runs;
		await wait(60);
		expect(runs).toBe(stopped);
		node.set({ leaseValid: true });
		await wait(60);
		expect(runs).toBeGreaterThan(stopped);
		await jobs.stop();
		const end = runs;
		await wait(40);
		expect(runs).toBe(end);
	});

	test("runs of one job never overlap, also across a change of leader", async () => {
		const node = fakeNode({ role: "leader", leaseValid: true });
		const jobs = new LeaderJobs({ node, checkInterval: 5 });
		let active = 0;
		let most = 0;
		let runs = 0;
		jobs.every("slow", 0, async () => {
			active += 1;
			most = Math.max(most, active);
			runs += 1;
			await wait(30);
			active -= 1;
		});
		jobs.start();
		await wait(45);
		node.set({ leaseValid: false });
		node.emit({ type: "role", role: "follower", term: 2 });
		node.set({ leaseValid: true });
		node.emit({ type: "role", role: "leader", term: 3 });
		await wait(120);
		await jobs.stop();
		expect(most).toBe(1);
		expect(runs).toBeGreaterThan(2);
		expect(active).toBe(0);
	});

	test("the signal is aborted when the node stops leading, and a long job starts again when it leads again", async () => {
		const node = fakeNode({ role: "leader", leaseValid: true });
		const jobs = new LeaderJobs({ node, checkInterval: 5 });
		const starts: number[] = [];
		const ends: number[] = [];
		jobs.whileLeading("service", async (signal) => {
			starts.push(Date.now());
			await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve()));
			ends.push(Date.now());
		});
		jobs.start();
		await wait(30);
		expect(starts).toHaveLength(1);
		expect(ends).toHaveLength(0);
		node.set({ role: "follower" });
		node.emit({ type: "role", role: "follower", term: 2 });
		await wait(10);
		expect(ends).toHaveLength(1);
		node.set({ role: "leader" });
		await wait(30);
		expect(starts).toHaveLength(2);
		await jobs.stop();
		expect(ends).toHaveLength(2);
	});

	test("errors are reported and the job goes on, and a job can wait for its first run", async () => {
		const node = fakeNode({ role: "leader", leaseValid: true });
		const errors: string[] = [];
		const jobs = new LeaderJobs({ node, checkInterval: 5, onError: (error, name) => errors.push(`${name}: ${(error as Error).message}`) });
		let failing = 0;
		let late = 0;
		jobs.start();
		jobs.every("failing", 10, () => {
			failing += 1;
			throw new Error("broken");
		});
		jobs.every(
			"late",
			60,
			() => {
				late += 1;
			},
			{ immediate: false },
		);
		await wait(40);
		expect(failing).toBeGreaterThan(1);
		expect(errors[0]).toBe("failing: broken");
		expect(late).toBe(0);
		await wait(60);
		expect(late).toBe(1);
		await jobs.stop();
		expect(() => jobs.every("bad", -1, () => undefined)).toThrow(ClusterError);
		expect(() => new LeaderJobs({ node, checkInterval: 0 })).toThrow(ClusterError);
	});

	test("in a real cluster a job moves to the new leader", async () => {
		const [first, second, third] = await trio();
		const ran: string[] = [];
		const all = [first, second, third].map((item) => {
			const jobs = new LeaderJobs({ node: item.node, checkInterval: 10 });
			jobs.every("mark", 20, () => {
				ran.push(item.id);
			});
			jobs.start();
			return jobs;
		});
		await until(() => ran.length >= 3, "the job on the first leader");
		expect(new Set(ran)).toEqual(new Set(["l1"]));
		await all[0]!.stop();
		await first.stop();
		const before = ran.length;
		await until(() => ran.length > before + 2, "the job on the new leader");
		const later = new Set(ran.slice(before));
		expect(later.size).toBe(1);
		expect(later.has("l1")).toBe(false);
		await Promise.all(all.map((jobs) => jobs.stop()));
	});
});
