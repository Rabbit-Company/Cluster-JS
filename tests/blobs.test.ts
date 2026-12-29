import { afterEach, describe, expect, test, setDefaultTimeout } from "bun:test";
import { Database } from "bun:sqlite";
import { createHash, randomBytes } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { ClusterBlobs, isBlobKey, releaseBlobs } from "../src/blobs.ts";
import type { BlobIndex, ClusterBlobsOptions } from "../src/blobs.ts";
import { ClusterError, ClusterNode, MemoryWitnessStore, Witness } from "../src/cluster.ts";
import type { ClusterConfig } from "../src/cluster.ts";
import { loadIdentity } from "../src/files.ts";
import { Mesh, joinCluster } from "../src/mesh.ts";
import { SqliteLogStore, removeSqliteLog } from "../src/sqlite.ts";

interface Server {
	id: string;
	folder: string;
	root: string;
	store: SqliteLogStore;
	mesh: Mesh;
	node: ClusterNode;
	blobs: ClusterBlobs;
	errors: unknown[];
	stop(): Promise<void>;
}

interface Setup {
	through?: Server;
	folder?: string;
	port?: number;
	blobs?: Partial<ClusterBlobsOptions>;
	index?: (index: BlobIndex) => BlobIndex;
	node?: Partial<ConstructorParameters<typeof ClusterNode>[0]>;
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

function emptyFolder(): string {
	const folder = mkdtempSync(join(tmpdir(), "cluster-blobs-"));
	folders.push(folder);
	return folder;
}

function plant(root: string, key: string, content: string | Uint8Array): void {
	const path = join(root, ...key.split("/"));
	mkdirSync(dirname(path), { recursive: true });
	writeFileSync(path, content);
}

function onDisk(server: Server, key: string): string | null {
	const path = join(server.root, ...key.split("/"));
	return existsSync(path) && statSync(path).isFile() ? readFileSync(path, "utf8") : null;
}

function incoming(server: Server): string[] {
	const folder = join(server.root, ".cluster", "incoming");
	return existsSync(folder) ? readdirSync(folder) : [];
}

function text(data: Uint8Array | null): string | null {
	return data ? decoder.decode(data) : null;
}

async function server(id: string, setup: Setup = {}): Promise<Server> {
	const folder = setup.folder ?? emptyFolder();
	const root = join(folder, "blobs");
	const database = new Database(join(folder, "app.db"));
	const store = new SqliteLogStore({ database, synchronous: "normal", blobs: true });
	const identity = await loadIdentity(join(folder, "identity.json"), id);
	const mesh = new Mesh({ id, identity, listen: { port: setup.port ?? 0, hostname: "127.0.0.1" }, reconnectDelay: 20, maxReconnectDelay: 100 });
	await mesh.start();
	const address = `127.0.0.1:${mesh.port}`;
	if (setup.through) mesh.setRoster(await joinCluster({ code: setup.through.mesh.createJoinCode(), id, identity, address }));
	const node = new ClusterNode({
		id,
		store,
		transport: mesh.transport,
		address,
		fingerprint: identity.fingerprint,
		heartbeatInterval: 30,
		electionTimeout: 300,
		soloTimeout: 300,
		bootstrap: !setup.through && !setup.port,
		...setup.node,
	});
	await node.start();
	mesh.attach(node);
	const timer = setInterval(() => void node.tick().catch(() => undefined), 10);
	const errors: unknown[] = [];
	const blobs = new ClusterBlobs({
		directory: root,
		node,
		mesh,
		index: setup.index ? setup.index(store.blobs) : store.blobs,
		timeout: 3000,
		sync: false,
		onError: (error) => errors.push(error),
		...setup.blobs,
	});
	await blobs.start();
	let stopped = false;
	const made: Server = {
		id,
		folder,
		root,
		store,
		mesh,
		node,
		blobs,
		errors,
		stop: async () => {
			if (stopped) return;
			stopped = true;
			await blobs.stop();
			clearInterval(timer);
			await node.stop();
			await mesh.stop();
			store.close();
			database.close();
		},
	};
	servers.push(made);
	return made;
}

async function restart(old: Server, setup: Setup = {}): Promise<Server> {
	const port = old.mesh.port as number;
	await old.stop();
	return await server(old.id, { ...setup, folder: old.folder, port });
}

async function trio(setup: Setup = {}): Promise<[Server, Server, Server]> {
	const first = await server("b1", setup);
	await until(() => first.node.status().role === "leader", "the first leader");
	const second = await server("b2", { ...setup, through: first });
	const third = await server("b3", { ...setup, through: first });
	await until(() => first.node.status().config.members.filter((member) => member.voter).length === 3, "three voters");
	await until(() => first.node.copiesNeeded === 2, "a second copy to be needed");
	return [first, second, third];
}

function leaderOf(...list: Server[]): Server {
	return list.find((item) => item.node.status().role === "leader") as Server;
}

describe("keys", () => {
	test("only plain names divided by slashes can name a file", () => {
		for (const key of ["a", "a/b.txt", "vault/u-1/a-2/mail/o-3.json", "A_b-c.9", "x".repeat(128)]) expect(isBlobKey(key)).toBe(true);
		for (const key of [
			"",
			"/a",
			"a/",
			"a//b",
			"../a",
			"a/../b",
			".hidden",
			"a/.b",
			"a b",
			"a\\b",
			"a\u0000",
			"x".repeat(129),
			`${"ab/".repeat(171)}a`,
			5,
			null,
		]) {
			expect(isBlobKey(key)).toBe(false);
		}
	});

	test("a key that cannot name a file is refused everywhere", async () => {
		const only = await server("b1");
		await until(() => only.node.status().role === "leader", "the leader");
		for (const key of ["../outside", ".cluster/adopted", "a//b", ""]) {
			await expect(only.blobs.put(key, encoder.encode("x"))).rejects.toMatchObject({ code: "invalid" });
			await expect(only.blobs.get(key)).rejects.toMatchObject({ code: "invalid" });
			await expect(only.blobs.exists(key)).rejects.toMatchObject({ code: "invalid" });
			await expect(only.blobs.delete(key)).rejects.toMatchObject({ code: "invalid" });
		}
		expect(existsSync(join(only.folder, "outside"))).toBe(false);
	});

	test("a key that collides with a folder or a file is refused", async () => {
		const only = await server("b1");
		await until(() => only.node.status().role === "leader", "the leader");
		await only.blobs.put("a/b", encoder.encode("x"));
		await expect(only.blobs.put("a", encoder.encode("y"))).rejects.toMatchObject({ code: "invalid" });
		await expect(only.blobs.put("a/b/c", encoder.encode("z"))).rejects.toMatchObject({ code: "invalid" });
		expect(text(await only.blobs.get("a/b"))).toBe("x");
	});
});

describe("files in a cluster", () => {
	test("a file written on the leader reaches every node", async () => {
		const [first, second, third] = await trio();
		await first.blobs.put("mail/one.eml", encoder.encode("hello"));
		expect(onDisk(first, "mail/one.eml")).toBe("hello");
		expect(text(await first.blobs.get("mail/one.eml"))).toBe("hello");
		expect(await first.blobs.exists("mail/one.eml")).toBe(true);
		await until(() => onDisk(second, "mail/one.eml") === "hello" && onDisk(third, "mail/one.eml") === "hello", "the file on every node");
		expect(text(await second.blobs.get("mail/one.eml"))).toBe("hello");
		expect(await third.blobs.exists("mail/one.eml")).toBe(true);
		expect(await second.blobs.get("mail/none.eml")).toBeNull();
		expect(await second.blobs.exists("mail/none.eml")).toBe(false);
		await until(async () => (await second.blobs.status()).queued === 0 && (await third.blobs.status()).queued === 0, "empty lists");
		expect([...first.errors, ...second.errors, ...third.errors]).toEqual([]);
	});

	test("a write resolves only once a second node holds the content", async () => {
		const first = await server("b1");
		await until(() => first.node.status().role === "leader", "the first leader");
		const second = await server("b2", { through: first });
		await until(() => first.node.copiesNeeded === 2, "a second copy to be needed");
		for (let round = 0; round < 20; round += 1) {
			const key = `safe/${round}.bin`;
			await first.blobs.put(key, encoder.encode(`content ${round}`));
			expect(onDisk(second, key) !== null || incoming(second).some((name) => !name.endsWith(".part"))).toBe(true);
			expect(text(await second.blobs.get(key))).toBe(`content ${round}`);
		}
	});

	test("a follower refuses writes and names the leader", async () => {
		const [first, second] = await trio();
		await expect(second.blobs.put("a.txt", encoder.encode("x"))).rejects.toMatchObject({ code: "not_leader", leaderId: first.id });
		await expect(second.blobs.delete("a.txt")).rejects.toMatchObject({ code: "not_leader", leaderId: first.id });
		await expect(second.store.blobs.set([{ key: "a.txt", size: 1, hash: new Uint8Array(32) }])).rejects.toMatchObject({ code: "not_leader" });
		expect(incoming(second)).toEqual([]);
	});

	test("a removed file disappears from every node", async () => {
		const [first, second, third] = await trio();
		await first.blobs.put("gone/a.txt", encoder.encode("a"));
		await first.blobs.put("kept/b.txt", encoder.encode("b"));
		await until(() => onDisk(second, "gone/a.txt") === "a" && onDisk(third, "gone/a.txt") === "a", "the file on every node");
		await first.blobs.delete("gone/a.txt");
		expect(onDisk(first, "gone/a.txt")).toBeNull();
		expect(await first.blobs.get("gone/a.txt")).toBeNull();
		await until(() => onDisk(second, "gone/a.txt") === null && onDisk(third, "gone/a.txt") === null, "the file to go everywhere");
		expect(await second.blobs.exists("gone/a.txt")).toBe(false);
		expect(onDisk(second, "kept/b.txt")).toBe("b");
		await first.blobs.delete("gone/a.txt");
		await first.blobs.delete("never/there.txt");
	});

	test("a replaced file changes on every node, also when the size stays the same", async () => {
		const [first, second, third] = await trio();
		await first.blobs.put("doc.txt", encoder.encode("version 1"));
		await until(() => onDisk(second, "doc.txt") === "version 1" && onDisk(third, "doc.txt") === "version 1", "the first version");
		await first.blobs.put("doc.txt", encoder.encode("version 2"));
		expect(text(await first.blobs.get("doc.txt"))).toBe("version 2");
		await until(() => onDisk(second, "doc.txt") === "version 2" && onDisk(third, "doc.txt") === "version 2", "the second version");
		await first.blobs.put("doc.txt", encoder.encode("a much longer third version"));
		await until(() => onDisk(third, "doc.txt") === "a much longer third version", "the third version");
		expect(text(await second.blobs.get("doc.txt"))).toBe("a much longer third version");
	});

	test("a large file travels in pieces and an empty one needs none", async () => {
		const [first, second, third] = await trio({ blobs: { pieceBytes: 1000 } });
		const big = new Uint8Array(randomBytes(300_123));
		const writer = await first.blobs.writer("big/file.bin");
		for (let offset = 0; offset < big.length; offset += 7000) await writer.write(big.subarray(offset, offset + 7000));
		await writer.commit();
		await first.blobs.put("big/empty.bin", new Uint8Array(0));
		const digest = createHash("sha256").update(big).digest("hex");
		for (const item of [second, third]) {
			await until(() => existsSync(join(item.root, "big", "file.bin")) && existsSync(join(item.root, "big", "empty.bin")), "both files");
			expect(
				createHash("sha256")
					.update(readFileSync(join(item.root, "big", "file.bin")))
					.digest("hex"),
			).toBe(digest);
			expect((await item.blobs.get("big/empty.bin"))?.byteLength).toBe(0);
		}
		await expect(writer.write(big)).rejects.toMatchObject({ code: "invalid" });
		await expect(writer.commit()).rejects.toMatchObject({ code: "invalid" });
	});

	test("a writer that is dropped leaves nothing behind", async () => {
		const [first, second] = await trio();
		const writer = await first.blobs.writer("draft.txt");
		await writer.write(encoder.encode("half"));
		await writer.abort();
		await writer.abort();
		expect(incoming(first)).toEqual([]);
		expect(await first.blobs.exists("draft.txt")).toBe(false);
		expect(incoming(second)).toEqual([]);
	});

	test("a node reads a file it does not hold yet by fetching it", async () => {
		const [first, second] = await trio();
		await first.blobs.put("lost.txt", encoder.encode("still here"));
		await until(() => onDisk(second, "lost.txt") === "still here", "the file on the second node");
		await until(async () => (await second.blobs.status()).queued === 0, "an empty list");
		rmSync(join(second.root, "lost.txt"));
		expect(text(await second.blobs.get("lost.txt"))).toBe("still here");
		await until(() => onDisk(second, "lost.txt") === "still here", "the file to be back");
	});

	test("a node that was away fetches what it missed and removes what was deleted", async () => {
		const [first, second, third] = await trio();
		await first.blobs.put("a.txt", encoder.encode("a"));
		await first.blobs.put("b.txt", encoder.encode("b"));
		await until(() => onDisk(third, "a.txt") === "a" && onDisk(third, "b.txt") === "b", "both files on the third node");
		await until(async () => (await third.blobs.status()).queued === 0, "an empty list");
		await third.stop();
		await first.blobs.put("c.txt", encoder.encode("c"));
		await first.blobs.put("b.txt", encoder.encode("B"));
		await first.blobs.delete("a.txt");
		const back = await restart(third);
		await until(() => onDisk(back, "c.txt") === "c" && onDisk(back, "b.txt") === "B" && onDisk(back, "a.txt") === null, "the third node to catch up");
		expect(onDisk(second, "c.txt")).toBe("c");
	});

	test("a node that joins through a snapshot gets every file", async () => {
		const first = await server("b1");
		await until(() => first.node.status().role === "leader", "the first leader");
		for (let index = 0; index < 25; index += 1) await first.blobs.put(`set/${index}.txt`, encoder.encode(`file ${index}`));
		await first.blobs.delete("set/3.txt");
		await first.node.compact(first.node.status().commitIndex);
		const second = await server("b2", { through: first });
		await until(
			() => Array.from({ length: 25 }, (_, index) => index).every((index) => (onDisk(second, `set/${index}.txt`) !== null) === (index !== 3)),
			"every file",
		);
		expect(onDisk(second, "set/24.txt")).toBe("file 24");
		await until(async () => (await second.blobs.status()).queued === 0, "an empty list");
		expect(second.errors).toEqual([]);
	});

	test("a full comparison stays on the list while it runs and waits before it tries again after a failure", async () => {
		let release: () => void = () => undefined;
		const gate = new Promise<void>((done) => {
			release = done;
		});
		let mode: "pass" | "wait" | "fail" = "pass";
		let waiting = 0;
		const one = await server("a1", {
			index: (index) => ({
				...index,
				list: async (after, limit) => {
					if (mode === "wait") {
						waiting += 1;
						await gate;
					}
					if (mode === "fail") {
						mode = "pass";
						throw new Error("The disk gave up");
					}
					return await index.list(after, limit);
				},
			}),
		});
		const tasks = one.store.blobs.tasks;
		await until(async () => (await one.blobs.status()).adopted, "the node to be ready");
		plant(one.root, "stray.txt", "left over");
		mode = "wait";
		await one.store.blobs.enqueue([null]);
		try {
			await until(() => waiting === 1, "the comparison to start");
			expect(await tasks(Date.now(), 10)).toMatchObject([{ key: null, tries: 0 }]);
		} finally {
			mode = "pass";
			release();
		}
		await until(() => onDisk(one, "stray.txt") === null, "the stray file to go");
		await until(async () => (await one.blobs.status()).queued === 0, "an empty list");
		mode = "fail";
		await one.store.blobs.enqueue([null]);
		await until(async () => (await tasks(Date.now() + 5000, 10))[0]?.tries === 1, "the task to be put off");
		expect(one.errors.map(String)).toEqual(["Error: The disk gave up"]);
		expect(await tasks(Date.now(), 10)).toEqual([]);
		await until(async () => (await one.blobs.status()).queued === 0, "the second try", 5000);
	});

	test("a full comparison removes strays and fetches lost files", async () => {
		const [first, second] = await trio({ blobs: { sweepInterval: 300 } });
		await first.blobs.put("real/a.txt", encoder.encode("a"));
		await first.blobs.put("real/b.txt", encoder.encode("b"));
		await until(() => onDisk(second, "real/a.txt") === "a" && onDisk(second, "real/b.txt") === "b", "both files");
		await until(async () => (await second.blobs.status()).adopted, "the second node to be ready");
		plant(second.root, "stray/x.txt", "left over");
		plant(second.root, "not a key/file.txt", "something else");
		rmSync(join(second.root, "real", "a.txt"));
		await until(() => onDisk(second, "stray/x.txt") === null && onDisk(second, "real/a.txt") === "a", "the comparison");
		expect(existsSync(join(second.root, "stray"))).toBe(false);
		expect(readFileSync(join(second.root, "not a key", "file.txt"), "utf8")).toBe("something else");
		expect(onDisk(second, "real/b.txt")).toBe("b");
	});

	test("content that arrived but was never recorded is removed after a while", async () => {
		const refuse = (index: BlobIndex): BlobIndex => ({
			...index,
			set: async () => {
				throw new ClusterError("failed", "The index is broken in this test");
			},
		});
		const first = await server("b1", { index: refuse, blobs: { staleAfter: 300, timeout: 250 } });
		await until(() => first.node.status().role === "leader", "the first leader");
		const second = await server("b2", { through: first, blobs: { staleAfter: 300, timeout: 250 } });
		await until(() => first.node.copiesNeeded === 2, "a second copy to be needed");
		await expect(first.blobs.put("never.txt", encoder.encode("unrecorded"))).rejects.toMatchObject({ code: "failed" });
		expect(incoming(first)).toHaveLength(1);
		expect(incoming(second)).toHaveLength(1);
		expect(await second.blobs.exists("never.txt")).toBe(false);
		await until(() => incoming(first).length === 0 && incoming(second).length === 0, "the content to be removed");
		expect(onDisk(first, "never.txt")).toBeNull();
	});

	test("content that arrived is kept for as long as the node cannot tell whether it is behind", async () => {
		const refuse = (index: BlobIndex): BlobIndex => ({
			...index,
			set: async () => {
				throw new ClusterError("failed", "The index is broken in this test");
			},
		});
		const first = await server("b1", { index: refuse });
		await until(() => first.node.status().role === "leader", "the first leader");
		const second = await server("b2", { through: first, blobs: { staleAfter: 200, timeout: 250 } });
		await until(() => first.node.copiesNeeded === 2, "a second copy to be needed");
		await expect(first.blobs.put("held.txt", encoder.encode("held"))).rejects.toMatchObject({ code: "failed" });
		expect(incoming(second)).toHaveLength(1);
		await first.stop();
		await new Promise((resolve) => setTimeout(resolve, 2500));
		expect(incoming(second)).toHaveLength(1);
		await restart(first);
		await until(() => incoming(second).length === 0, "the content to be removed once the leader is back");
	}, 20_000);

	test("a write goes on alone once the other node has been silent for long enough", async () => {
		const first = await server("b1");
		await until(() => first.node.status().role === "leader", "the first leader");
		const second = await server("b2", { through: first });
		await until(() => first.node.copiesNeeded === 2, "a second copy to be needed");
		await second.stop();
		await first.blobs.put("alone.txt", encoder.encode("one copy"));
		expect(first.node.copiesNeeded).toBe(1);
		const back = await restart(second);
		await until(() => onDisk(back, "alone.txt") === "one copy", "the file on the second node");
	});

	test("a write fails when too few nodes take the file in time", async () => {
		const first = await server("b1", { node: { soloTimeout: Number.POSITIVE_INFINITY }, blobs: { timeout: 400 } });
		await until(() => first.node.status().role === "leader", "the first leader");
		const second = await server("b2", { through: first });
		await until(() => first.node.copiesNeeded === 2, "a second copy to be needed");
		await second.blobs.stop();
		await expect(first.blobs.put("stuck.txt", encoder.encode("x"))).rejects.toMatchObject({ code: "timeout" });
		expect(await first.blobs.exists("stuck.txt")).toBe(false);
		expect(onDisk(first, "stuck.txt")).toBeNull();
	});

	test("a change that never became final leaves the old content in place", async () => {
		const [first, second, third] = await trio({ node: { confirmTimeout: 1500, soloTimeout: 100 } });
		await first.blobs.put("doc.txt", encoder.encode("old"));
		await first.blobs.put("other.txt", encoder.encode("stays"));
		await until(() => onDisk(second, "doc.txt") === "old" && onDisk(third, "doc.txt") === "old", "the file on every node");
		await until(async () => (await second.blobs.status()).queued === 0 && (await third.blobs.status()).queued === 0, "empty lists");
		await second.stop();
		await third.stop();
		const outcomes = await Promise.allSettled([
			first.blobs.put("doc.txt", encoder.encode("newer")),
			first.blobs.delete("other.txt"),
			first.blobs.put("fresh.txt", encoder.encode("never final")),
		]);
		for (const outcome of outcomes) {
			expect(outcome.status).toBe("rejected");
			expect((outcome as PromiseRejectedResult).reason).toBeInstanceOf(ClusterError);
		}
		expect(first.store.lastIndex).toBeGreaterThan(first.store.commitIndex);
		expect((await first.store.blobs.get("doc.txt"))?.size).toBe(5);
		expect(await first.store.blobs.get("other.txt")).toBeNull();
		expect(await first.store.blobs.get("fresh.txt")).not.toBeNull();
		expect(onDisk(first, "doc.txt")).toBe("old");
		expect(onDisk(first, "other.txt")).toBe("stays");
		expect(onDisk(first, "fresh.txt")).toBeNull();
		await first.stop();

		const secondBack = await restart(second);
		const thirdBack = await restart(third);
		await until(() => leaderOf(secondBack, thirdBack) !== undefined, "a new leader");
		const lead = leaderOf(secondBack, thirdBack);
		await until(() => lead.node.copiesNeeded === 2, "a second copy to be needed");
		await lead.blobs.put("after.txt", encoder.encode("after"));

		const firstBack = await restart(first);
		await until(() => onDisk(firstBack, "after.txt") === "after", "the first node to follow");
		await until(async () => (await firstBack.blobs.status()).queued === 0, "an empty list on the first node");
		expect(onDisk(firstBack, "doc.txt")).toBe("old");
		expect(text(await firstBack.blobs.get("doc.txt"))).toBe("old");
		expect(text(await firstBack.blobs.get("other.txt"))).toBe("stays");
		expect(await firstBack.blobs.get("fresh.txt")).toBeNull();
		expect(onDisk(firstBack, "fresh.txt")).toBeNull();
		expect(onDisk(secondBack, "doc.txt")).toBe("old");
		expect(text(await lead.blobs.get("other.txt"))).toBe("stays");
	}, 30_000);
});

describe("waiting for final changes", () => {
	test("a file is handled once the log was cut back to before where the node first looked", async () => {
		const root = join(emptyFolder(), "blobs");
		plant(root, ".cluster/adopted", "");
		plant(root, "gone.txt", "to be removed");
		const log = { position: 285, final: 282 };
		let task: { id: number; tries: number } | null = { id: 1, tries: 0 };
		const index: BlobIndex = {
			get: async () => null,
			list: async () => [],
			set: async () => ({ index: 0, term: 0 }),
			remove: async () => null,
			view: async () => ({ entry: null, task, position: log.position, final: log.final }),
			tasks: async () => (task ? [{ id: task.id, key: "gone.txt", tries: task.tries }] : []),
			enqueue: async () => undefined,
			finish: async (id) => {
				if (task?.id === id) task = null;
			},
			defer: async () => undefined,
			state: async () => ({ queued: task ? 1 : 0, position: log.position, final: log.final }),
		};
		const status = { id: "x", role: "follower", leaderId: null, config: { generation: 0, members: [] } } as unknown as ReturnType<ClusterNode["status"]>;
		const blobs = new ClusterBlobs({
			directory: root,
			node: { id: "x", copiesNeeded: 1, status: () => status, confirm: async () => ({ index: 0, term: 0, copies: 1 }), subscribe: () => () => undefined },
			mesh: { handle: () => undefined, request: async () => Promise.reject(new ClusterError("unreachable", "No one is there")) },
			index,
			sync: false,
		});
		await blobs.start();
		servers.push({ stop: () => blobs.stop() } as Server);
		await new Promise((resolve) => setTimeout(resolve, 700));
		expect(existsSync(join(root, "gone.txt"))).toBe(true);
		log.position = 282;
		await until(() => !existsSync(join(root, "gone.txt")), "the file to be removed");
		expect(task).toBeNull();
	});
});

describe("files under stress", () => {
	function tree(root: string, prefix = ""): Record<string, string> {
		const out: Record<string, string> = {};
		for (const item of readdirSync(join(root, ...prefix.split("/").filter(Boolean)), { withFileTypes: true })) {
			if (item.name.startsWith(".")) continue;
			const key = `${prefix}${item.name}`;
			if (item.isDirectory()) Object.assign(out, tree(root, `${key}/`));
			else
				out[key] = createHash("sha256")
					.update(readFileSync(join(root, ...key.split("/"))))
					.digest("hex");
		}
		return out;
	}

	async function indexed(item: Server): Promise<Record<string, string>> {
		const out: Record<string, string> = {};
		for (const entry of await item.store.blobs.list("", 100_000)) out[entry.key] = Buffer.from(entry.hash).toString("hex");
		return out;
	}

	const sorted = (files: Record<string, string>): string => JSON.stringify(Object.entries(files).sort(([a], [b]) => (a < b ? -1 : 1)));
	const rounds = Number(process.env.CLUSTER_BLOB_ROUNDS ?? 1);
	const firstSeed = Number(process.env.CLUSTER_BLOB_FIRST_SEED ?? 1);

	test(
		"random writes, removals and restarts end with the same files on every node",
		async () => {
			for (let round = 0; round < rounds; round += 1) {
				let seed = (firstSeed + round) * 2654435761;
				const random = (): number => {
					seed = (seed ^ (seed << 13)) >>> 0;
					seed = (seed ^ (seed >>> 17)) >>> 0;
					seed = (seed ^ (seed << 5)) >>> 0;
					return seed / 0x1_0000_0000;
				};
				const setup: Setup = { blobs: { pieceBytes: 700, sweepInterval: 1500, staleAfter: 500, timeout: 1500 }, node: { confirmTimeout: 1500 } };
				let nodes: Server[] = await trio(setup);
				const sure = new Map<string, string | null>();
				const failures = new Map<string, number>();
				const unsure = new Set<string>();
				const keys = Array.from({ length: 24 }, (_, index) => `k/${index % 4}/${index}.bin`);
				const ending = Date.now() + 4000;
				let restarting: Promise<void> | null = null;
				const work = async (): Promise<void> => {
					while (Date.now() < ending) {
						const lead = nodes.find((item) => item.node.status().role === "leader" && item.node.leaseValid());
						const key = keys[Math.floor(random() * keys.length)] as string;
						if (!lead) {
							await new Promise((resolve) => setTimeout(resolve, 20));
							continue;
						}
						const removing = random() < 0.25;
						const content = removing ? null : `${key} ${Math.floor(random() * 1e9)} ${"x".repeat(Math.floor(random() * 3000))}`;
						unsure.add(key);
						try {
							if (content === null) await lead.blobs.delete(key);
							else await lead.blobs.put(key, encoder.encode(content));
							sure.set(key, content);
							unsure.delete(key);
						} catch (error) {
							if (!(error instanceof ClusterError)) throw error;
							failures.set(error.code, (failures.get(error.code) ?? 0) + 1);
							await new Promise((resolve) => setTimeout(resolve, 5));
						}
					}
				};
				const disturb = async (): Promise<void> => {
					while (Date.now() < ending - 800) {
						await new Promise((resolve) => setTimeout(resolve, 300 + Math.floor(random() * 500)));
						const position = Math.floor(random() * nodes.length);
						const victim = nodes[position] as Server;
						const down = 100 + Math.floor(random() * 500);
						restarting = (async (): Promise<void> => {
							const port = victim.mesh.port as number;
							await victim.stop();
							await new Promise((resolve) => setTimeout(resolve, down));
							nodes[position] = await server(victim.id, { ...setup, folder: victim.folder, port });
						})();
						await restarting;
					}
				};
				await Promise.all([work(), work(), work(), disturb()]);
				await restarting;
				await until(() => leaderOf(...nodes) !== undefined, "a leader after the storm");
				let why = "";
				const differing = (have: Record<string, string>, want: Record<string, string>): string =>
					[...new Set([...Object.keys(have), ...Object.keys(want)])]
						.filter((key) => have[key] !== want[key])
						.slice(0, 4)
						.join(", ");
				try {
					await until(
						async () => {
							const lead = leaderOf(...nodes);
							if (!lead) {
								why = "no leader";
								return false;
							}
							const wanted = await indexed(lead);
							for (const item of nodes) {
								const status = await item.blobs.status();
								const tasks = await item.store.blobs.tasks(Date.now() + 1e9, 5);
								if (status.queued > 0) {
									why = `${item.id} still owes ${status.queued}: ${JSON.stringify(tasks)} at ${item.store.lastIndex}/${item.store.commitIndex}, errors ${item.errors.map(String).slice(0, 3).join(" | ")}`;
									return false;
								}
								if (sorted(await indexed(item)) !== sorted(wanted)) {
									why = `${item.id} has another index than ${lead.id}: ${differing(await indexed(item), wanted)}`;
									return false;
								}
								if (sorted(tree(item.root)) !== sorted(wanted)) {
									why = `${item.id} has other files than the index: ${differing(tree(item.root), wanted)}`;
									return false;
								}
							}
							return true;
						},
						`the same files everywhere in round ${firstSeed + round}`,
						20_000,
					);
				} catch (error) {
					throw new Error(`${(error as Error).message}: ${why}`);
				}
				const lead = leaderOf(...nodes);
				for (const [key, content] of sure) {
					if (unsure.has(key)) continue;
					for (const item of nodes) expect(text(await item.blobs.get(key))).toBe(content);
				}
				expect(Object.keys(await indexed(lead)).every((key) => keys.includes(key))).toBe(true);
				for (const item of nodes.splice(0)) await item.stop();
				if (process.env.CLUSTER_BLOB_ROUNDS) {
					console.log(`round ${firstSeed + round}: ${sure.size} files settled, ${unsure.size} unsure, failures ${JSON.stringify([...failures])}`);
				}
			}
		},
		60_000 + rounds * 40_000,
	);
});

describe("files from before the cluster", () => {
	test("they are recorded, stay readable and end up where they were", async () => {
		const folder = emptyFolder();
		const root = join(folder, "blobs");
		plant(root, "vault/u-1/a.json", "first");
		plant(root, "vault/u-1/b.json", "second");
		plant(root, "vault/u-2/c.json", "third");
		plant(root, "top.txt", "fourth");
		plant(root, "not a key.txt", "not ours");
		const first = await server("b1", { folder, blobs: { staleAfter: 200 } });
		expect(text(await first.blobs.get("vault/u-1/a.json"))).toBe("first");
		expect(await first.blobs.exists("top.txt")).toBe(true);
		await until(async () => (await first.blobs.status()).adopted, "the old files to be recorded");
		for (const [key, content] of [
			["vault/u-1/a.json", "first"],
			["vault/u-1/b.json", "second"],
			["vault/u-2/c.json", "third"],
			["top.txt", "fourth"],
		] as const) {
			await until(() => onDisk(first, key) === content, `${key} to be back`);
			expect(text(await first.blobs.get(key))).toBe(content);
		}
		await until(() => !existsSync(join(root, ".cluster", "legacy", "vault")), "the folder of old files to empty");
		expect(readFileSync(join(root, ".cluster", "legacy", "not a key.txt"), "utf8")).toBe("not ours");
		const second = await server("b2", { through: first });
		await until(() => onDisk(second, "vault/u-2/c.json") === "third" && onDisk(second, "top.txt") === "fourth", "the old files on a new node");
		expect(first.errors).toEqual([]);
	});

	test("an old file can be removed and replaced before it is recorded", async () => {
		const folder = emptyFolder();
		const root = join(folder, "blobs");
		for (let index = 0; index < 40; index += 1) plant(root, `old/${index}.txt`, `old ${index}`);
		const first = await server("b1", { folder });
		await until(() => first.node.status().role === "leader", "the leader");
		await first.blobs.delete("old/39.txt");
		await first.blobs.put("old/38.txt", encoder.encode("new 38"));
		await until(async () => (await first.blobs.status()).adopted, "the old files to be recorded");
		await until(async () => (await first.blobs.status()).queued === 0, "an empty list");
		expect(await first.blobs.get("old/39.txt")).toBeNull();
		expect(onDisk(first, "old/39.txt")).toBeNull();
		expect(text(await first.blobs.get("old/38.txt"))).toBe("new 38");
		expect(onDisk(first, "old/38.txt")).toBe("new 38");
		expect(onDisk(first, "old/0.txt")).toBe("old 0");
	});

	test("an old file removed while it waits to be recorded stays gone", async () => {
		const folder = emptyFolder();
		const root = join(folder, "blobs");
		for (let index = 0; index < 5; index += 1) plant(root, `old/${index}.txt`, `old ${index}`);
		const seen: string[] = [];
		let removed: string | null = null;
		let made: Server | null = null;
		const first = await server("b1", {
			folder,
			index: (index) => ({
				...index,
				get: async (key) => {
					const target = made;
					if (target && removed === null && target.node.status().role === "leader") {
						if (seen.length > 0) {
							removed = seen[0] as string;
							await target.blobs.delete(removed);
						} else {
							seen.push(key);
						}
					}
					return await index.get(key);
				},
			}),
		});
		made = first;
		await until(async () => (await first.blobs.status()).adopted, "the old files to be recorded");
		await until(async () => (await first.blobs.status()).queued === 0, "an empty list");
		const gone = removed as string | null;
		expect(gone).not.toBeNull();
		expect(await first.blobs.exists(gone as string)).toBe(false);
		expect(onDisk(first, gone as string)).toBeNull();
		const kept = [0, 1, 2, 3, 4].map((index) => `old/${index}.txt`).filter((key) => key !== gone);
		for (const key of kept) expect(onDisk(first, key)).toBe(`old ${key.slice(4, 5)}`);
		expect(first.errors).toEqual([]);
	});

	test("an old file whose removal failed is still recorded", async () => {
		const folder = emptyFolder();
		const root = join(folder, "blobs");
		for (let index = 0; index < 5; index += 1) plant(root, `old/${index}.txt`, `old ${index}`);
		const seen: string[] = [];
		let kept: string | null = null;
		let failure: Promise<unknown> | null = null;
		let failed = false;
		let made: Server | null = null;
		let release = (): void => undefined;
		const recorded = new Promise<void>((done) => {
			release = done;
		});
		const first = await server("b1", {
			folder,
			index: (index) => ({
				...index,
				get: async (key) => {
					const target = made;
					if (target && kept === null && target.node.status().role === "leader") {
						if (seen.length > 0) {
							kept = seen[0] as string;
							failure = target.blobs.delete(kept).catch((error: unknown) => error);
						} else {
							seen.push(key);
						}
					}
					return await index.get(key);
				},
				set: async (entries, replace) => {
					const at = await index.set(entries, replace);
					release();
					return at;
				},
				remove: async (keys) => {
					if (!failed) {
						failed = true;
						await recorded;
						throw new Error("The disk gave up");
					}
					return await index.remove(keys);
				},
			}),
		});
		made = first;
		await until(async () => (await first.blobs.status()).adopted, "the old files to be recorded");
		await until(async () => (await first.blobs.status()).queued === 0, "an empty list");
		const key = kept as string | null;
		expect(key).not.toBeNull();
		expect(await failure).toBeInstanceOf(Error);
		expect(text(await first.blobs.get(key as string))).toBe(`old ${(key as string).slice(4, 5)}`);
		expect(onDisk(first, key as string)).toBe(`old ${(key as string).slice(4, 5)}`);
	});

	test("a follower hands its old files to the leader", async () => {
		const first = await server("b1");
		await until(() => first.node.status().role === "leader", "the first leader");
		await first.blobs.put("shared.txt", encoder.encode("from the leader"));
		const folder = emptyFolder();
		plant(join(folder, "blobs"), "mine/a.txt", "from the follower");
		plant(join(folder, "blobs"), "shared.txt", "from THE leader");
		const second = await server("b2", { folder, through: first });
		await until(async () => (await second.blobs.status()).adopted, "the follower's files to be recorded");
		await until(() => onDisk(first, "mine/a.txt") === "from the follower", "the file on the leader");
		await until(() => onDisk(second, "mine/a.txt") === "from the follower" && onDisk(second, "shared.txt") === "from the leader", "the follower's folder");
		expect(text(await first.blobs.get("shared.txt"))).toBe("from the leader");
	});

	test("a restart in the middle goes on where it stopped", async () => {
		const folder = emptyFolder();
		const root = join(folder, "blobs");
		for (let index = 0; index < 150; index += 1) plant(root, `many/${index}.txt`, `content ${index}`);
		const first = await server("b1", { folder });
		await until(() => existsSync(join(root, "many")) || existsSync(join(root, ".cluster", "adopted")), "the first files to be back");
		const again = await restart(first);
		await until(async () => (await again.blobs.status()).adopted, "the old files to be recorded");
		await until(() => existsSync(join(root, "many")) && readdirSync(join(root, "many")).length === 150, "every file to be back");
		for (const index of [0, 77, 149]) expect(text(await again.blobs.get(`many/${index}.txt`))).toBe(`content ${index}`);
	});
});

describe("leaving the cluster", () => {
	test("a folder that is handed back holds every file and can join a new cluster later", async () => {
		const folder = emptyFolder();
		const root = join(folder, "blobs");
		plant(root, "old/a.txt", "from before");
		const first = await server("b1", { folder });
		await until(() => first.node.status().role === "leader", "the leader");
		await first.blobs.put("new/b.txt", encoder.encode("from the cluster"));
		await until(async () => (await first.blobs.status()).adopted, "the old files to be recorded");
		await until(async () => (await first.blobs.status()).queued === 0, "an empty list");
		await first.stop();

		await releaseBlobs(root);
		const database = new Database(join(folder, "app.db"));
		expect(removeSqliteLog(database)).toBe(true);
		database.close();
		expect(existsSync(join(root, ".cluster"))).toBe(false);
		expect(readFileSync(join(root, "old", "a.txt"), "utf8")).toBe("from before");
		expect(readFileSync(join(root, "new", "b.txt"), "utf8")).toBe("from the cluster");
		plant(root, "alone/c.txt", "written alone");

		const again = await server("b1", { folder });
		await until(async () => (await again.blobs.status()).adopted, "the files to be recorded again");
		await until(async () => (await again.blobs.status()).queued === 0, "an empty list");
		for (const [key, content] of [
			["old/a.txt", "from before"],
			["new/b.txt", "from the cluster"],
			["alone/c.txt", "written alone"],
		] as const) {
			expect(text(await again.blobs.get(key))).toBe(content);
			expect(onDisk(again, key)).toBe(content);
		}
		expect(again.errors).toEqual([]);
	});

	test("files that still waited to be recorded return to their places", async () => {
		const root = join(emptyFolder(), "blobs");
		plant(root, ".cluster/legacy/mail/a.eml", "waiting");
		plant(root, ".cluster/legacy/mail/b.eml", "older copy");
		plant(root, ".cluster/moving/top.txt", "half moved");
		plant(root, ".cluster/incoming/abc.part", "unfinished");
		plant(root, "mail/b.eml", "newer copy");
		await releaseBlobs(root);
		expect(existsSync(join(root, ".cluster"))).toBe(false);
		expect(readFileSync(join(root, "mail", "a.eml"), "utf8")).toBe("waiting");
		expect(readFileSync(join(root, "mail", "b.eml"), "utf8")).toBe("newer copy");
		expect(readFileSync(join(root, "top.txt"), "utf8")).toBe("half moved");
		await releaseBlobs(root);
		await releaseBlobs(join(root, "missing"));
	});
});

describe("requests between nodes", () => {
	test("a read answers only for the bytes of a file it holds", async () => {
		const [first, second] = await trio();
		await first.blobs.put("r.txt", encoder.encode("0123456789"));
		const hash = createHash("sha256").update("0123456789").digest("hex");
		const ask = (body: unknown): Promise<Uint8Array> => second.mesh.request(first.id, "cluster:blob.read", encoder.encode(JSON.stringify(body)));
		expect(decoder.decode((await ask({ k: "r.txt", s: 10, h: hash, o: 2, n: 4 })).subarray(1))).toBe("2345");
		expect([...(await ask({ k: "r.txt", s: 9, h: hash, o: 0, n: 4 }))]).toEqual([0]);
		expect([...(await ask({ k: "none.txt", s: 10, h: hash, o: 0, n: 4 }))]).toEqual([0]);
		for (const body of [
			{ k: "../app.db", s: 10, h: hash, o: 0, n: 4 },
			{ k: ".cluster/adopted", s: 0, h: hash, o: 0, n: 1 },
			{ k: "r.txt", s: 10, h: hash, o: 8, n: 4 },
			{ k: "r.txt", s: 10, h: hash, o: 0, n: 0 },
			{ k: "r.txt", s: 10, h: "zz", o: 0, n: 4 },
			{ k: "r.txt", s: 10, h: hash, o: -1, n: 4 },
			{ k: "r.txt", s: 10, h: hash, o: 0, n: 64 * 1024 * 1024 },
			[],
		]) {
			await expect(ask(body)).rejects.toBeInstanceOf(ClusterError);
		}
		await expect(second.mesh.request(first.id, "cluster:blob.read", encoder.encode("{"))).rejects.toBeInstanceOf(ClusterError);
	});

	test("a witness is not handed files", async () => {
		const [first, second, third] = await trio();
		const leader = leaderOf(first, second, third);
		await leader.blobs.put("w.txt", encoder.encode("0123456789"));
		const identity = await loadIdentity(join(emptyFolder(), "identity.json"), "w");
		const mesh = new Mesh({ id: "w", identity, listen: { port: 0, hostname: "127.0.0.1" }, reconnectDelay: 20, maxReconnectDelay: 100 });
		await mesh.start();
		try {
			mesh.setRoster(await joinCluster({ code: leader.mesh.createJoinCode(), id: "w", kind: "witness", identity, address: `127.0.0.1:${mesh.port}` }));
			const witness = new Witness({ id: "w", store: new MemoryWitnessStore(), transport: mesh.transport });
			await witness.start();
			mesh.attach(witness);
			await until(() => leader.node.status().config.members.some((member) => member.id === "w" && member.kind === "witness"), "the witness to join");
			await until(() => mesh.status().peers.some((peer) => peer.id === leader.id && peer.connected), "the witness to reach the leader");
			const hash = createHash("sha256").update("0123456789").digest("hex");
			const read = mesh.request(leader.id, "cluster:blob.read", encoder.encode(JSON.stringify({ k: "w.txt", s: 10, h: hash, o: 0, n: 4 })));
			await expect(read).rejects.toMatchObject({ code: "refused" });
			const offer = mesh.request(leader.id, "cluster:blob.offer", encoder.encode(JSON.stringify({ k: "x.txt", s: 10, h: hash })));
			await expect(offer).rejects.toMatchObject({ code: "refused" });
		} finally {
			await mesh.stop();
		}
	});

	test("an offer with a wrong hash is not kept", async () => {
		const [first, second] = await trio();
		await first.blobs.put("o.txt", encoder.encode("content"));
		const wrong = "0".repeat(64);
		const offer = first.mesh.request(second.id, "cluster:blob.offer", encoder.encode(JSON.stringify({ k: "o.txt", s: 7, h: wrong })));
		await expect(offer).rejects.toBeInstanceOf(ClusterError);
		expect(incoming(second).filter((name) => name.endsWith(wrong))).toEqual([]);
		await until(() => onDisk(second, "o.txt") === "content", "the real file");
	});
});

describe("the index in the store", () => {
	const config: ClusterConfig = { generation: 0, members: [{ id: "a", kind: "node", voter: true }] };
	const databases: Database[] = [];

	afterEach(() => {
		for (const database of databases.splice(0)) database.close();
	});

	async function store(leading: boolean, blobs = true): Promise<{ store: SqliteLogStore; database: Database }> {
		const database = new Database(join(emptyFolder(), "app.db"));
		databases.push(database);
		database.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
		const made = new SqliteLogStore({ database, synchronous: "normal", blobs });
		await made.open();
		if (leading) await made.saveHardState({ term: 1, votedFor: "a", leading: true });
		return { store: made, database };
	}

	const entry = (key: string, content: string): { key: string; size: number; hash: Uint8Array } => ({
		key,
		size: content.length,
		hash: new Uint8Array(createHash("sha256").update(content).digest()),
	});

	test("a store without the option has no index", async () => {
		const plain = await store(true, false);
		expect(() => plain.store.blobs).toThrow(ClusterError);
		expect(plain.store.tables).toEqual(["notes"]);
	});

	test("every change puts the file on the list of the node that sees it", async () => {
		const lead = await store(true);
		const follow = await store(false);
		expect(lead.store.tables.sort()).toEqual(["cluster_blobs", "notes"]);
		const index = lead.store.blobs;
		const first = await index.set([entry("a.txt", "one"), entry("b.txt", "two")]);
		expect(first).toEqual({ index: 1, term: 1 });
		expect((await index.tasks(Date.now(), 10)).map((task) => task.key)).toEqual(["a.txt", "b.txt"]);
		expect(await index.get("a.txt")).toEqual(entry("a.txt", "one"));
		expect((await index.list("", 10)).map((item) => item.key)).toEqual(["a.txt", "b.txt"]);
		expect((await index.list("a.txt", 10)).map((item) => item.key)).toEqual(["b.txt"]);

		await follow.store.append(await lead.store.entries(1, 1, 1 << 20));
		const mirror = follow.store.blobs;
		expect((await mirror.tasks(Date.now(), 10)).map((task) => task.key)).toEqual(["a.txt", "b.txt"]);
		expect(await mirror.view("a.txt")).toMatchObject({ entry: entry("a.txt", "one"), position: 1, final: 0 });
		follow.store.commit(1);
		expect((await mirror.view("a.txt")).final).toBe(1);

		await index.set([entry("a.txt", "three")]);
		expect(await index.remove(["b.txt", "none.txt"])).toEqual({ index: 3, term: 1 });
		expect(await index.remove(["none.txt"])).toBeNull();
		await follow.store.append(await lead.store.entries(2, 3, 1 << 20));
		const tasks = await mirror.tasks(Date.now(), 10);
		expect(tasks.map((task) => task.key)).toEqual(["a.txt", "b.txt"]);
		expect(tasks[0]!.id).toBeGreaterThan(2);
		expect(await mirror.get("b.txt")).toBeNull();
		expect((await mirror.get("a.txt"))?.size).toBe(5);

		await follow.store.truncate(2);
		expect((await mirror.get("a.txt"))?.size).toBe(3);
		expect(await mirror.get("b.txt")).toEqual(entry("b.txt", "two"));
		const after = await mirror.tasks(Date.now(), 10);
		expect(after.map((task) => task.key).sort()).toEqual(["a.txt", "b.txt"]);
		expect(Math.min(...after.map((task) => task.id))).toBeGreaterThan(Math.max(...tasks.map((task) => task.id)));
	});

	test("tasks can be put off, finished and added, and they survive a restart", async () => {
		const lead = await store(true);
		const index = lead.store.blobs;
		await index.set([entry("a.txt", "one")]);
		await index.enqueue([null]);
		await index.enqueue(["z.txt", null, "a.txt"]);
		let tasks = await index.tasks(Date.now(), 10);
		expect(tasks.map((task) => task.key)).toEqual(["z.txt", null, "a.txt"]);
		await index.defer(tasks[0]!.id, Date.now() + 60_000);
		await index.finish(tasks[1]!.id);
		tasks = await index.tasks(Date.now(), 10);
		expect(tasks.map((task) => task.key)).toEqual(["a.txt"]);
		expect((await index.view("z.txt")).task).toMatchObject({ tries: 1 });
		const tail = { index: lead.store.lastIndex, term: 1 };
		expect(await index.set([entry("a.txt", "changed"), entry("new.txt", "new")], false)).toEqual({ index: tail.index + 1, term: 1 });
		expect((await index.get("a.txt"))?.size).toBe(3);
		expect((await index.get("new.txt"))?.size).toBe(3);
		expect(await index.set([entry("a.txt", "changed")], false)).toEqual({ index: tail.index + 1, term: 1 });
		await index.finish((await index.view("new.txt")).task!.id);
		expect((await index.state()).queued).toBe(2);
		lead.store.close();
		const again = new SqliteLogStore({ database: lead.database, synchronous: "normal", blobs: true });
		await again.open();
		expect((await again.blobs.state()).queued).toBe(2);
		expect((await again.blobs.tasks(Date.now() + 120_000, 10)).map((task) => task.key)).toEqual(["a.txt", "z.txt"]);
	});

	test("a snapshot carries the index and asks for a full comparison", async () => {
		const lead = await store(true);
		const follow = await store(false);
		await lead.store.blobs.set([entry("a.txt", "one"), entry("b.txt", "two")]);
		lead.database.exec("INSERT INTO notes (body) VALUES ('x')");
		await lead.store.flush(0);
		lead.store.commit(lead.store.lastIndex);
		await follow.store.blobs.enqueue(["old.txt"]);
		const snapshot = await lead.store.snapshot(lead.store.lastIndex);
		await follow.store.install({ ...snapshot, config });
		expect((await follow.store.blobs.list("", 10)).map((item) => item.key)).toEqual(["a.txt", "b.txt"]);
		expect((await follow.store.blobs.tasks(Date.now(), 10)).map((task) => task.key)).toEqual(["old.txt", null]);
	});

	test("the list keeps working after the schema changes", async () => {
		const lead = await store(true);
		await lead.store.migrate(() => {
			lead.database.exec("ALTER TABLE notes ADD COLUMN tag TEXT");
		});
		await lead.store.refresh();
		await lead.store.blobs.set([entry("a.txt", "one")]);
		expect((await lead.store.blobs.tasks(Date.now(), 10)).map((task) => task.key)).toEqual(["a.txt"]);
	});

	test("a view on the leader covers writes that were not recorded yet", async () => {
		const lead = await store(true);
		lead.database.exec("INSERT INTO notes (body) VALUES ('waiting')");
		expect((await lead.store.blobs.state()).position).toBe(1);
		const view = await lead.store.blobs.view("a.txt");
		expect(view).toMatchObject({ entry: null, task: null, position: 1, final: 0 });
		expect(lead.store.lastIndex).toBe(1);
		expect((await lead.store.blobs.state()).position).toBe(1);
	});
});
