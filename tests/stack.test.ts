import { afterEach, describe, expect, test, setDefaultTimeout } from "bun:test";
import { SQL } from "bun";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ClusterError, ClusterNode } from "../src/cluster.ts";
import { Mesh, generateIdentity, joinCluster } from "../src/mesh.ts";
import { SqliteLogStore } from "../src/sqlite.ts";

interface Server {
	id: string;
	sql: SQL;
	store: SqliteLogStore;
	mesh: Mesh;
	node: ClusterNode;
	stop(): Promise<void>;
	deposit(email: string, amount: number): Promise<void>;
	rows(): Promise<string>;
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

async function server(id: string, through?: Server): Promise<Server> {
	const folder = mkdtempSync(join(tmpdir(), "cluster-stack-"));
	folders.push(folder);
	const path = join(folder, "app.db");
	const sql = new SQL(`sqlite://${path}`);
	await sql.unsafe("PRAGMA journal_mode = WAL");
	await sql.unsafe("PRAGMA foreign_keys = ON");
	await sql.unsafe("PRAGMA busy_timeout = 5000");
	await sql.unsafe("CREATE TABLE accounts (email TEXT PRIMARY KEY, balance INTEGER NOT NULL, deposits INTEGER NOT NULL DEFAULT 1)");
	await sql.unsafe("CREATE TABLE history (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT NOT NULL REFERENCES accounts(email), amount INTEGER NOT NULL)");

	const database = new Database(path);
	const store = new SqliteLogStore({ database, synchronous: "normal" });
	const identity = await generateIdentity(id);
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

	mesh.handle("deposit", async (_from, body) => {
		const { email, amount } = JSON.parse(decoder.decode(body)) as { email: string; amount: number };
		await store.write(node, async () => {
			await sql.begin(async (tx) => {
				await tx`INSERT INTO accounts (email, balance) VALUES (${email}, ${amount})
					ON CONFLICT (email) DO UPDATE SET balance = balance + ${amount}, deposits = deposits + 1`;
				await tx`INSERT INTO history (email, amount) VALUES (${email}, ${amount})`;
			});
		});
	});

	let stopped = false;
	const made: Server = {
		id,
		sql,
		store,
		mesh,
		node,
		stop: async () => {
			if (stopped) return;
			stopped = true;
			clearInterval(timer);
			await mesh.stop();
			store.close();
			await sql.close();
			database.close();
		},
		deposit: async (email, amount) => {
			const body = encoder.encode(JSON.stringify({ email, amount }));
			const deadline = Date.now() + 10_000;
			for (;;) {
				const leaderId = node.status().leaderId;
				try {
					if (!leaderId) throw new ClusterError("not_ready", "No leader is known yet");
					await mesh.request(leaderId, "deposit", body);
					return;
				} catch (error) {
					const retry = error instanceof ClusterError && ["not_leader", "not_ready", "unreachable", "discarded", "transferring"].includes(error.code);
					const refused = error instanceof Error && /does not lead/u.test(error.message);
					if ((!retry && !refused) || Date.now() > deadline) throw error;
					await new Promise((resolve) => setTimeout(resolve, 20));
				}
			}
		},
		rows: async () => {
			const accounts = await sql`SELECT email, balance, deposits FROM accounts ORDER BY email`;
			const history = await sql`SELECT id, email, amount FROM history ORDER BY id`;
			return JSON.stringify({ accounts, history });
		},
	};
	servers.push(made);
	return made;
}

async function same(...list: Server[]): Promise<boolean> {
	const rows = await Promise.all(list.map((item) => item.rows()));
	return rows.every((row) => row === rows[0]);
}

describe("the whole stack", () => {
	test("servers join with codes, take writes anywhere, fail over and bring late joiners up to date", async () => {
		const first = await server("s1");
		await until(() => first.node.status().role === "leader", "the first leader");
		await first.deposit("ana@example.com", 100);

		const second = await server("s2", first);
		const third = await server("s3", second);
		await until(() => first.node.status().config.members.filter((member) => member.voter).length === 3, "three voters");

		await Promise.all([
			second.deposit("ana@example.com", 5),
			third.deposit("bor@example.com", 7),
			first.deposit("cene@example.com", 9),
			...Array.from({ length: 30 }, (_, index) => [first, second, third][index % 3]!.deposit("ana@example.com", 1)),
		]);
		await until(() => same(first, second, third), "the same rows everywhere");
		const before = JSON.parse(await second.rows()) as { accounts: Array<{ email: string; balance: number; deposits: number }>; history: unknown[] };
		expect(before.accounts).toEqual([
			{ email: "ana@example.com", balance: 135, deposits: 32 },
			{ email: "bor@example.com", balance: 7, deposits: 1 },
			{ email: "cene@example.com", balance: 9, deposits: 1 },
		]);
		expect(before.history).toHaveLength(34);
		await expect(second.sql`DELETE FROM history`).rejects.toThrow(/does not lead/u);

		await first.stop();
		await until(() => [second, third].some((item) => item.node.status().role === "leader"), "a new leader");
		await Promise.all([second.deposit("bor@example.com", 3), third.deposit("dana@example.com", 11)]);
		await until(() => same(second, third), "the same rows on both");

		const fourth = await server("s4", third);
		await until(async () => (await fourth.rows()) === (await second.rows()), "the fourth server to catch up from the log");

		const leader = [second, third].find((item) => item.node.status().role === "leader") as Server;
		await leader.node.compact(leader.node.status().commitIndex);
		const fifth = await server("s5", fourth);
		await until(async () => (await fifth.rows()) === (await second.rows()), "the fifth server to catch up from a snapshot");
		expect(fifth.store.snapshotIndex).toBeGreaterThan(0);

		await fifth.deposit("ema@example.com", 1);
		await until(() => same(second, third, fourth, fifth), "the same rows everywhere");
		const after = JSON.parse(await fifth.rows()) as { accounts: Array<{ email: string; balance: number }> };
		expect(after.accounts.map((account) => `${account.email}:${account.balance}`)).toEqual([
			"ana@example.com:135",
			"bor@example.com:10",
			"cene@example.com:9",
			"dana@example.com:11",
			"ema@example.com:1",
		]);
	}, 60_000);
});
