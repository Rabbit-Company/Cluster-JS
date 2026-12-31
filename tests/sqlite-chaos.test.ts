import { describe, expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { ClusterError, ClusterNode } from "../src/cluster.ts";
import type { Message } from "../src/cluster.ts";
import { SqliteLogStore } from "../src/sqlite.ts";

const SEEDS = Number(process.env.CLUSTER_SQLITE_SEEDS ?? 8);
const FIRST_SEED = Number(process.env.CLUSTER_SQLITE_FIRST_SEED ?? 1);
const ACCOUNTS = 8;
const TOTAL = ACCOUNTS * 1000;
const LOCAL: Record<string, string[]> = { bank: ["seen"], blobs: ["mark"] };

interface Member {
	id: string;
	database: Database;
	store: SqliteLogStore;
	node: ClusterNode;
	up: boolean;
	run: number;
	held: Map<string, string | null>;
	stamps: Map<string, { task: number; stamp: number }>;
	seen: Map<number, number>;
}

interface Write {
	id: number;
	outcome: "pending" | "confirmed" | "discarded" | "unknown";
}

function mulberry(seed: number): () => number {
	let state = seed >>> 0;
	return () => {
		state = (state + 0x6d2b79f5) >>> 0;
		let value = state;
		value = Math.imul(value ^ (value >>> 15), value | 1);
		value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
		return ((value ^ (value >>> 14)) >>> 0) / 4_294_967_296;
	};
}

function dump(database: Database): string {
	const tables = ["bank", "ledger", "blobs", "cluster_blobs"];
	const out: string[] = [];
	for (const table of tables) {
		const columns = (database.prepare(`PRAGMA table_info("${table}")`).all() as Array<{ name: string }>)
			.map((column) => column.name)
			.filter((column) => !LOCAL[table]?.includes(column));
		const line = columns.map((column) => `quote("${column}")`).join(" || ',' || ");
		const rows = database.prepare(`SELECT ${line} AS line FROM "${table}" ORDER BY line`).all() as Array<{ line: string }>;
		out.push(`${table}:${rows.map((row) => row.line).join("|")}`);
	}
	return out.join("\n");
}

class Cluster {
	readonly members = new Map<string, Member>();
	readonly writes: Write[] = [];
	readonly random: () => number;
	now = 0;
	lossy = false;
	installs = 0;
	acted = 0;
	readonly keepEntries: number;
	undone = 0;
	#queue: Array<{ at: number; order: number; from: string; to: string; message: Message }> = [];
	#cut = new Set<string>();
	#order = 0;
	#nextWrite = 1;

	constructor(seed: number) {
		this.keepEntries = seed % 2 === 0 ? 24 : Infinity;
		this.random = mulberry(seed);
	}

	async add(id: string, bootstrap: boolean): Promise<Member> {
		const database = new Database(":memory:");
		database.exec(`
			CREATE TABLE bank (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, seen INTEGER NOT NULL DEFAULT 0);
			CREATE TABLE ledger (id INTEGER PRIMARY KEY, node TEXT NOT NULL, note TEXT);
			CREATE TABLE blobs (owner INTEGER NOT NULL, part INTEGER NOT NULL, body BLOB, mark INTEGER, PRIMARY KEY (owner, part)) WITHOUT ROWID;
		`);
		const member: Member = {
			id,
			database,
			store: undefined as unknown as SqliteLogStore,
			node: undefined as unknown as ClusterNode,
			up: false,
			run: 0,
			held: new Map(),
			stamps: new Map(),
			seen: new Map(),
		};
		this.members.set(id, member);
		await this.boot(member, bootstrap);
		return member;
	}

	async boot(member: Member, bootstrap = false): Promise<void> {
		member.store = new SqliteLogStore({ database: member.database, synchronous: "normal", maxEntryBytes: 2048, blobs: true, localColumns: LOCAL });
		member.node = new ClusterNode({
			id: member.id,
			store: member.store,
			transport: { send: (to, message) => this.#send(member, to, message) },
			clock: { now: () => this.now, wall: () => this.now },
			random: this.random,
			heartbeatInterval: 50,
			electionTimeout: 400,
			soloTimeout: 400,
			confirmTimeout: 4000,
			maxBatchBytes: 1500,
			keepEntries: this.keepEntries,
			bootstrap,
			onEvent: (event) => {
				if (event.type === "snapshot") this.installs += 1;
				if (event.type === "diverged") this.undone += 1;
			},
		});
		await member.node.start();
		member.up = true;
	}

	crash(member: Member): void {
		member.up = false;
		member.run += 1;
		member.stamps.clear();
		member.store.close();
		this.#queue = this.#queue.filter((item) => item.to !== member.id);
	}

	cut(a: string, b: string): void {
		this.#cut.add(`${a}>${b}`);
		this.#cut.add(`${b}>${a}`);
	}

	heal(): void {
		this.#cut.clear();
		this.lossy = false;
	}

	#send(from: Member, to: string, message: Message): void {
		if (!from.up || this.#cut.has(`${from.id}>${to}`)) return;
		if (this.lossy && this.random() < 0.1) return;
		const copies = this.lossy && this.random() < 0.05 ? 2 : 1;
		for (let copy = 0; copy < copies; copy += 1) {
			const delay = this.lossy ? 1 + Math.floor(this.random() * 60) : 1 + Math.floor(this.random() * 4);
			this.#queue.push({ at: this.now + delay, order: (this.#order += 1), from: from.id, to, message: structuredClone(message) });
		}
	}

	async run(duration: number): Promise<void> {
		const end = this.now + duration;
		while (this.now < end) {
			this.now += 10;
			const due = this.#queue.filter((item) => item.at <= this.now).sort((a, b) => a.at - b.at || a.order - b.order);
			this.#queue = this.#queue.filter((item) => item.at > this.now);
			for (const item of due) {
				const target = this.members.get(item.to);
				if (target?.up && !this.#cut.has(`${item.from}>${item.to}`)) await target.node.receive(item.from, item.message).catch(() => undefined);
			}
			for (const member of this.members.values()) {
				if (member.up) await member.node.tick().catch(() => undefined);
			}
			await new Promise<void>((resolve) => setImmediate(resolve));
		}
	}

	leader(): Member | undefined {
		return [...this.members.values()].find((member) => member.up && member.node.status().role === "leader");
	}

	write(member: Member): void {
		const write: Write = { id: (this.#nextWrite += 1), outcome: "pending" };
		this.writes.push(write);
		const kind = this.random();
		const from = 1 + Math.floor(this.random() * ACCOUNTS);
		const to = 1 + Math.floor(this.random() * ACCOUNTS);
		const amount = 1 + Math.floor(this.random() * 50);
		const rows = kind < 0.15 ? 20 + Math.floor(this.random() * 40) : 0;
		const victim = Math.floor(this.random() * write.id);
		const database = member.database;
		const store = member.store;
		const run = member.run;
		const node = {
			confirm: async (index: number, term: number): Promise<unknown> => {
				if (member.run !== run) throw new Error("The node stopped");
				return await member.node.confirm(index, term);
			},
		};
		store
			.write(node, () => {
				database.exec("BEGIN");
				try {
					database.prepare("INSERT INTO ledger (id, node, note) VALUES (?, ?, ?)").run(write.id, member.id, kind < 0.5 ? null : `note ${write.id}`);
					database.prepare("UPDATE bank SET balance = balance - ? WHERE id = ?").run(amount, from);
					for (let part = 0; part < rows; part += 1) {
						database.prepare("INSERT OR IGNORE INTO blobs (owner, part, body) VALUES (?, ?, ?)").run(write.id, part, new Uint8Array(64).fill(part));
					}
					if (kind > 0.85) database.prepare("DELETE FROM blobs WHERE owner = ?").run(victim);
					database.prepare("UPDATE bank SET balance = balance + ? WHERE id = ?").run(amount, to);
					database.exec("COMMIT");
				} catch (error) {
					database.exec("ROLLBACK");
					throw error;
				}
			})
			.then(
				() => {
					write.outcome = member.run === run ? "confirmed" : "unknown";
				},
				(error: unknown) => {
					const refused = error instanceof Error && /does not lead/u.test(error.message);
					write.outcome = refused || (error instanceof ClusterError && error.code === "discarded") ? "discarded" : "unknown";
				},
			);
	}

	touch(member: Member): void {
		const id = 1 + Math.floor(this.random() * ACCOUNTS);
		const owner = Math.floor(this.random() * (this.writes.length + 1));
		const row = member.database.prepare("SELECT seen FROM bank WHERE id = ?").all(id)[0] as { seen: number } | undefined;
		member.database.prepare("UPDATE blobs SET mark = ? WHERE owner = ?").run(this.now, owner);
		if (!row) {
			member.seen.delete(id);
			return;
		}
		const known = member.seen.get(id);
		if (known !== undefined && known !== row.seen) {
			throw new Error(`${member.id} holds ${row.seen} in a local column of account ${id}, where it wrote ${known} itself`);
		}
		member.database.prepare("UPDATE bank SET seen = seen + 1 WHERE id = ?").run(id);
		member.seen.set(id, row.seen + 1);
	}

	file(member: Member): void {
		const key = `file-${String(Math.floor(this.random() * 12)).padStart(2, "0")}`;
		const run = member.run;
		const index = member.store.blobs;
		const hash = new Uint8Array(32).map(() => Math.floor(this.random() * 256));
		const change = this.random() < 0.3 ? index.remove([key]) : index.set([{ key, size: 1 + Math.floor(this.random() * 1000), hash }], this.random() < 0.8);
		change.then((at) => (at && member.run === run ? member.node.confirm(at.index, at.term) : undefined)).catch(() => undefined);
	}

	async work(member: Member): Promise<void> {
		if (!member.up) return;
		const index = member.store.blobs;
		for (const task of await index.tasks(Number.MAX_SAFE_INTEGER, 500)) {
			if (task.key === null) {
				const state = await index.state();
				if (state.final < state.position) continue;
				const held = new Map<string, string | null>();
				for (const entry of await index.list("", 100_000)) held.set(entry.key, Buffer.from(entry.hash).toString("hex"));
				member.held = held;
				await index.finish(task.id);
				this.acted += 1;
				continue;
			}
			const view = await index.view(task.key);
			if (!view.task || view.task.id !== task.id) continue;
			let mark = member.stamps.get(task.key);
			if (!mark || mark.task !== task.id) {
				mark = { task: task.id, stamp: view.position };
				member.stamps.set(task.key, mark);
			}
			if (mark.stamp > view.position) mark.stamp = view.position;
			if (view.final < mark.stamp) continue;
			const open = member.database
				.prepare("SELECT idx FROM cluster_log WHERE idx > ? AND kind = 2 AND instr(CAST(data AS TEXT), ?) > 0 LIMIT 1")
				.all(view.final, `'${task.key}'`) as Array<{ idx: number }>;
			if (open.length > 0) throw new Error(`${member.id} acted on ${task.key} while entry ${open[0]!.idx} that changes it was not final`);
			const waiting = member.database
				.prepare("SELECT seq FROM cluster_pending WHERE instr(COALESCE(old, '') || COALESCE(new, ''), ?) > 0 LIMIT 1")
				.all(`'${task.key}'`);
			if (waiting.length > 0) throw new Error(`${member.id} acted on ${task.key} while a change to it was not recorded`);
			member.held.set(task.key, view.entry ? Buffer.from(view.entry.hash).toString("hex") : null);
			member.stamps.delete(task.key);
			await index.finish(task.id);
			this.acted += 1;
		}
	}

	check(): void {
		for (const member of this.members.values()) {
			const row = member.database.prepare("SELECT COALESCE(SUM(balance), 0) AS total, COUNT(*) AS n FROM bank").all()[0] as { total: number; n: number };
			if (row.n !== 0 && row.total !== TOTAL) throw new Error(`${member.id} holds half a transaction: the balances add up to ${row.total}`);
		}
	}
}

async function scenario(seed: number): Promise<{ confirmed: number; discarded: number; unknown: number; installs: number; undone: number; files: number }> {
	const cluster = new Cluster(seed);
	const ids = ["a", "b", "c"];
	const first = await cluster.add("a", true);
	await cluster.add("b", false);
	await cluster.add("c", false);
	await cluster.run(1000);
	const adding = first.node.addMember({ id: "b", kind: "node" }).then(() => first.node.addMember({ id: "c", kind: "node" }));
	await cluster.run(3000);
	await adding;
	const seeded = first.store.write(first.node, () => {
		const insert = first.database.prepare("INSERT INTO bank (id, balance) VALUES (?, 1000)");
		for (let id = 1; id <= ACCOUNTS; id += 1) insert.run(id);
	});
	await cluster.run(1000);
	await seeded;

	for (let round = 0; round < 60; round += 1) {
		const fault = cluster.random();
		const victim = cluster.members.get(ids[Math.floor(cluster.random() * ids.length)] as string) as Member;
		if (fault < 0.2 && victim.up) {
			cluster.crash(victim);
		} else if (fault < 0.35) {
			const other = ids[Math.floor(cluster.random() * ids.length)] as string;
			if (other !== victim.id) cluster.cut(victim.id, other);
		} else if (fault < 0.45) {
			cluster.lossy = true;
		} else if (fault < 0.55) {
			const leader = cluster.leader();
			if (leader) {
				leader.database.prepare("UPDATE bank SET balance = balance + 1 WHERE id = 1").run();
				leader.database.prepare("UPDATE bank SET balance = balance - 1 WHERE id = 2").run();
				if (cluster.random() < 0.5) cluster.crash(leader);
			}
		} else if (fault < 0.65) {
			const leader = cluster.leader();
			if (leader) {
				leader.node.compact(leader.node.status().commitIndex).catch(() => undefined);
			}
		} else if (fault < 0.75) {
			const leader = cluster.leader();
			if (leader) leader.node.transferLeadership().catch(() => undefined);
		} else if (fault < 0.9) {
			cluster.heal();
			for (const member of cluster.members.values()) {
				if (!member.up) await cluster.boot(member);
			}
		}
		const steps = 3 + Math.floor(cluster.random() * 8);
		for (let step = 0; step < steps; step += 1) {
			const writes = Math.floor(cluster.random() * 4);
			for (let count = 0; count < writes; count += 1) {
				const target = cluster.random() < 0.9 ? cluster.leader() : (cluster.members.get(ids[Math.floor(cluster.random() * ids.length)] as string) as Member);
				if (target?.up) cluster.write(target);
			}
			if (cluster.random() < 0.6) {
				const target = cluster.random() < 0.9 ? cluster.leader() : (cluster.members.get(ids[Math.floor(cluster.random() * ids.length)] as string) as Member);
				if (target?.up) cluster.file(target);
			}
			if (cluster.random() < 0.5) await cluster.work(cluster.members.get(ids[Math.floor(cluster.random() * ids.length)] as string) as Member);
			for (const member of cluster.members.values()) {
				if (member.up && cluster.random() < 0.7) cluster.touch(member);
			}
			await cluster.run(40 + Math.floor(cluster.random() * 120));
			cluster.check();
		}
	}

	cluster.heal();
	for (const member of cluster.members.values()) {
		if (!member.up) await cluster.boot(member);
	}
	await cluster.run(8000);
	const leader = cluster.leader();
	if (!leader) throw new Error("No leader after the faults ended");
	const last = leader.store.write(leader.node, () => {
		leader.database.prepare("INSERT INTO ledger (id, node, note) VALUES (0, ?, 'last')").run(leader.id);
	});
	await cluster.run(3000);
	await last;
	cluster.check();

	const expected = dump(leader.database);
	for (const member of cluster.members.values()) {
		if (member.store.lastIndex !== leader.store.lastIndex)
			throw new Error(`${member.id} ends at ${member.store.lastIndex}, the leader at ${leader.store.lastIndex}`);
		if (dump(member.database) !== expected) throw new Error(`${member.id} holds other rows than the leader`);
		for (const [id, known] of member.seen) {
			const row = member.database.prepare("SELECT seen FROM bank WHERE id = ?").all(id)[0] as { seen: number } | undefined;
			if (row?.seen !== known) throw new Error(`${member.id} ends with ${row?.seen} in a local column of account ${id}, where it wrote ${known} itself`);
		}
		const pending = member.database.prepare("SELECT COUNT(*) AS n FROM cluster_pending").all()[0] as { n: number };
		if (pending.n !== 0) throw new Error(`${member.id} still holds changes that were never recorded`);
		for (let pass = 0; pass < 3; pass += 1) await cluster.work(member);
		const state = await member.store.blobs.state();
		if (state.queued !== 0) throw new Error(`${member.id} still has ${state.queued} files on its list`);
		const index = new Map<string, string>();
		for (const entry of await member.store.blobs.list("", 100_000)) index.set(entry.key, Buffer.from(entry.hash).toString("hex"));
		for (const [key, hash] of index) {
			if (member.held.get(key) !== hash) throw new Error(`${member.id} never learned that ${key} changed`);
		}
		for (const [key, hash] of member.held) {
			if (hash !== null && index.get(key) !== hash) throw new Error(`${member.id} never learned that ${key} was removed`);
		}
	}
	const held = new Set((leader.database.prepare("SELECT id FROM ledger").all() as Array<{ id: number }>).map((row) => row.id));
	const touched = [...cluster.members.values()].reduce((sum, member) => sum + member.seen.size, 0);
	if (touched < ACCOUNTS) throw new Error(`Only ${touched} local values were written, too few to tell anything`);
	const counts = { confirmed: 0, discarded: 0, unknown: 0, installs: cluster.installs, undone: cluster.undone, files: cluster.acted };
	for (const write of cluster.writes) {
		if (write.outcome === "confirmed") {
			if (!held.has(write.id)) throw new Error(`Write ${write.id} was confirmed and is gone`);
			counts.confirmed += 1;
		} else if (write.outcome === "discarded") {
			if (held.has(write.id)) throw new Error(`Write ${write.id} was reported as discarded and is there`);
			counts.discarded += 1;
		} else {
			counts.unknown += 1;
		}
	}
	for (const member of cluster.members.values()) member.database.close();
	return counts;
}

describe("a cluster on SQLite under faults", () => {
	test(`${SEEDS} seeds end with the same rows on every node`, async () => {
		const totals = { confirmed: 0, discarded: 0, unknown: 0, installs: 0, undone: 0, files: 0 };
		for (let seed = FIRST_SEED; seed < FIRST_SEED + SEEDS; seed += 1) {
			let counts: Awaited<ReturnType<typeof scenario>>;
			try {
				counts = await scenario(seed);
			} catch (error) {
				throw new Error(`Seed ${seed}: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
			}
			totals.confirmed += counts.confirmed;
			totals.discarded += counts.discarded;
			totals.unknown += counts.unknown;
			totals.installs += counts.installs;
			totals.undone += counts.undone;
			totals.files += counts.files;
		}
		expect(totals.confirmed).toBeGreaterThan(SEEDS * 20);
		expect(totals.files).toBeGreaterThan(SEEDS * 20);
		if (process.env.CLUSTER_SQLITE_SEEDS) console.log(totals);
	}, 3_000_000);
});
