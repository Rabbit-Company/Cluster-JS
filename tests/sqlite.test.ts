import { afterEach, describe, expect, test } from "bun:test";
import { SQL } from "bun";
import { Database } from "bun:sqlite";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ClusterError, ClusterNode } from "../src/cluster.ts";
import type { ClusterConfig, Entry, Message } from "../src/cluster.ts";
import { SqliteLogStore, removeSqliteLog } from "../src/sqlite.ts";
import type { SqliteChange, SqliteLogStoreOptions } from "../src/sqlite.ts";

const SCHEMA = `
	CREATE TABLE accounts (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT NOT NULL UNIQUE, balance REAL, avatar BLOB, big INTEGER, note);
	CREATE TABLE folders (
		account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE ON UPDATE CASCADE,
		name TEXT NOT NULL,
		uid_next INTEGER NOT NULL DEFAULT 1,
		PRIMARY KEY (account_id, name)
	) WITHOUT ROWID;
	CREATE TABLE notes (body TEXT);
	CREATE TABLE trace (id INTEGER PRIMARY KEY, line TEXT);
`;

interface Replica {
	path: string;
	app: Database;
	own: Database;
	store: SqliteLogStore;
}

const folders: string[] = [];
const databases: Database[] = [];
const config: ClusterConfig = { generation: 0, members: [{ id: "a", kind: "node", voter: true }] };

afterEach(() => {
	for (const database of databases.splice(0)) database.close();
	for (const folder of folders.splice(0)) rmSync(folder, { recursive: true, force: true });
});

function connect(path: string): Database {
	const database = new Database(path);
	database.exec("PRAGMA journal_mode = WAL");
	database.exec("PRAGMA foreign_keys = ON");
	database.exec("PRAGMA busy_timeout = 0");
	databases.push(database);
	return database;
}

async function replica(options: Partial<SqliteLogStoreOptions> = {}, schema = SCHEMA): Promise<Replica> {
	const folder = mkdtempSync(join(tmpdir(), "cluster-sqlite-"));
	folders.push(folder);
	const path = join(folder, "app.db");
	const app = connect(path);
	app.exec(schema);
	const own = connect(path);
	const store = new SqliteLogStore({ database: own, exclude: ["trace"], synchronous: "normal", ...options });
	await store.open();
	return { path, app, own, store };
}

async function leader(options: Partial<SqliteLogStoreOptions> = {}, schema = SCHEMA): Promise<Replica> {
	const made = await replica(options, schema);
	await made.store.saveHardState({ term: 1, votedFor: "a", leading: true });
	return made;
}

function dump(database: Database, tables = ["accounts", "folders", "notes"]): Record<string, string[]> {
	const out: Record<string, string[]> = {};
	for (const table of tables) {
		const columns = (database.prepare(`PRAGMA table_info("${table}")`).all() as Array<{ name: string; pk: number }>).map((column) => column.name);
		if (table === "notes") columns.unshift("rowid");
		const line = columns.map((column) => `quote("${column}")`).join(" || ',' || ");
		out[table] = (database.prepare(`SELECT ${line} AS line FROM "${table}" ORDER BY line`).all() as Array<{ line: string }>).map((row) => row.line);
	}
	return out;
}

async function ship(from: Replica, to: Replica): Promise<Entry[]> {
	const entries = await from.store.entries(to.store.lastIndex + 1, from.store.lastIndex, Number.MAX_SAFE_INTEGER);
	await to.store.append(entries);
	return entries;
}

async function written(made: Replica, sql: string): Promise<{ index: number; term: number }> {
	const mark = made.store.mark();
	made.app.exec(sql);
	const entry = await made.store.flush(mark);
	if (!entry) throw new Error("Nothing was recorded");
	return entry;
}

describe("recording changes", () => {
	test("a follower refuses writes to copied tables and takes them on local ones", async () => {
		const made = await replica();
		expect(() => made.app.exec("INSERT INTO accounts (email) VALUES ('a@example.com')")).toThrow(/does not lead/u);
		made.app.exec("INSERT INTO trace (line) VALUES ('local')");
		expect(made.store.tables.sort()).toEqual(["accounts", "folders", "notes"]);
		expect(made.app.prepare("SELECT COUNT(*) AS n FROM accounts").all()).toEqual([{ n: 0 }]);
	});

	test("every kind of value reaches the follower exactly", async () => {
		const first = await leader();
		const second = await replica();
		const insert = first.app.prepare("INSERT INTO accounts (email, balance, avatar, big, note) VALUES (?, ?, ?, ?, ?)");
		const mark = first.store.mark();
		insert.run('it\'s "quoted"\n\u{1F407} ž', 0.1, new Uint8Array([0, 255, 39, 10]), 9_007_199_254_740_993n, null);
		insert.run("float@example.com", 1.7976931348623157e308, new Uint8Array(0), -9_223_372_036_854_775_808n, 5e-324);
		insert.run("mixed@example.com", -0.5, null, 0, "text in an untyped column");
		insert.run("int-in-real@example.com", 3, null, 42, 7);
		insert.run("real-in-any@example.com", null, null, null, 7.0);
		first.app.exec("INSERT INTO notes (body) VALUES ('no key'), (NULL), ('no key')");
		const entry = await first.store.flush(mark);
		expect(entry).toEqual({ index: 1, term: 1 });

		const shipped = await ship(first, second);
		expect(shipped).toHaveLength(1);
		expect(dump(second.app)).toEqual(dump(first.app));
		const types = "SELECT typeof(balance) || ',' || typeof(big) || ',' || typeof(note) || ',' || typeof(avatar) AS t FROM accounts ORDER BY id";
		expect(second.app.prepare(types).all()).toEqual(first.app.prepare(types).all());
		expect(second.app.prepare("SELECT CAST(big AS TEXT) AS big FROM accounts WHERE id = 1").all()).toEqual([{ big: "9007199254740993" }]);
	});

	test("updates, deletes, key changes and cascades are copied", async () => {
		const first = await leader();
		const second = await replica();
		await written(first, "INSERT INTO accounts (email, balance) VALUES ('a@example.com', 1), ('b@example.com', 2), ('c@example.com', 3)");
		await written(first, "INSERT INTO folders (account_id, name) VALUES (1, 'Inbox'), (1, 'Sent'), (2, 'Inbox'), (3, 'Inbox')");
		await written(first, "INSERT INTO notes (body) VALUES ('one'), ('two'), ('three')");
		await ship(first, second);

		await written(first, "UPDATE folders SET uid_next = uid_next + 5 WHERE name = 'Inbox'");
		await written(first, "UPDATE folders SET name = 'Archive' WHERE account_id = 1 AND name = 'Sent'");
		await written(first, "UPDATE accounts SET id = 30 WHERE id = 3");
		await written(first, "DELETE FROM accounts WHERE id = 2");
		await written(first, "DELETE FROM notes WHERE body = 'two'");
		await written(first, "UPDATE notes SET body = 'changed' WHERE body = 'three'");
		expect(first.app.prepare("SELECT COUNT(*) AS n FROM folders WHERE account_id = 2").all()).toEqual([{ n: 0 }]);
		await ship(first, second);
		expect(dump(second.app)).toEqual(dump(first.app));
	});

	test("one transaction is one entry, and a rollback leaves nothing", async () => {
		const first = await leader();
		const mark = first.store.mark();
		first.app.exec("BEGIN; INSERT INTO accounts (email) VALUES ('a@example.com'); INSERT INTO folders (account_id, name) VALUES (1, 'Inbox'); COMMIT");
		first.app.exec("BEGIN; INSERT INTO accounts (email) VALUES ('gone@example.com'); ROLLBACK");
		expect(await first.store.flush(mark)).toEqual({ index: 1, term: 1 });
		const again = first.store.mark();
		first.app.exec("BEGIN; INSERT INTO accounts (email) VALUES ('gone@example.com'); ROLLBACK");
		expect(await first.store.flush(again)).toBeNull();
		expect(first.store.lastIndex).toBe(1);
	});

	test("writers that wait together share one entry", async () => {
		const first = await leader();
		const one = first.store.mark();
		first.app.exec("INSERT INTO accounts (email) VALUES ('a@example.com')");
		const two = first.store.mark();
		first.app.exec("INSERT INTO accounts (email) VALUES ('b@example.com')");
		expect(await first.store.flush(two)).toEqual({ index: 1, term: 1 });
		expect(await first.store.flush(one)).toEqual({ index: 1, term: 1 });
		expect(first.store.lastIndex).toBe(1);
	});

	test("proposed data is refused, because the tables are the data", async () => {
		const first = await leader();
		const error = await first.store.appendLocal(1, [{ kind: "data", data: new Uint8Array(1) }]).catch((caught: unknown) => caught);
		expect((error as ClusterError).code).toBe("invalid");
		expect(await first.store.appendLocal(1, [{ kind: "noop" }, { kind: "config", config }])).toEqual([
			{ index: 1, term: 1, kind: "noop" },
			{ index: 2, term: 1, kind: "config", config },
		]);
	});

	test("it works with the application on Bun.SQL", async () => {
		const first = await leader();
		const second = await replica();
		const sql = new SQL(`sqlite://${first.path}`);
		try {
			const mark = first.store.mark();
			await sql.begin(async (tx) => {
				await tx`INSERT INTO accounts (email, balance) VALUES (${"a@example.com"}, ${12.5})`;
				await tx`INSERT INTO folders (account_id, name) VALUES (${1}, ${"Inbox"})`;
			});
			await sql`UPDATE folders SET uid_next = ${9} WHERE account_id = ${1}`;
			const entry = await first.store.flush(mark);
			expect(entry).toEqual({ index: 1, term: 1 });
			await ship(first, second);
			expect(dump(second.app)).toEqual(dump(first.app));
			await first.store.saveHardState({ term: 2, votedFor: null, leading: false });
			await expect(sql`INSERT INTO accounts (email) VALUES (${"b@example.com"})`).rejects.toThrow(/does not lead/u);
		} finally {
			await sql.close();
		}
	});
});

describe("losing the lead", () => {
	test("writes that were not recorded yet are undone and reported as discarded", async () => {
		const first = await leader();
		await written(first, "INSERT INTO accounts (email, balance) VALUES ('kept@example.com', 1)");
		const before = dump(first.app);
		const mark = first.store.mark();
		first.app.exec("INSERT INTO accounts (email) VALUES ('lost@example.com')");
		first.app.exec("UPDATE accounts SET balance = 99 WHERE id = 1");
		first.app.exec("INSERT INTO folders (account_id, name) VALUES (1, 'Inbox')");
		first.app.exec("DELETE FROM accounts WHERE id = 1");
		await first.store.saveHardState({ term: 2, votedFor: null, leading: false });
		expect(dump(first.app)).toEqual(before);
		const error = await first.store.flush(mark).catch((caught: unknown) => caught);
		expect((error as ClusterError).code).toBe("discarded");
		expect(first.store.lastIndex).toBe(1);
	});

	test("a writer whose changes were recorded by someone else learns that the outcome is open", async () => {
		const first = await leader();
		const mark = first.store.mark();
		first.app.exec("INSERT INTO accounts (email) VALUES ('a@example.com')");
		await first.store.flush(first.store.mark() - 1);
		await first.store.saveHardState({ term: 2, votedFor: null, leading: false });
		const error = await first.store.flush(mark).catch((caught: unknown) => caught);
		expect((error as ClusterError).code).toBe("unknown_outcome");
	});

	test("a writer learns of the loss even when the node leads again by then", async () => {
		const first = await leader();
		const mark = first.store.mark();
		first.app.exec("INSERT INTO accounts (email) VALUES ('lost@example.com')");
		await first.store.saveHardState({ term: 2, votedFor: null, leading: false });
		await first.store.saveHardState({ term: 3, votedFor: "a", leading: true });
		await first.store.appendLocal(3, [{ kind: "noop" }]);
		const error = await first.store.flush(mark).catch((caught: unknown) => caught);
		expect((error as ClusterError).code).toBe("discarded");
		const later = first.store.mark();
		first.app.exec("INSERT INTO accounts (email) VALUES ('kept@example.com')");
		expect(await first.store.flush(later)).toEqual({ index: 2, term: 3 });
		expect(dump(first.app).accounts).toHaveLength(1);
	});

	test("a crash between the write and the flush is undone at the next start", async () => {
		const first = await leader();
		await written(first, "INSERT INTO accounts (email) VALUES ('kept@example.com')");
		const before = dump(first.app);
		first.app.exec("INSERT INTO accounts (email) VALUES ('lost@example.com')");
		first.app.exec("UPDATE accounts SET email = 'changed@example.com' WHERE id = 1");

		const again = new SqliteLogStore({ database: connect(first.path), exclude: ["trace"], synchronous: "normal" });
		const state = await again.open();
		expect(state.hardState).toEqual({ term: 1, votedFor: "a", leading: false });
		expect(state.lastIndex).toBe(1);
		expect(dump(first.app)).toEqual(before);
		expect(() => first.app.exec("INSERT INTO accounts (email) VALUES ('late@example.com')")).toThrow(/does not lead/u);
	});
});

describe("the log", () => {
	test("entries that never became final are undone on the follower", async () => {
		const first = await leader();
		const second = await replica();
		await written(first, "INSERT INTO accounts (email, balance) VALUES ('a@example.com', 1), ('b@example.com', 2)");
		await written(first, "INSERT INTO folders (account_id, name) VALUES (1, 'Inbox'), (2, 'Inbox')");
		await ship(first, second);
		const before = dump(second.app);

		await written(first, "UPDATE accounts SET balance = balance * 10, email = email || '.org'");
		await written(first, "DELETE FROM accounts WHERE id = 2");
		await written(first, "INSERT INTO accounts (email) VALUES ('c@example.com')");
		await written(first, "UPDATE folders SET name = 'Moved', uid_next = 7 WHERE account_id = 1");
		await ship(first, second);
		expect(dump(second.app)).toEqual(dump(first.app));

		await second.store.truncate(3);
		expect(second.store.lastIndex).toBe(2);
		expect(dump(second.app)).toEqual(before);
		expect(await second.store.term(3)).toBeUndefined();

		await ship(first, second);
		expect(dump(second.app)).toEqual(dump(first.app));
	});

	test("a large transaction is split into entries that apply together", async () => {
		const first = await leader({ maxEntryBytes: 1024 });
		const second = await replica();
		const mark = first.store.mark();
		first.app.exec("BEGIN");
		const insert = first.app.prepare("INSERT INTO accounts (email, note) VALUES (?, ?)");
		for (let index = 0; index < 200; index += 1) insert.run(`user${index}@example.com`, "x".repeat(40));
		first.app.exec("COMMIT");
		const entry = (await first.store.flush(mark)) as { index: number; term: number };
		expect(entry.index).toBeGreaterThan(5);

		const all = await first.store.entries(1, entry.index, Number.MAX_SAFE_INTEGER);
		expect(all.every((item) => item.kind === "data")).toBe(true);
		await second.store.append(all.slice(0, -1));
		expect(dump(second.app).accounts).toHaveLength(0);
		expect(second.store.lastIndex).toBe(entry.index - 1);
		await second.store.append(all.slice(-1));
		expect(dump(second.app)).toEqual(dump(first.app));

		await second.store.truncate(4);
		expect(dump(second.app).accounts).toHaveLength(0);
		await second.store.append(all.slice(3));
		expect(dump(second.app)).toEqual(dump(first.app));
	});

	test("a transaction that a new leader cut short is never applied", async () => {
		const first = await leader({ maxEntryBytes: 1024 });
		const second = await replica();
		const third = await replica();
		const mark = first.store.mark();
		first.app.exec("BEGIN");
		const insert = first.app.prepare("INSERT INTO accounts (email, note) VALUES (?, ?)");
		for (let index = 0; index < 100; index += 1) insert.run(`user${index}@example.com`, "x".repeat(40));
		first.app.exec("COMMIT");
		const entry = (await first.store.flush(mark)) as { index: number; term: number };
		const all = await first.store.entries(1, entry.index, Number.MAX_SAFE_INTEGER);

		await second.store.append(all.slice(0, 3));
		await second.store.saveHardState({ term: 2, votedFor: "b", leading: true });
		expect(await second.store.appendLocal(2, [{ kind: "noop" }])).toEqual([{ index: 4, term: 2, kind: "noop" }]);
		await written(second, "INSERT INTO accounts (email) VALUES ('new@example.com')");
		expect(dump(second.app).accounts).toHaveLength(1);

		await ship(second, third);
		expect(dump(third.app)).toEqual(dump(second.app));

		await first.store.saveHardState({ term: 2, votedFor: null, leading: false });
		await first.store.truncate(4);
		expect(dump(first.app).accounts).toHaveLength(0);
		await ship(second, first);
		expect(dump(first.app)).toEqual(dump(second.app));
	});

	test("compaction keeps the entries of an unfinished transaction and the state survives a restart", async () => {
		const first = await leader({ maxEntryBytes: 1024 });
		const second = await replica();
		await first.store.appendLocal(1, [{ kind: "config", config }]);
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");
		const mark = first.store.mark();
		first.app.exec("BEGIN");
		const insert = first.app.prepare("INSERT INTO notes (body) VALUES (?)");
		for (let index = 0; index < 100; index += 1) insert.run("y".repeat(60));
		first.app.exec("COMMIT");
		const entry = (await first.store.flush(mark)) as { index: number; term: number };
		const all = await first.store.entries(1, entry.index, Number.MAX_SAFE_INTEGER);
		await second.store.append(all.slice(0, 5));
		second.store.commit(5);

		await second.store.compact(5, 1, config);
		expect(second.store.snapshotIndex).toBe(2);
		expect((await second.store.entries(1, 99, Number.MAX_SAFE_INTEGER)).map((item) => item.index)).toEqual([3, 4, 5]);

		const again = new SqliteLogStore({ database: connect(second.path), exclude: ["trace"], synchronous: "normal" });
		const state = await again.open();
		expect(state).toMatchObject({ snapshotIndex: 2, snapshotTerm: 1, snapshotConfig: config, lastIndex: 5, lastTerm: 1, configs: [], commitIndex: 5 });
		await again.append(all.slice(5));
		expect(dump(second.app)).toEqual(dump(first.app));
		expect((await again.open()).configs).toEqual([]);
	});

	test("a snapshot never starts in the middle of a transaction", async () => {
		const first = await leader({ maxEntryBytes: 1024 });
		const second = await replica();
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");
		const mark = first.store.mark();
		first.app.exec("BEGIN");
		const insert = first.app.prepare("INSERT INTO notes (body) VALUES (?)");
		for (let index = 0; index < 100; index += 1) insert.run("z".repeat(60));
		first.app.exec("COMMIT");
		const entry = (await first.store.flush(mark)) as { index: number; term: number };
		expect(entry.index).toBeGreaterThan(4);

		const snapshot = await first.store.snapshot(3);
		expect(snapshot.index).toBe(1);
		expect(snapshot.entries).toHaveLength(entry.index - 1);
		await second.store.install({ ...snapshot, config });
		expect(dump(second.app)).toEqual(dump(first.app));
		await second.store.truncate(4);
		expect(dump(second.app).notes).toHaveLength(0);
		expect(dump(second.app).accounts).toHaveLength(1);
	});

	test("a snapshot brings a node with other data in line", async () => {
		const first = await leader({ maxEntryBytes: 1024 });
		const second = await replica();
		await first.store.appendLocal(1, [{ kind: "config", config }]);
		await written(first, "INSERT INTO accounts (email, balance, avatar) VALUES ('a@example.com', 0.1, x'00ff'), ('b@example.com', NULL, NULL)");
		await written(first, "INSERT INTO folders (account_id, name) VALUES (1, 'Inbox')");
		await written(first, "INSERT INTO notes (body) VALUES ('kept')");
		await written(first, "DELETE FROM accounts WHERE id = 2");
		first.store.commit(3);

		await second.store.unlogged((database) => {
			database.exec("INSERT INTO accounts (email) VALUES ('stale@example.com')");
			database.exec("INSERT INTO notes (body) VALUES ('stale')");
		});
		second.app.exec("INSERT INTO trace (line) VALUES ('stays')");

		first.app.exec("INSERT INTO notes (body) VALUES ('written but not flushed')");
		const snapshot = await first.store.snapshot(3);
		expect(snapshot.index).toBe(3);
		expect(snapshot.entries.map((entry) => entry.index)).toEqual([4, 5, 6]);

		await second.store.install({ ...snapshot, config });
		expect(dump(second.app)).toEqual(dump(first.app));
		expect(second.app.prepare("SELECT line FROM trace").all()).toEqual([{ line: "stays" }]);
		expect(second.store.snapshotIndex).toBe(3);
		expect(second.store.lastIndex).toBe(6);
		expect(second.own.prepare("SELECT seq FROM sqlite_sequence WHERE name = 'accounts'").all()).toEqual([{ seq: 2 }]);

		await second.store.truncate(5);
		await ship(first, second);
		expect(dump(second.app)).toEqual(dump(first.app));
	});
});

async function transfer(from: Replica, to: Replica, maxBytes: number, between?: (round: number) => void | Promise<void>): Promise<number> {
	const reader = await from.store.openSnapshot(from.store.commitIndex);
	const writer = await to.store.beginInstall({ index: reader.index, term: reader.term, config });
	let pieces = 0;
	for (;;) {
		const piece = await reader.read(maxBytes);
		if (!piece) break;
		await writer.write(piece);
		pieces += 1;
		if (between) await between(pieces);
	}
	reader.close();
	await writer.finish();
	return pieces;
}

describe("a snapshot in pieces", () => {
	test("carries every table a few rows at a time", async () => {
		const first = await leader();
		const second = await replica();
		first.app.exec("BEGIN");
		const account = first.app.prepare("INSERT INTO accounts (email, balance, avatar, big, note) VALUES (?, ?, ?, ?, ?)");
		const folder = first.app.prepare("INSERT INTO folders (account_id, name, uid_next) VALUES (?, ?, ?)");
		const note = first.app.prepare("INSERT INTO notes (body) VALUES (?)");
		for (let index = 1; index <= 300; index += 1) {
			account.run(
				`user${index}@example.com`,
				index / 7,
				new Uint8Array([index % 256, 0, 255]),
				9007199254740000n + BigInt(index),
				index % 3 === 0 ? null : `it's ${index}`,
			);
			folder.run(index, "Inbox", index);
			folder.run(index, "Sent", 1);
			note.run(`note ${index}`);
		}
		first.app.exec("COMMIT");
		await first.store.flush(0);
		first.app.exec("DELETE FROM accounts WHERE id > 290");
		first.app.exec("DELETE FROM notes WHERE rowid % 5 = 0");
		await first.store.flush(0);
		first.store.commit(first.store.lastIndex);
		await second.store.unlogged((database) => database.exec("INSERT INTO accounts (email) VALUES ('stale@example.com')"));

		const pieces = await transfer(first, second, 2000);
		expect(pieces).toBeGreaterThan(20);
		expect(dump(second.app)).toEqual(dump(first.app));
		expect(second.store.snapshotIndex).toBe(first.store.lastIndex);
		expect(second.store.lastIndex).toBe(first.store.lastIndex);
		expect(second.own.prepare("SELECT seq FROM sqlite_sequence WHERE name = 'accounts'").all()).toEqual([{ seq: 300 }]);
		expect(() => second.app.exec("INSERT INTO notes (body) VALUES ('refused')")).toThrow(/does not lead/u);

		await written(first, "UPDATE accounts SET note = 'after' WHERE id = 1");
		await ship(first, second);
		expect(dump(second.app)).toEqual(dump(first.app));
	});

	test("ends with the leader's rows however the leader changed them meanwhile", async () => {
		const first = await leader({ maxEntryBytes: 1024 });
		const second = await replica();
		const third = await replica();
		first.app.exec("BEGIN");
		for (let index = 1; index <= 120; index += 1) {
			first.app.prepare("INSERT INTO accounts (email, balance) VALUES (?, ?)").run(`user${index}@example.com`, index);
			first.app.prepare("INSERT INTO folders (account_id, name) VALUES (?, 'Inbox')").run(index);
			first.app.prepare("INSERT INTO notes (body) VALUES (?)").run(`note ${index}`);
		}
		first.app.exec("COMMIT");
		await first.store.flush(0);
		first.store.commit(first.store.lastIndex);
		const point = first.store.lastIndex;

		let seed = 7;
		const random = (below: number): number => {
			seed = (seed * 1103515245 + 12345) & 0x7fffffff;
			return seed % below;
		};
		let fresh = 1000;
		const pieces = await transfer(first, second, 600, async (round) => {
			const id = 1 + random(120);
			const other = 1 + random(120);
			first.app.exec("BEGIN");
			first.app.exec(`UPDATE accounts SET balance = balance + 1, note = 'round ${round}' WHERE id = ${id}`);
			first.app.exec(`DELETE FROM accounts WHERE id = ${other} AND id <> ${id}`);
			first.app.exec(`INSERT INTO accounts (email) VALUES ('new${round}@example.com')`);
			first.app.exec(`UPDATE folders SET name = 'Moved ${round}' WHERE account_id = ${id} AND name = 'Inbox'`);
			first.app.exec(`UPDATE accounts SET email = 'swap-' || email WHERE id = ${1 + random(120)} AND email NOT LIKE 'swap-%'`);
			first.app.exec(`DELETE FROM notes WHERE rowid = ${1 + random(120)}`);
			first.app.exec(`INSERT INTO notes (rowid, body) VALUES (${(fresh += 1)}, 'late ${round}')`);
			first.app.exec(`UPDATE accounts SET id = ${(fresh += 1)} WHERE id = ${1 + random(120)}`);
			if (round % 4 === 0) {
				const rows = first.app.prepare("SELECT id, email FROM accounts ORDER BY id LIMIT 2").all() as Array<{ id: number; email: string }>;
				if (rows.length === 2) {
					first.app.exec(`UPDATE accounts SET email = 'parked' WHERE id = ${rows[0]!.id}`);
					first.app.prepare("UPDATE accounts SET email = ? WHERE id = ?").run(rows[0]!.email, rows[1]!.id);
					first.app.prepare("UPDATE accounts SET email = ? WHERE id = ?").run(rows[1]!.email, rows[0]!.id);
				}
			}
			first.app.exec("COMMIT");
			if (round % 3 !== 0) await first.store.flush(0);
		});
		expect(pieces).toBeGreaterThan(20);
		expect(first.store.lastIndex).toBeGreaterThan(point + 10);
		expect(second.store.snapshotIndex).toBe(point);
		expect(second.store.lastIndex).toBeGreaterThan(point + 10);

		const all = await first.store.entries(1, first.store.lastIndex, Number.MAX_SAFE_INTEGER);
		let keep = point + 6;
		while (all[keep - 1]!.kind === "data" && (all[keep - 1] as Entry & { kind: "data" }).data[0] === 2) keep += 1;
		expect(keep).toBeLessThan(second.store.lastIndex);
		await third.store.append(all.slice(0, keep));
		await second.store.truncate(keep + 1);
		expect(dump(second.app)).toEqual(dump(third.app));

		await first.store.flush(0);
		await ship(first, second);
		expect(dump(second.app)).toEqual(dump(first.app));
		expect(second.store.lastIndex).toBe(first.store.lastIndex);
		expect(first.own.prepare("SELECT COUNT(*) AS n FROM cluster_pending").all()).toEqual([{ n: 0 }]);
	});

	test("turns writes that were not recorded yet into entries", async () => {
		const first = await leader();
		const second = await replica();
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");
		first.store.commit(first.store.lastIndex);
		const point = first.store.lastIndex;
		first.app.exec("INSERT INTO notes (body) VALUES ('written but not flushed')");

		await transfer(first, second, 4096);
		expect(first.store.lastIndex).toBe(point + 1);
		expect(second.store.snapshotIndex).toBe(point);
		expect(second.store.lastIndex).toBe(point + 1);
		expect(dump(second.app)).toEqual(dump(first.app));
		await second.store.truncate(point + 1);
		expect(dump(second.app).notes).toEqual([]);
		expect(dump(second.app).accounts).toHaveLength(1);
	});

	test("shows nothing and blocks nobody until the last piece", async () => {
		const first = await leader();
		const second = await replica();
		for (let index = 0; index < 40; index += 1) first.app.exec(`INSERT INTO accounts (email) VALUES ('user${index}@example.com')`);
		await first.store.flush(0);
		first.store.commit(first.store.lastIndex);
		await second.store.unlogged((database) => database.exec("INSERT INTO accounts (email) VALUES ('old@example.com')"));
		const before = dump(second.app);

		const reader = await first.store.openSnapshot(first.store.commitIndex);
		const writer = await second.store.beginInstall({ index: reader.index, term: reader.term, config });
		for (;;) {
			const piece = await reader.read(500);
			if (!piece) break;
			await writer.write(piece);
			expect(dump(second.app)).toEqual(before);
			second.app.exec("INSERT INTO trace (line) VALUES ('local')");
			expect(second.store.lastIndex).toBe(0);
		}
		expect(existsSync(`${second.path}-cluster-snapshot`)).toBe(true);
		expect(await writer.finish()).toEqual({ lastIndex: first.store.lastIndex, lastTerm: 1 });
		expect(dump(second.app)).toEqual(dump(first.app));
		expect(existsSync(`${second.path}-cluster-snapshot`)).toBe(false);
		expect((second.app.prepare("SELECT COUNT(*) AS n FROM trace").all()[0] as { n: number }).n).toBeGreaterThan(3);
	});

	test("leaves the node as it was when the transfer is dropped", async () => {
		const first = await leader();
		const second = await replica();
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com'), ('b@example.com')");
		first.store.commit(first.store.lastIndex);
		await second.store.append([{ index: 1, term: 1, kind: "noop" }]);
		await second.store.unlogged((database) => database.exec("INSERT INTO notes (body) VALUES ('mine')"));
		const before = dump(second.app);

		const reader = await first.store.openSnapshot(first.store.commitIndex);
		const dropped = await second.store.beginInstall({ index: reader.index, term: reader.term, config });
		await dropped.write((await reader.read(4096)) as Uint8Array);
		await dropped.abort();
		await dropped.abort();
		expect(existsSync(`${second.path}-cluster-snapshot`)).toBe(false);
		expect(((await dropped.write(new Uint8Array([1])).catch((caught: unknown) => caught)) as ClusterError).code).toBe("failed");
		expect(((await dropped.finish().catch((caught: unknown) => caught)) as ClusterError).code).toBe("failed");

		const voted = await second.store.beginInstall({ index: reader.index, term: reader.term, config });
		await second.store.saveHardState({ term: 4, votedFor: "c", leading: false });
		expect(((await voted.finish().catch((caught: unknown) => caught)) as ClusterError).code).toBe("failed");

		const replaced = await second.store.beginInstall({ index: reader.index, term: reader.term, config });
		const next = await second.store.beginInstall({ index: reader.index, term: reader.term, config });
		expect(((await replaced.write(new Uint8Array([1])).catch((caught: unknown) => caught)) as ClusterError).code).toBe("failed");
		await next.abort();

		expect(dump(second.app)).toEqual(before);
		expect(second.store.lastIndex).toBe(1);
		expect(second.store.hardState).toEqual({ term: 4, votedFor: "c", leading: false });
		expect(await transfer(first, second, 4096)).toBeGreaterThan(0);
		expect(dump(second.app)).toEqual(dump(first.app));
	});

	test("refuses pieces that are not well formed and stays as it was", async () => {
		const first = await leader();
		const second = await replica();
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");
		await written(first, "INSERT INTO notes (body) VALUES ('one')");
		const reader = await first.store.openSnapshot(0);
		const pieces: Uint8Array[] = [];
		for (;;) {
			const piece = await reader.read(4096);
			if (!piece) break;
			pieces.push(piece);
		}
		const rows = pieces[0]!;
		const entries = pieces[pieces.length - 1]!;
		expect(rows[0]).toBe(1);
		expect(entries[0]).toBe(3);
		const text = (piece: Uint8Array): string => new TextDecoder().decode(piece.subarray(1));
		const bad: Uint8Array[][] = [
			[new Uint8Array([9, 1, 2])],
			[new TextEncoder().encode("\u0001not json")],
			[new TextEncoder().encode(`\u0001${text(rows).replace('"accounts"', '"missing"')}`)],
			[new TextEncoder().encode(`\u0001${text(rows).replace('"email"', '"nothing"')}`)],
			[new TextEncoder().encode(`\u0001${text(rows).replace("'a@example.com'", "a@example.com")}`)],
			[entries, rows],
			[entries.subarray(0, entries.length - 2)],
			[entries, entries],
		];
		for (const sequence of bad) {
			const writer = await second.store.beginInstall({ index: 0, term: 0, config });
			let failed: unknown;
			for (const piece of sequence) {
				failed = await writer.write(piece).catch((caught: unknown) => caught);
				if (failed) break;
			}
			expect(failed).toBeInstanceOf(Error);
			expect(((await writer.finish().catch((caught: unknown) => caught)) as ClusterError).code).toBe("failed");
		}
		expect(dump(second.app)).toEqual({ accounts: [], folders: [], notes: [] });
		expect(second.store.lastIndex).toBe(0);
		expect(existsSync(`${second.path}-cluster-snapshot`)).toBe(false);
	});

	test("carries rows without a key value, text keys and rows larger than a piece", async () => {
		const schema = `
			CREATE TABLE labels (name TEXT PRIMARY KEY COLLATE NOCASE, color TEXT);
			CREATE TABLE pairs (a TEXT, b INTEGER, body BLOB, PRIMARY KEY (a, b));
			CREATE TABLE files (id INTEGER PRIMARY KEY, body BLOB);
		`;
		const first = await leader({}, schema);
		const second = await replica({}, schema);
		first.app.exec("INSERT INTO labels (name, color) VALUES (NULL, 'none'), (NULL, 'also none'), ('b', 'blue'), ('A', 'amber'), ('c', 'cyan'), (42, 'number')");
		first.app.exec(
			"INSERT INTO pairs (a, b, body) VALUES ('x', 1, x'01'), ('x', NULL, x'02'), (NULL, 5, x'03'), ('y', -3, NULL), ('x', 2, x'04'), ('', 0, x'')",
		);
		const body = new Uint8Array(40_000).fill(7);
		for (let id = 1; id <= 6; id += 1) first.app.prepare("INSERT INTO files (id, body) VALUES (?, ?)").run(id, body);
		await first.store.flush(0);
		first.store.commit(first.store.lastIndex);

		const pieces = await transfer(first, second, 1024);
		expect(pieces).toBeGreaterThan(8);
		const tables = ["labels", "pairs", "files"];
		const lines = (database: Database, table: string): string[] =>
			(database.prepare(`SELECT * FROM "${table}"`).all() as Array<Record<string, unknown>>)
				.map((row) => JSON.stringify(Object.values(row).map((item) => (item instanceof Uint8Array ? `blob ${item.length}` : item))))
				.sort();
		for (const table of tables) expect(lines(second.app, table)).toEqual(lines(first.app, table));
		expect(lines(second.app, "labels")).toHaveLength(6);
		expect(lines(second.app, "pairs")).toHaveLength(6);
	});

	test("stops reading when the data changed in a way it cannot follow", async () => {
		const first = await leader();
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");
		const closed = await first.store.openSnapshot(0);
		closed.close();
		expect(((await closed.read(100).catch((caught: unknown) => caught)) as ClusterError).code).toBe("failed");

		const changed = await first.store.openSnapshot(0);
		first.app.exec("ALTER TABLE accounts ADD COLUMN extra TEXT");
		await first.store.refresh();
		expect(((await changed.read(100).catch((caught: unknown) => caught)) as ClusterError).code).toBe("failed");

		const lost = await first.store.openSnapshot(0);
		expect(await lost.read(100)).toBeInstanceOf(Uint8Array);
		first.app.exec("INSERT INTO notes (body) VALUES ('never recorded')");
		await first.store.saveHardState({ term: 2, votedFor: null, leading: false });
		expect(((await lost.read(100).catch((caught: unknown) => caught)) as ClusterError).code).toBe("failed");
	});

	test("removes what a crash in the middle of a transfer left behind", async () => {
		const first = await leader();
		const second = await replica();
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");
		const reader = await first.store.openSnapshot(0);
		const writer = await second.store.beginInstall({ index: reader.index, term: reader.term, config });
		await writer.write((await reader.read(4096)) as Uint8Array);
		expect(existsSync(`${second.path}-cluster-snapshot`)).toBe(true);
		second.own.close();

		const own = connect(second.path);
		const store = new SqliteLogStore({ database: own, exclude: ["trace"], synchronous: "normal" });
		await store.open();
		expect(existsSync(`${second.path}-cluster-snapshot`)).toBe(false);
		expect(dump(second.app)).toEqual({ accounts: [], folders: [], notes: [] });
	});
});

describe("schema changes", () => {
	test("a new column is recorded after a refresh and older entries still apply", async () => {
		const first = await leader();
		const second = await replica();
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");

		second.app.exec("ALTER TABLE accounts ADD COLUMN plan TEXT NOT NULL DEFAULT 'free'");
		await second.store.refresh();
		await ship(first, second);
		expect(second.app.prepare("SELECT email, plan FROM accounts").all()).toEqual([{ email: "a@example.com", plan: "free" }]);

		first.app.exec("ALTER TABLE accounts ADD COLUMN plan TEXT NOT NULL DEFAULT 'free'");
		await first.store.refresh();
		await written(first, "UPDATE accounts SET plan = 'paid'");
		await ship(first, second);
		expect(dump(second.app)).toEqual(dump(first.app));
	});

	test("a node that lacks a column or a table stops instead of guessing", async () => {
		const first = await leader();
		const second = await replica();
		first.app.exec("ALTER TABLE accounts ADD COLUMN plan TEXT");
		first.app.exec("CREATE TABLE labels (id INTEGER PRIMARY KEY, name TEXT)");
		await first.store.refresh();
		await written(first, "INSERT INTO accounts (email, plan) VALUES ('a@example.com', 'paid')");
		await written(first, "INSERT INTO labels (name) VALUES ('work')");
		const entries = await first.store.entries(1, 2, Number.MAX_SAFE_INTEGER);
		await expect(second.store.append(entries.slice(0, 1))).rejects.toThrow(/Upgrade this node/u);
		expect(second.store.lastIndex).toBe(0);
		expect(dump(second.app).accounts).toHaveLength(0);
		await expect(second.store.append(entries.slice(1).map((entry) => ({ ...entry, index: 1 })))).rejects.toThrow(/Upgrade this node/u);
	});

	test("a migration can drop a column", async () => {
		const first = await leader();
		await written(first, "INSERT INTO accounts (email, note) VALUES ('a@example.com', 'old')");
		expect(() => first.app.exec("ALTER TABLE accounts DROP COLUMN note")).toThrow();
		await first.store.migrate(() => {
			first.app.exec("ALTER TABLE accounts DROP COLUMN note");
		});
		const entry = await written(first, "UPDATE accounts SET balance = 5");
		const [last] = await first.store.entries(entry.index, entry.index, Number.MAX_SAFE_INTEGER);
		expect(new TextDecoder().decode((last as Entry & { kind: "data" }).data.subarray(1))).not.toContain("note");
	});

	test("tables can be named one by one", async () => {
		const first = await leader({ tables: ["accounts"], exclude: undefined });
		expect(first.store.tables).toEqual(["accounts"]);
		first.app.exec("INSERT INTO notes (body) VALUES ('local')");
		expect(await first.store.flush(0)).toBeNull();
		const folder = mkdtempSync(join(tmpdir(), "cluster-sqlite-"));
		folders.push(folder);
		const store = new SqliteLogStore({ database: connect(join(folder, "app.db")), tables: ["missing"] });
		await expect(store.open()).rejects.toThrow(ClusterError);
	});
});

const LOCAL = { accounts: ["note", "big"], folders: ["uid_next"], notes: ["seen"] };
const LOCAL_SCHEMA = SCHEMA.replace("CREATE TABLE notes (body TEXT);", "CREATE TABLE notes (body TEXT, seen INTEGER);");

function rows(database: Database, sql: string): unknown[] {
	return database.prepare(sql).all();
}

describe("local columns", () => {
	test("a write to local columns alone is taken on every node and never recorded", async () => {
		const first = await leader({ localColumns: LOCAL }, LOCAL_SCHEMA);
		const second = await replica({ localColumns: LOCAL }, LOCAL_SCHEMA);
		await written(first, "INSERT INTO accounts (email, balance, note) VALUES ('a@example.com', 1, 'seed')");
		await ship(first, second);

		const mark = first.store.mark();
		first.app.exec("UPDATE accounts SET note = 'leader', big = 7 WHERE id = 1");
		expect(await first.store.flush(mark)).toBeNull();
		expect(first.store.lastIndex).toBe(1);

		second.app.exec("UPDATE accounts SET note = 'follower', big = big IS NULL WHERE id = 1");
		second.app.exec("INSERT INTO accounts (id, email) VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET big = 9");
		expect(rows(second.app, "SELECT balance, note, big FROM accounts")).toEqual([{ balance: 1, note: "follower", big: 9 }]);
		expect(() => second.app.exec("UPDATE accounts SET balance = 2")).toThrow(/does not lead/u);
		expect(() => second.app.exec("UPDATE accounts SET note = 'both', balance = 2")).toThrow(/does not lead/u);
		expect(() => second.app.exec("DELETE FROM accounts")).toThrow(/does not lead/u);
		expect(rows(second.app, "SELECT balance, note FROM accounts")).toEqual([{ balance: 1, note: "follower" }]);
	});

	test("a new row starts with the leader's values, and later changes of the leader leave them alone", async () => {
		const first = await leader({ localColumns: LOCAL }, LOCAL_SCHEMA);
		const second = await replica({ localColumns: LOCAL }, LOCAL_SCHEMA);
		await written(first, "INSERT INTO accounts (email, balance, note, big) VALUES ('a@example.com', 1, 'seed', 5)");
		await written(first, "INSERT INTO folders (account_id, name, uid_next) VALUES (1, 'Inbox', 40)");
		await written(first, "INSERT INTO notes (body, seen) VALUES ('hello', 3)");
		await ship(first, second);
		expect(rows(second.app, "SELECT note, big FROM accounts")).toEqual([{ note: "seed", big: 5 }]);
		expect(rows(second.app, "SELECT uid_next FROM folders")).toEqual([{ uid_next: 40 }]);
		expect(rows(second.app, "SELECT seen FROM notes")).toEqual([{ seen: 3 }]);

		second.app.exec("UPDATE accounts SET note = 'mine', big = 6; UPDATE folders SET uid_next = 41; UPDATE notes SET seen = 4");
		await written(first, "UPDATE accounts SET balance = 2, note = 'leader', big = 8");
		await written(first, "UPDATE folders SET name = 'Archive', uid_next = 99");
		await written(first, "UPDATE notes SET body = 'changed', seen = 100");
		await ship(first, second);
		expect(rows(first.app, "SELECT balance, note, big FROM accounts")).toEqual([{ balance: 2, note: "leader", big: 8 }]);
		expect(rows(second.app, "SELECT balance, note, big FROM accounts")).toEqual([{ balance: 2, note: "mine", big: 6 }]);
		expect(rows(second.app, "SELECT name, uid_next FROM folders")).toEqual([{ name: "Archive", uid_next: 41 }]);
		expect(rows(second.app, "SELECT body, seen FROM notes")).toEqual([{ body: "changed", seen: 4 }]);
	});

	test("a row that arrives again keeps the local columns the node already holds", async () => {
		const first = await leader({ localColumns: LOCAL }, LOCAL_SCHEMA);
		const second = await replica({ localColumns: LOCAL }, LOCAL_SCHEMA);
		await second.store.unlogged((database) => {
			database.exec("INSERT INTO accounts (id, email, balance, note) VALUES (1, 'old@example.com', 0, 'mine')");
		});
		await written(first, "INSERT INTO accounts (email, balance, note) VALUES ('a@example.com', 1, 'seed')");
		await ship(first, second);
		expect(rows(second.app, "SELECT email, balance, note FROM accounts")).toEqual([{ email: "a@example.com", balance: 1, note: "mine" }]);
	});

	test("taking changes back leaves local columns alone", async () => {
		const first = await leader({ localColumns: LOCAL }, LOCAL_SCHEMA);
		const second = await replica({ localColumns: LOCAL }, LOCAL_SCHEMA);
		await written(first, "INSERT INTO accounts (email, balance, note) VALUES ('a@example.com', 1, 'seed')");
		await ship(first, second);
		await written(first, "UPDATE accounts SET balance = 2");
		await ship(first, second);
		second.app.exec("UPDATE accounts SET note = 'mine'");
		await second.store.truncate(2);
		expect(rows(second.app, "SELECT balance, note FROM accounts")).toEqual([{ balance: 1, note: "mine" }]);

		first.app.exec("UPDATE accounts SET balance = 3, note = 'kept'");
		first.app.exec("UPDATE accounts SET note = 'kept twice'");
		await first.store.saveHardState({ term: 2, votedFor: null, leading: false });
		expect(rows(first.app, "SELECT balance, note FROM accounts")).toEqual([{ balance: 2, note: "kept twice" }]);
	});

	for (const pieces of [false, true]) {
		test(`a snapshot ${pieces ? "in pieces " : ""}keeps the local columns of rows the node already holds`, async () => {
			const first = await leader({ localColumns: LOCAL }, LOCAL_SCHEMA);
			const second = await replica({ localColumns: LOCAL }, LOCAL_SCHEMA);
			await first.store.appendLocal(1, [{ kind: "config", config }]);
			await written(first, "INSERT INTO accounts (email, balance, note) VALUES ('a@example.com', 1, 'seed a'), ('b@example.com', 2, 'seed b')");
			await written(first, "INSERT INTO folders (account_id, name, uid_next) VALUES (1, 'Inbox', 10), (2, 'Inbox', 20)");
			await written(first, "INSERT INTO notes (body, seen) VALUES ('one', 1), ('two', 2)");
			first.store.commit(4);

			await second.store.unlogged((database) => {
				database.exec("INSERT INTO accounts (id, email, balance, note) VALUES (1, 'old@example.com', 0, 'mine'), (7, 'gone@example.com', 0, 'gone')");
				database.exec("INSERT INTO folders (account_id, name, uid_next) VALUES (2, 'Inbox', 77)");
				database.exec("INSERT INTO notes (rowid, body, seen) VALUES (2, 'old', 55)");
			});

			if (pieces) await transfer(first, second, 64);
			else await second.store.install({ ...(await first.store.snapshot(4)), config });

			expect(rows(second.app, "SELECT id, email, balance, note FROM accounts ORDER BY id")).toEqual([
				{ id: 1, email: "a@example.com", balance: 1, note: "mine" },
				{ id: 2, email: "b@example.com", balance: 2, note: "seed b" },
			]);
			expect(rows(second.app, "SELECT account_id, uid_next FROM folders ORDER BY account_id")).toEqual([
				{ account_id: 1, uid_next: 10 },
				{ account_id: 2, uid_next: 77 },
			]);
			expect(rows(second.app, "SELECT rowid, body, seen FROM notes ORDER BY rowid")).toEqual([
				{ rowid: 1, body: "one", seen: 1 },
				{ rowid: 2, body: "two", seen: 55 },
			]);
			second.app.exec("UPDATE accounts SET note = 'still local'");
			expect(() => second.app.exec("UPDATE accounts SET balance = 9")).toThrow(/does not lead/u);
		});
	}

	test("a key column cannot be local, and names that match nothing are skipped", async () => {
		const made = await replica({ localColumns: { missing: ["x"], accounts: ["nope", "note"] } });
		made.app.exec("UPDATE accounts SET note = 'fine'");
		for (const localColumns of [{ accounts: ["id"] }, { folders: ["name"] }] as Array<Record<string, string[]>>) {
			const folder = mkdtempSync(join(tmpdir(), "cluster-sqlite-"));
			folders.push(folder);
			const database = connect(join(folder, "app.db"));
			database.exec(SCHEMA);
			const store = new SqliteLogStore({ database, localColumns });
			await expect(store.open()).rejects.toThrow(/primary key/u);
		}
	});

	test("a column becomes local or copied again when the option changes", async () => {
		const first = await leader();
		await written(first, "INSERT INTO accounts (email, note) VALUES ('a@example.com', 'copied')");
		first.store.close();
		const again = new SqliteLogStore({ database: first.own, exclude: ["trace"], localColumns: { accounts: ["note"] } });
		await again.open();
		await again.saveHardState({ term: 2, votedFor: "a", leading: true });
		const mark = again.mark();
		first.app.exec("UPDATE accounts SET note = 'local now'");
		expect(await again.flush(mark)).toBeNull();
		first.app.exec("UPDATE accounts SET balance = 4");
		expect(await again.flush(mark)).not.toBeNull();
	});
});

describe("telling the application what changed", () => {
	test("changes of the leader are reported with their keys once they are visible", async () => {
		const first = await leader();
		const seen: SqliteChange[] = [];
		const visible: unknown[] = [];
		const second = await replica({
			onChange: (change) => {
				seen.push(change);
				visible.push(second.app.prepare("SELECT COUNT(*) AS n FROM accounts").all());
			},
		});
		const told: SqliteChange[] = [];
		first.store.subscribe((change) => told.push(change));

		await written(first, "INSERT INTO accounts (email, big) VALUES ('a@example.com', 1), ('b@example.com', 2)");
		await written(first, "INSERT INTO folders (account_id, name) VALUES (1, 'In''box'); INSERT INTO notes (body) VALUES ('n')");
		await ship(first, second);
		expect(seen).toEqual([
			{
				cause: "applied",
				tables: ["accounts", "folders", "notes"],
				rows: [
					{ table: "accounts", op: "insert", key: [1] },
					{ table: "accounts", op: "insert", key: [2] },
					{ table: "folders", op: "insert", key: [1, "In'box"] },
					{ table: "notes", op: "insert", key: [1] },
				],
			},
		]);
		expect(visible).toEqual([[{ n: 2 }]]);

		seen.length = 0;
		await written(first, "UPDATE accounts SET balance = 5 WHERE id = 1; UPDATE accounts SET id = 9007199254740993 WHERE id = 2; DELETE FROM notes");
		await ship(first, second);
		expect(seen).toEqual([
			{
				cause: "applied",
				tables: ["accounts", "notes"],
				rows: [
					{ table: "accounts", op: "update", key: [1] },
					{ table: "accounts", op: "delete", key: [2] },
					{ table: "accounts", op: "insert", key: [9_007_199_254_740_993n] },
					{ table: "notes", op: "delete", key: [1] },
				],
			},
		]);
		expect(told).toEqual([]);
	});

	test("changes that are taken back are reported, on a follower and on a leader that lost the lead", async () => {
		const first = await leader();
		const second = await replica();
		const seen: SqliteChange[] = [];
		const stop = second.store.subscribe((change) => seen.push(change));
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");
		await written(first, "UPDATE accounts SET balance = 1; INSERT INTO accounts (email) VALUES ('b@example.com')");
		await ship(first, second);
		seen.length = 0;
		await second.store.truncate(2);
		expect(seen).toEqual([
			{
				cause: "undone",
				tables: ["accounts"],
				rows: [
					{ table: "accounts", op: "delete", key: [2] },
					{ table: "accounts", op: "update", key: [1] },
				],
			},
		]);
		stop();
		await second.store.truncate(1);
		expect(seen.length).toBe(1);

		const lost: SqliteChange[] = [];
		first.store.subscribe(() => {
			throw new Error("a listener that fails");
		});
		first.store.subscribe((change) => lost.push(change));
		first.app.exec("DELETE FROM accounts WHERE id = 1");
		await first.store.saveHardState({ term: 2, votedFor: null, leading: false });
		expect(lost).toEqual([{ cause: "undone", tables: ["accounts"], rows: [{ table: "accounts", op: "insert", key: [1] }] }]);
		await first.store.saveHardState({ term: 3, votedFor: null, leading: false });
		expect(lost.length).toBe(1);
	});

	test("a crash between the write and the flush is reported at the next start", async () => {
		const first = await leader();
		first.app.exec("INSERT INTO accounts (email) VALUES ('a@example.com')");
		first.store.close();
		const seen: SqliteChange[] = [];
		const again = new SqliteLogStore({ database: first.own, exclude: ["trace"], onChange: (change) => seen.push(change) });
		await again.open();
		expect(seen).toEqual([{ cause: "undone", tables: ["accounts"], rows: [{ table: "accounts", op: "delete", key: [1] }] }]);
	});

	for (const pieces of [false, true]) {
		test(`a snapshot ${pieces ? "in pieces " : ""}is reported as one change of every table`, async () => {
			const first = await leader();
			const second = await replica();
			const seen: SqliteChange[] = [];
			second.store.subscribe((change) => seen.push(change));
			await first.store.appendLocal(1, [{ kind: "config", config }]);
			await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");
			first.store.commit(2);
			await written(first, "INSERT INTO accounts (email) VALUES ('b@example.com')");
			if (pieces) await transfer(first, second, 64);
			else await second.store.install({ ...(await first.store.snapshot(2)), config });
			expect(seen.map((change) => ({ ...change, tables: change.tables.toSorted() }))).toEqual([
				{ cause: "snapshot", tables: ["accounts", "folders", "notes"], rows: [] },
			]);
			expect(dump(second.app)).toEqual(dump(first.app));
		});
	}
});

describe("leaving the cluster", () => {
	test("a database without the store's tables and triggers takes writes again and can start over", async () => {
		const made = await leader({ blobs: true });
		await written(made, "INSERT INTO accounts (email) VALUES ('kept@example.com')");
		made.app.exec("INSERT INTO accounts (email) VALUES ('never-flushed@example.com')");
		made.store.close();

		expect(removeSqliteLog(made.app)).toBe(true);
		expect(made.app.prepare("SELECT name FROM sqlite_master WHERE name LIKE 'cluster!_%' ESCAPE '!'").all()).toEqual([]);
		made.app.exec("INSERT INTO accounts (email) VALUES ('alone@example.com')");
		expect(made.app.prepare("SELECT email FROM accounts ORDER BY id").all()).toEqual([
			{ email: "kept@example.com" },
			{ email: "never-flushed@example.com" },
			{ email: "alone@example.com" },
		]);
		expect(removeSqliteLog(made.app)).toBe(false);

		const again = new SqliteLogStore({ database: made.own, exclude: ["trace"], synchronous: "normal" });
		const state = await again.open();
		expect(state.lastIndex).toBe(0);
		expect(state.hardState.term).toBe(0);
		expect(made.app.prepare("SELECT COUNT(*) AS n FROM accounts").all()).toEqual([{ n: 3 }]);
		again.close();
	});

	test("a follower that leaves no longer refuses writes", async () => {
		const made = await replica();
		expect(() => made.app.exec("INSERT INTO accounts (email) VALUES ('refused@example.com')")).toThrow(/does not lead/u);
		made.store.close();
		expect(removeSqliteLog(made.app)).toBe(true);
		made.app.exec("INSERT INTO accounts (email) VALUES ('alone@example.com')");
		expect(made.app.prepare("SELECT email FROM accounts").all()).toEqual([{ email: "alone@example.com" }]);
	});
});

describe("sharing the file", () => {
	test("the store waits for the application's open transaction", async () => {
		const first = await leader();
		const second = await replica();
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");
		second.app.exec("BEGIN IMMEDIATE");
		second.app.exec("INSERT INTO trace (line) VALUES ('busy')");
		let done = false;
		const shipping = ship(first, second).then(() => {
			done = true;
		});
		await new Promise((resolve) => setTimeout(resolve, 50));
		expect(done).toBe(false);
		second.app.exec("COMMIT");
		await shipping;
		expect(dump(second.app)).toEqual(dump(first.app));
	});

	test("the store gives up when the file stays locked", async () => {
		const first = await leader();
		const second = await replica({ busyTimeout: 60 });
		await written(first, "INSERT INTO accounts (email) VALUES ('a@example.com')");
		second.app.exec("BEGIN IMMEDIATE");
		await expect(ship(first, second)).rejects.toThrow();
		second.app.exec("ROLLBACK");
	});
});

interface Running {
	id: string;
	made: Replica;
	node: ClusterNode;
	up: boolean;
	timer: ReturnType<typeof setInterval>;
}

describe("a cluster on SQLite", () => {
	const nodes = new Map<string, Running>();
	const start = async (id: string, bootstrap: boolean, schema = SCHEMA): Promise<Running> => {
		const made = await replica({}, schema);
		const node = new ClusterNode({
			id,
			store: made.store,
			transport: {
				send: (to, message: Message) => {
					const target = nodes.get(to);
					const self = nodes.get(id);
					if (target?.up && self?.up) setTimeout(() => void target.node.receive(id, structuredClone(message)).catch(() => undefined), 1);
				},
			},
			heartbeatInterval: 20,
			electionTimeout: 200,
			soloTimeout: 200,
			bootstrap,
		});
		await node.start();
		const running: Running = { id, made, node, up: true, timer: setInterval(() => void node.tick().catch(() => undefined), 5) };
		nodes.set(id, running);
		return running;
	};
	const until = async (check: () => boolean, what: string): Promise<void> => {
		const deadline = Date.now() + 10_000;
		while (!check()) {
			if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
			await new Promise((resolve) => setTimeout(resolve, 5));
		}
	};

	afterEach(() => {
		for (const running of nodes.values()) clearInterval(running.timer);
		nodes.clear();
	});

	test("rows that were there before the cluster started reach a node that joins, and its own old rows go", async () => {
		const a = await start(
			"a",
			true,
			`${SCHEMA} INSERT INTO accounts (email, balance) VALUES ('first@example.com', 1), ('second@example.com', 2); INSERT INTO notes (body) VALUES ('kept');`,
		);
		const b = await start("b", false, `${SCHEMA} INSERT INTO accounts (email) VALUES ('stale@example.com'); INSERT INTO notes (body) VALUES ('stale');`);
		expect(a.node.status().snapshotIndex).toBe(1);
		await until(() => a.node.status().role === "leader", "the first leader");
		await a.made.store.write(a.node, () => {
			a.made.app.exec("UPDATE accounts SET balance = balance + 10 WHERE email = 'first@example.com'");
		});
		await a.node.addMember({ id: "b", kind: "node" });
		await until(() => b.made.store.lastIndex === a.made.store.lastIndex, "the copy");
		expect(dump(b.made.app)).toEqual(dump(a.made.app));
		expect(JSON.stringify(dump(b.made.app))).toContain("first@example.com");
		await a.made.store.write(a.node, () => {
			a.made.app.exec("DELETE FROM accounts WHERE email = 'second@example.com'");
		});
		await until(() => b.made.store.lastIndex === a.made.store.lastIndex, "the next change");
		expect(dump(b.made.app)).toEqual(dump(a.made.app));
		expect(JSON.stringify(dump(b.made.app))).not.toContain("stale");
	}, 30_000);

	test("writes reach every node, survive a failover and an old leader falls back in line", async () => {
		const a = await start("a", true);
		const b = await start("b", false);
		const c = await start("c", false);
		await until(() => a.node.status().role === "leader", "the first leader");
		await a.node.addMember({ id: "b", kind: "node" });
		await a.node.addMember({ id: "c", kind: "node" });
		await until(() => a.node.status().config.members.filter((member) => member.voter).length === 3, "three voters");

		await a.made.store.write(a.node, () => {
			a.made.app.exec("INSERT INTO accounts (email, balance) VALUES ('a@example.com', 10), ('b@example.com', 20)");
			a.made.app.exec("INSERT INTO folders (account_id, name) VALUES (1, 'Inbox'), (2, 'Inbox')");
		});
		await Promise.all(
			Array.from({ length: 20 }, (_, index) =>
				a.made.store.write(a.node, () => {
					a.made.app.prepare("UPDATE folders SET uid_next = uid_next + 1 WHERE account_id = ?").run((index % 2) + 1);
				}),
			),
		);
		await until(() => [b, c].every((item) => item.made.store.lastIndex === a.made.store.lastIndex), "every copy");
		expect(dump(b.made.app)).toEqual(dump(a.made.app));
		expect(dump(c.made.app)).toEqual(dump(a.made.app));
		expect(() => b.made.app.exec("DELETE FROM accounts")).toThrow(/does not lead/u);

		a.up = false;
		a.made.app.exec("INSERT INTO accounts (email) VALUES ('never-confirmed@example.com')");
		const lost = await a.made.store.flush(0);
		expect(lost).not.toBeNull();
		await until(() => [b, c].some((item) => item.node.status().role === "leader"), "a new leader");
		const next = [b, c].find((item) => item.node.status().role === "leader") as Running;
		await next.made.store.write(next.node, () => {
			next.made.app.exec("UPDATE accounts SET balance = balance + 1");
			next.made.app.exec("INSERT INTO accounts (email) VALUES ('after@example.com')");
		});

		a.up = true;
		await until(() => a.made.store.lastIndex === next.made.store.lastIndex && a.node.status().role === "follower", "the old leader to follow");
		await until(() => JSON.stringify(dump(a.made.app)) === JSON.stringify(dump(next.made.app)), "the old leader to hold the same rows");
		expect(JSON.stringify(dump(a.made.app))).not.toContain("never-confirmed");
		expect(dump(b.made.app)).toEqual(dump(c.made.app));
	}, 30_000);
});
