import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ClusterError, Witness } from "../src/cluster.ts";
import type { Message } from "../src/cluster.ts";
import { FileWitnessStore, loadIdentity, readRoster, writeRoster } from "../src/files.ts";
import { Mesh } from "../src/mesh.ts";
import type { Roster } from "../src/mesh.ts";

const folders: string[] = [];

function folder(): string {
	const made = mkdtempSync(join(tmpdir(), "cluster-files-"));
	folders.push(made);
	return made;
}

afterEach(() => {
	for (const made of folders.splice(0)) rmSync(made, { recursive: true, force: true });
});

describe("the witness file", () => {
	test("is empty at first and returns what was saved", async () => {
		const path = join(folder(), "witness.json");
		const store = new FileWitnessStore(path);
		expect(await store.load()).toBeNull();
		const state = { term: 4, votedFor: "a", generation: 1, lastTerm: 3, lastIndex: 90 };
		await store.save(state);
		expect(await new FileWitnessStore(path).load()).toEqual(state);
		expect(statSync(path).mode & 0o777).toBe(0o600);
	});

	test("keeps the last of many saves and leaves no other file behind", async () => {
		const made = folder();
		const store = new FileWitnessStore(join(made, "witness.json"));
		const saves = Array.from({ length: 40 }, (_, index) =>
			store.save({ term: index + 1, votedFor: null, generation: 0, lastTerm: index, lastIndex: index * 2 }),
		);
		await Promise.all(saves);
		expect(await store.load()).toEqual({ term: 40, votedFor: null, generation: 0, lastTerm: 39, lastIndex: 78 });
		expect(readdirSync(made)).toEqual(["witness.json"]);
	});

	test("refuses a damaged file instead of starting from nothing", async () => {
		const path = join(folder(), "witness.json");
		writeFileSync(path, '{"term": 4, "votedFor"');
		expect((await new FileWitnessStore(path).load().catch((error: unknown) => error)) as ClusterError).toMatchObject({ code: "invalid" });
		writeFileSync(path, '{"term": -1, "votedFor": null, "generation": 0, "lastTerm": 0, "lastIndex": 0}');
		expect((await new FileWitnessStore(path).load().catch((error: unknown) => error)) as ClusterError).toMatchObject({ code: "invalid" });
	});

	test("a witness remembers its vote across a restart", async () => {
		const path = join(folder(), "witness.json");
		const sent: Message[] = [];
		const start = async (): Promise<Witness> => {
			const witness = new Witness({ id: "w", store: new FileWitnessStore(path), transport: { send: (_to, message) => void sent.push(message) } });
			await witness.start();
			return witness;
		};
		const first = await start();
		await first.receive("a", { type: "vote", term: 3, generation: 0, lastIndex: 5, lastTerm: 2, transfer: true });
		expect(sent.at(-1)).toEqual({ type: "voteReply", term: 3, granted: true });
		const second = await start();
		expect(second.status()).toMatchObject({ term: 3, votedFor: "a" });
		await second.receive("b", { type: "vote", term: 3, generation: 0, lastIndex: 9, lastTerm: 2, transfer: true });
		expect(sent.at(-1)).toEqual({ type: "voteReply", term: 3, granted: false });
	});
});

describe("the identity file", () => {
	test("is created once and read back afterwards", async () => {
		const path = join(folder(), "identity.json");
		const first = await loadIdentity(path, "mail-1");
		const second = await loadIdentity(path);
		expect(second).toEqual(first);
		expect(statSync(path).mode & 0o777).toBe(0o600);
		expect(new Mesh({ id: "mail-1", identity: second }).fingerprint).toBe(first.fingerprint);
	});

	test("is refused when it is damaged or was tampered with", async () => {
		const path = join(folder(), "identity.json");
		const identity = await loadIdentity(path);
		const other = await loadIdentity(join(folder(), "identity.json"));
		writeFileSync(path, JSON.stringify({ ...identity, fingerprint: other.fingerprint }));
		expect((await loadIdentity(path).catch((error: unknown) => error)) as ClusterError).toMatchObject({ code: "invalid" });
		writeFileSync(path, readFileSync(path, "utf8").slice(0, 40));
		expect((await loadIdentity(path).catch((error: unknown) => error)) as ClusterError).toMatchObject({ code: "invalid" });
		writeFileSync(path, "{}");
		expect((await loadIdentity(path).catch((error: unknown) => error)) as ClusterError).toMatchObject({ code: "invalid" });
	});
});

describe("the roster file", () => {
	test("is missing at first, keeps the last roster and refuses damage", async () => {
		const path = join(folder(), "roster.json");
		expect(await readRoster(path)).toBeUndefined();
		const rosters: Roster[] = Array.from({ length: 10 }, (_, index) => ({
			generation: 0,
			index: index + 1,
			members: [{ id: "a", kind: "node", voter: true, address: "a.example.com:8026" }],
		}));
		await Promise.all(rosters.map((roster) => writeRoster(path, roster)));
		expect(await readRoster(path)).toEqual(rosters[9] as Roster);
		writeFileSync(path, '{"generation": 0, "index": 1, "members": [{}]}');
		expect((await readRoster(path).catch((error: unknown) => error)) as ClusterError).toMatchObject({ code: "invalid" });
	});
});
