import { describe, expect, test } from "bun:test";
import { ClusterError, MemoryLogStore, MemoryWitnessStore } from "../src/cluster.ts";
import type { ClusterConfig, Entry } from "../src/cluster.ts";

const config: ClusterConfig = { generation: 0, members: [{ id: "a", kind: "node", voter: true }] };

function data(...bytes: number[]): { kind: "data"; data: Uint8Array } {
	return { kind: "data", data: new Uint8Array(bytes) };
}

async function filled(count: number): Promise<MemoryLogStore> {
	const store = new MemoryLogStore();
	await store.appendLocal(1, [{ kind: "config", config }]);
	for (let i = 0; i < count; i += 1) await store.appendLocal(1, [data(i)]);
	return store;
}

describe("MemoryLogStore", () => {
	test("starts empty", async () => {
		const state = await new MemoryLogStore().open();
		expect(state).toEqual({
			hardState: { term: 0, votedFor: null, leading: false },
			snapshotIndex: 0,
			snapshotTerm: 0,
			snapshotConfig: null,
			lastIndex: 0,
			lastTerm: 0,
			configs: [],
			commitIndex: 0,
		});
	});

	test("numbers entries in order and reports memberships when it opens", async () => {
		const store = await filled(3);
		expect(store.lastIndex).toBe(4);
		expect(await store.tail()).toEqual({ lastIndex: 4, lastTerm: 1 });
		expect(await store.term(4)).toBe(1);
		expect(await store.term(5)).toBeUndefined();
		expect((await store.open()).configs).toEqual([{ index: 1, config }]);
		expect((await store.entries(2, 99, 1024)).map((entry) => entry.index)).toEqual([2, 3, 4]);
	});

	test("returns at least one entry however small the limit is", async () => {
		const store = await filled(3);
		expect((await store.entries(2, 4, 0)).map((entry) => entry.index)).toEqual([2]);
		expect((await store.entries(2, 4, 2)).map((entry) => entry.index)).toEqual([2, 3]);
	});

	test("refuses entries that leave a gap", async () => {
		const store = await filled(1);
		const entry: Entry = { index: 5, term: 1, kind: "noop" };
		expect(store.append([entry])).rejects.toThrow();
	});

	test("gives the same checksum to the same history and a different one to any other", async () => {
		const first = await filled(5);
		const second = await filled(5);
		expect(first.checksum()).toBe(second.checksum()!);
		expect(first.checksum(3)).toBe(second.checksum(3)!);
		await second.truncate(5);
		await second.appendLocal(2, [data(9)]);
		expect(second.checksum(4)).toBe(first.checksum(4)!);
		expect(second.checksum(5)).not.toBe(first.checksum(5)!);
		await second.truncate(5);
		await second.append([first.get(5)!, first.get(6)!]);
		expect(second.checksum()).toBe(first.checksum()!);
	});

	test("drops old entries and keeps where they ended", async () => {
		const store = await filled(5);
		const before = store.checksum();
		await store.compact(4, 1, config);
		expect(store.snapshotIndex).toBe(4);
		expect(store.get(4)).toBeUndefined();
		expect(await store.term(4)).toBe(1);
		expect(store.get(5)?.index).toBe(5);
		expect(store.checksum()).toBe(before!);
		const state = await store.open();
		expect(state.snapshotConfig).toEqual(config);
		expect(state.configs).toEqual([]);
		expect(store.truncate(3)).rejects.toThrow();
	});

	test("hands its state to another store with the entries that are not final yet", async () => {
		const restored: number[] = [];
		const source = new MemoryLogStore({ capture: () => new Uint8Array([7, 8]) });
		const target = new MemoryLogStore({ restore: (state) => void restored.push(...state) });
		await source.appendLocal(1, [{ kind: "config", config }, data(1), data(2), data(3)]);
		source.commit(2);
		const captured = await source.snapshot(2);
		expect(captured.index).toBe(2);
		expect(captured.entries.map((entry) => entry.index)).toEqual([3, 4]);

		await target.appendLocal(9, [data(99)]);
		await target.install({ ...captured, config });
		expect(restored).toEqual([7, 8]);
		expect(target.snapshotIndex).toBe(2);
		expect(target.lastIndex).toBe(4);
		expect(target.commitIndex).toBe(2);
		expect(target.checksum()).toBe(source.checksum()!);
		expect(target.checksum(2)).toBe(source.checksum(2)!);
		await target.truncate(4);
		expect(target.checksum()).toBe(source.checksum(3)!);
	});

	test("lets the application write only while its node leads", async () => {
		const store = new MemoryLogStore();
		expect(() => store.write(new Uint8Array([1]))).toThrow(ClusterError);
		await store.saveHardState({ term: 3, votedFor: "a", leading: true });
		expect(store.write(new Uint8Array([1]))).toEqual({ index: 1, term: 3 });
		await store.saveHardState({ term: 4, votedFor: null, leading: false });
		expect(() => store.write(new Uint8Array([2]))).toThrow(ClusterError);
		expect(store.hardState).toEqual({ term: 4, votedFor: null, leading: false });
	});

	test("remembers how far the log is final but never past its end", async () => {
		const store = await filled(3);
		store.commit(99);
		expect(store.commitIndex).toBe(4);
		await store.truncate(3);
		expect(store.commitIndex).toBe(2);
		store.commit(1);
		expect(store.commitIndex).toBe(2);
	});
});

describe("MemoryWitnessStore", () => {
	test("keeps a copy of what was saved", async () => {
		const store = new MemoryWitnessStore();
		expect(await store.load()).toBeNull();
		const state = { term: 2, votedFor: "a", generation: 0, lastTerm: 2, lastIndex: 9 };
		await store.save(state);
		state.term = 99;
		expect(await store.load()).toEqual({ term: 2, votedFor: "a", generation: 0, lastTerm: 2, lastIndex: 9 });
	});
});
