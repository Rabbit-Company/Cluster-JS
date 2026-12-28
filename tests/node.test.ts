import { describe, expect, test } from "bun:test";
import { ClusterError, ClusterNode, isMessage, MemoryLogStore } from "../src/cluster.ts";
import type { AppendMessage, ClusterConfig, ClusterEvent, ClusterNodeOptions, Entry, Member, Message } from "../src/cluster.ts";

interface Harness {
	node: ClusterNode;
	store: MemoryLogStore;
	sent: Array<{ to: string; message: Message }>;
	events: ClusterEvent[];
	advance(ms: number): Promise<void>;
	last(): Message;
}

function members(...ids: string[]): Member[] {
	return ids.map((id) => ({ id, kind: "node", voter: true }));
}

function membership(generation: number, ...ids: string[]): ClusterConfig {
	return { generation, members: members(...ids) };
}

async function harness(prepare?: (store: MemoryLogStore) => Promise<void>, options: Partial<ClusterNodeOptions> = {}): Promise<Harness> {
	let now = 0;
	const sent: Array<{ to: string; message: Message }> = [];
	const events: ClusterEvent[] = [];
	const store = new MemoryLogStore();
	if (prepare) await prepare(store);
	const node = new ClusterNode({
		id: "x",
		store,
		transport: { send: (to, message) => void sent.push({ to, message }) },
		clock: { now: () => now, wall: () => now },
		random: () => 0.5,
		onEvent: (event) => void events.push(event),
		...options,
	});
	await node.start();
	return {
		node,
		store,
		sent,
		events,
		advance: async (ms) => {
			for (let passed = 0; passed < ms; passed += 25) {
				now += 25;
				await node.tick();
			}
		},
		last: () => sent[sent.length - 1]!.message,
	};
}

function append(term: number, prevIndex: number, prevTerm: number, entries: Entry[] = [], extra: Partial<AppendMessage> = {}): AppendMessage {
	return { type: "append", term, seq: 1, prevIndex, prevTerm, entries, commit: 0, generation: 0, sentAt: 1, wallSentAt: 1, ...extra };
}

const three = async (store: MemoryLogStore): Promise<void> => {
	await store.appendLocal(1, [{ kind: "config", config: membership(0, "x", "y", "z") }, { kind: "noop" }, { kind: "noop" }]);
};

describe("elections", () => {
	test("ask the other voters first and only then start a new term", async () => {
		const h = await harness(three);
		await h.advance(3100);
		expect(h.sent.map((item) => `${item.to}:${item.message.type}`)).toEqual(["y:prevote", "z:prevote"]);
		expect(h.last()).toMatchObject({ term: 1, lastIndex: 3, lastTerm: 1 });
		expect(h.node.status()).toMatchObject({ term: 0, role: "follower" });
		await h.node.receive("y", { type: "prevoteReply", term: 1, granted: true, voterTerm: 0 });
		expect(h.node.status()).toMatchObject({ term: 1, role: "candidate" });
		expect(h.store.hardState).toEqual({ term: 1, votedFor: "x", leading: false });
		await h.node.receive("z", { type: "voteReply", term: 1, granted: true });
		expect(h.node.status()).toMatchObject({ term: 1, role: "leader", leaderId: "x" });
		expect(h.store.hardState).toEqual({ term: 1, votedFor: "x", leading: true });
		expect(h.store.get(4)).toMatchObject({ kind: "noop", term: 1 });
	});

	test("count only votes from voters and only for the current term", async () => {
		const h = await harness(three);
		await h.advance(3100);
		await h.node.receive("q", { type: "prevoteReply", term: 1, granted: true, voterTerm: 0 });
		await h.node.receive("y", { type: "prevoteReply", term: 7, granted: true, voterTerm: 0 });
		expect(h.node.status().role).toBe("follower");
		await h.node.receive("y", { type: "prevoteReply", term: 1, granted: true, voterTerm: 0 });
		await h.node.receive("q", { type: "voteReply", term: 1, granted: true });
		await h.node.receive("y", { type: "voteReply", term: 1, granted: false });
		expect(h.node.status().role).toBe("candidate");
	});

	test("are left to others by a node that may not lead", async () => {
		const h = await harness(three, { electable: () => false });
		await h.advance(20_000);
		expect(h.sent).toEqual([]);
	});

	test("wait longer on a node that should not be preferred", async () => {
		const h = await harness(three, { electionDelay: () => 5000 });
		await h.advance(7900);
		expect(h.sent).toEqual([]);
		await h.advance(300);
		expect(h.sent.length).toBe(2);
	});

	test("refuse a candidate whose log ends earlier", async () => {
		const h = await harness(three);
		await h.advance(2100);
		await h.node.receive("y", { type: "prevote", term: 1, generation: 0, lastTerm: 1, lastIndex: 2 });
		expect(h.last()).toMatchObject({ type: "prevoteReply", granted: false });
		await h.node.receive("y", { type: "vote", term: 1, generation: 0, lastTerm: 1, lastIndex: 2, transfer: false });
		expect(h.last()).toMatchObject({ type: "voteReply", term: 1, granted: false });
		await h.node.receive("z", { type: "vote", term: 1, generation: 0, lastTerm: 1, lastIndex: 3, transfer: false });
		expect(h.last()).toMatchObject({ type: "voteReply", term: 1, granted: true });
		await h.node.receive("y", { type: "vote", term: 1, generation: 0, lastTerm: 1, lastIndex: 9, transfer: false });
		expect(h.last()).toMatchObject({ type: "voteReply", term: 1, granted: false });
		expect(h.store.hardState).toEqual({ term: 1, votedFor: "z", leading: false });
	});

	test("refuse a candidate of an older generation and accept one of a newer generation", async () => {
		const h = await harness(async (store) => {
			await store.appendLocal(1, [{ kind: "config", config: membership(1, "x", "y", "z") }]);
		});
		await h.advance(2100);
		await h.node.receive("y", { type: "prevote", term: 1, generation: 0, lastTerm: 9, lastIndex: 99 });
		expect(h.last()).toMatchObject({ type: "prevoteReply", granted: false });
		await h.node.receive("y", { type: "vote", term: 5, generation: 0, lastTerm: 9, lastIndex: 99, transfer: true });
		expect(h.last()).toMatchObject({ type: "voteReply", term: 0, granted: false });
		expect(h.node.status().term).toBe(0);
		await h.node.receive("z", { type: "prevote", term: 1, generation: 2, lastTerm: 0, lastIndex: 0 });
		expect(h.last()).toMatchObject({ type: "prevoteReply", granted: true });
		await h.node.receive("z", { type: "vote", term: 1, generation: 2, lastTerm: 0, lastIndex: 0, transfer: false });
		expect(h.last()).toMatchObject({ type: "voteReply", term: 1, granted: true });
	});
});

describe("a follower", () => {
	test("takes entries from the leader and reports how far it matches", async () => {
		const h = await harness(three);
		const entry: Entry = { index: 4, term: 2, kind: "data", data: new Uint8Array([1]) };
		await h.node.receive("y", append(2, 3, 1, [entry], { commit: 4, seq: 9, sentAt: 77, clockOffset: 12 }));
		expect(h.last()).toMatchObject({ type: "appendReply", term: 2, seq: 9, success: true, matchIndex: 4, sentAt: 77 });
		expect(h.node.status()).toMatchObject({ term: 2, leaderId: "y", lastIndex: 4, commitIndex: 4, clockOffset: 12 });
		expect(h.store.commitIndex).toBe(4);
		expect(h.events).toContainEqual({ type: "commit", index: 4 });
	});

	test("tells a leader of an older term about the newer one", async () => {
		const h = await harness(async (store) => {
			await three(store);
			await store.saveHardState({ term: 3, votedFor: null, leading: false });
		});
		await h.node.receive("y", append(2, 3, 1));
		expect(h.last()).toMatchObject({ type: "appendReply", term: 3, success: false });
		expect(h.node.status().leaderId).toBeNull();
	});

	test("asks the leader to go back when their logs do not line up", async () => {
		const h = await harness(three);
		await h.node.receive("y", append(2, 7, 2));
		expect(h.last()).toMatchObject({ success: false, matchIndex: 3 });
		await h.node.receive("y", append(2, 3, 2));
		expect(h.last()).toMatchObject({ success: false, matchIndex: 2 });
	});

	test("replaces entries that the leader does not have", async () => {
		const h = await harness(three);
		const entries: Entry[] = [
			{ index: 2, term: 1, kind: "noop" },
			{ index: 3, term: 2, kind: "noop" },
			{ index: 4, term: 2, kind: "noop" },
		];
		await h.node.receive("y", append(2, 1, 1, entries));
		expect(h.last()).toMatchObject({ success: true, matchIndex: 4 });
		expect([h.store.get(2)!.term, h.store.get(3)!.term, h.store.get(4)!.term]).toEqual([1, 2, 2]);
	});

	test("ignores a message whose entries leave a gap", async () => {
		const h = await harness(three);
		await h.node.receive("y", append(2, 3, 1, [{ index: 5, term: 2, kind: "noop" }]));
		expect(h.sent).toEqual([]);
		expect(h.store.lastIndex).toBe(3);
	});

	test("ignores a leader of an older generation", async () => {
		const h = await harness(async (store) => {
			await store.appendLocal(1, [{ kind: "config", config: membership(1, "x", "y", "z") }]);
		});
		await h.node.receive("y", append(5, 1, 1, [{ index: 2, term: 5, kind: "noop" }]));
		expect(h.sent).toEqual([]);
		expect(h.node.status()).toMatchObject({ term: 0, leaderId: null, lastIndex: 1 });
	});

	test("stops when the leader contradicts an entry that is final", async () => {
		const h = await harness(async (store) => {
			await three(store);
			store.commit(3);
		});
		expect(h.node.status().commitIndex).toBe(3);
		const error = await h.node.receive("y", append(2, 2, 1, [{ index: 3, term: 2, kind: "noop" }])).catch((caught: unknown) => caught);
		expect(error).toBeInstanceOf(ClusterError);
		expect((error as ClusterError).code).toBe("halted");
		expect(h.store.get(3)!.term).toBe(1);
		expect(h.events.some((event) => event.type === "halted")).toBe(true);
		expect(((await h.node.tick().catch((caught: unknown) => caught)) as ClusterError).code).toBe("halted");
	});

	test("lets a forced leader replace final entries after handing them over", async () => {
		const lost: Entry[] = [];
		const h = await harness(
			async (store) => {
				await three(store);
				store.commit(3);
			},
			{ onDiverged: (entries) => void lost.push(...entries) },
		);
		const forced: Entry[] = [
			{
				index: 3,
				term: 2,
				kind: "config",
				config: { generation: 1, members: [{ id: "y", kind: "node", voter: true }, ...members("x", "z").map((member) => ({ ...member, voter: false }))] },
			},
			{ index: 4, term: 2, kind: "noop" },
		];
		await h.node.receive("y", append(2, 2, 1, forced, { generation: 1, commit: 4 }));
		expect(h.last()).toMatchObject({ success: true, matchIndex: 4 });
		expect(lost.map((entry) => [entry.index, entry.term])).toEqual([[3, 1]]);
		expect(h.events).toContainEqual({ type: "diverged", from: 3, to: 3, final: 1 });
		expect(h.node.status().config.generation).toBe(1);
		expect(h.node.status().commitIndex).toBe(4);
	});
});

describe("a write whose entry a newer leader replaced", () => {
	const settled = async (promise: Promise<unknown>): Promise<string> => {
		let state = "waiting";
		promise.then(
			() => (state = "confirmed"),
			(error: unknown) => (state = (error as ClusterError).code),
		);
		await Promise.resolve();
		await Promise.resolve();
		return state;
	};

	test("is confirmed when a later leader brings the entry back and makes it final", async () => {
		const h = await harness(three);
		const waiting = h.node.confirm(3, 1);
		await h.node.receive("y", append(2, 2, 1, [{ index: 3, term: 2, kind: "noop" }], { commit: 2 }));
		expect(h.store.get(3)).toMatchObject({ term: 2 });
		expect(await settled(waiting)).toBe("waiting");

		await h.node.receive("z", append(3, 2, 1, [{ index: 3, term: 1, kind: "noop" }], { commit: 3 }));
		expect(await waiting).toEqual({ index: 3, term: 1, copies: 0 });
	});

	test("is discarded only once the other entry is final", async () => {
		const h = await harness(three);
		const waiting = h.node.confirm(3, 1);
		await h.node.receive("y", append(2, 2, 1, [{ index: 3, term: 2, kind: "noop" }], { commit: 2 }));
		expect(await settled(waiting)).toBe("waiting");
		const late = h.node.confirm(3, 1);
		expect(await settled(late)).toBe("waiting");

		await h.node.receive("y", append(2, 3, 2, [], { commit: 3, seq: 2 }));
		expect(await settled(waiting)).toBe("discarded");
		expect(await settled(late)).toBe("discarded");
		const after = await h.node.confirm(3, 1).catch((caught: unknown) => caught);
		expect((after as ClusterError).code).toBe("discarded");
	});
});

describe("a leader", () => {
	test("stops when another member leads the same term", async () => {
		const h = await harness(undefined, { bootstrap: true, id: "x" });
		await h.advance(50);
		expect(h.node.status()).toMatchObject({ role: "leader", term: 1 });
		const error = await h.node.receive("a", append(1, 0, 0)).catch((caught: unknown) => caught);
		expect((error as ClusterError).code).toBe("halted");
	});

	test("clears the leading mark in its store before anything else after a restart", async () => {
		const store = new MemoryLogStore();
		const first = new ClusterNode({ id: "x", store, transport: { send: () => undefined }, clock: { now: () => 0, wall: () => 0 }, bootstrap: true });
		await first.start();
		await first.tick();
		expect(store.hardState.leading).toBe(true);
		expect(store.write(new Uint8Array([1]))).toEqual({ index: 3, term: 1 });

		const second = new ClusterNode({ id: "x", store, transport: { send: () => undefined }, clock: { now: () => 0, wall: () => 0 } });
		await second.start();
		expect(store.hardState.leading).toBe(false);
		expect(() => store.write(new Uint8Array([2]))).toThrow(ClusterError);
		await second.tick();
		expect(second.status()).toMatchObject({ role: "leader", term: 2, lastIndex: 4, commitIndex: 4 });
	});

	test("times out a write that cannot be confirmed", async () => {
		const h = await harness(three);
		await h.advance(3100);
		await h.node.receive("y", { type: "prevoteReply", term: 1, granted: true, voterTerm: 0 });
		await h.node.receive("y", { type: "voteReply", term: 1, granted: true });
		const pending = h.node.propose(new Uint8Array([1]), { timeout: 500 }).catch((caught: unknown) => caught);
		await h.advance(800);
		expect(((await pending) as ClusterError).code).toBe("timeout");
	});

	test("confirms an entry it compacted itself and admits when it cannot tell", async () => {
		const alone = await harness(undefined, { bootstrap: true });
		await alone.advance(3000);
		expect(alone.node.status().role).toBe("leader");
		const term = alone.node.status().term;
		const first = alone.store.write(Uint8Array.of(1));
		await alone.node.confirm(first.index, first.term);
		const second = alone.store.write(Uint8Array.of(2));
		await alone.node.confirm(second.index, second.term);
		await alone.node.compact(second.index);
		expect(alone.store.snapshotIndex).toBe(second.index);
		expect(await alone.node.confirm(first.index, term)).toEqual({ index: first.index, term, copies: 0 });

		const follower = await harness(async (store) => {
			await three(store);
			await store.compact(3, 1, membership(0, "x", "y", "z"));
		});
		expect(await follower.node.confirm(3, 1)).toEqual({ index: 3, term: 1, copies: 0 });
		const stale = await follower.node.confirm(2, 5).catch((caught: unknown) => caught);
		expect((stale as ClusterError).code).toBe("unknown_outcome");
		const older = await follower.node.confirm(3, 4).catch((caught: unknown) => caught);
		expect((older as ClusterError).code).toBe("unknown_outcome");
	});

	test("a new cluster starts from a snapshot of what its first node holds", async () => {
		const fresh = await harness(undefined, { bootstrap: true });
		expect(fresh.node.status()).toMatchObject({ snapshotIndex: 1, lastIndex: 1, commitIndex: 1 });
		expect(fresh.store.snapshotIndex).toBe(1);
		expect(fresh.node.status().config.members.map((member) => member.id)).toEqual(["x"]);

		const interrupted = await harness(async (store) => {
			await store.appendLocal(0, [{ kind: "config", config: membership(0, "x") }]);
		});
		expect(interrupted.node.status()).toMatchObject({ snapshotIndex: 1, lastIndex: 1 });
		expect(interrupted.store.snapshotIndex).toBe(1);

		const member = await harness(async (store) => {
			await store.appendLocal(1, [{ kind: "config", config: membership(0, "y") }]);
		});
		expect(member.node.status().snapshotIndex).toBe(0);
	});

	test("drops old entries on its own and keeps the newest", async () => {
		const alone = await harness(undefined, { bootstrap: true, keepEntries: 8 });
		await alone.advance(3000);
		for (let index = 0; index < 40; index += 1) {
			alone.store.write(Uint8Array.of(index));
			await alone.advance(25);
		}
		const status = alone.node.status();
		expect(status.commitIndex).toBe(status.lastIndex);
		expect(status.commitIndex - status.snapshotIndex).toBeGreaterThanOrEqual(8);
		expect(status.commitIndex - status.snapshotIndex).toBeLessThanOrEqual(11);
		expect(alone.store.snapshotIndex).toBe(status.snapshotIndex);

		const kept = await harness(undefined, { bootstrap: true, keepEntries: Infinity });
		await kept.advance(3000);
		for (let index = 0; index < 40; index += 1) {
			kept.store.write(Uint8Array.of(index));
			await kept.advance(25);
		}
		expect(kept.node.status().snapshotIndex).toBe(1);
		expect(() => new ClusterNode({ id: "x", store: new MemoryLogStore(), transport: { send: () => undefined }, keepEntries: 0 })).toThrow(ClusterError);
	});

	test("fails the writes that wait when it is stopped and stays quiet afterwards", async () => {
		const h = await harness(three);
		await h.advance(3100);
		await h.node.receive("y", { type: "prevoteReply", term: 1, granted: true, voterTerm: 0 });
		await h.node.receive("y", { type: "voteReply", term: 1, granted: true });
		expect(h.node.status().role).toBe("leader");
		const pending = h.node.propose(new Uint8Array([1])).catch((caught: unknown) => caught);
		await h.node.stop();
		expect(((await pending) as ClusterError).code).toBe("unknown_outcome");
		const sent = h.sent.length;
		await h.advance(5000);
		await h.node.receive("y", { type: "voteReply", term: 1, granted: true });
		expect(h.sent.length).toBe(sent);
		expect(h.node.leaseValid()).toBe(false);
		expect(h.events.some((event) => event.type === "halted")).toBe(false);
		const later = await h.node.propose(new Uint8Array([2])).catch((caught: unknown) => caught);
		expect((later as ClusterError).code).toBe("halted");
		await h.node.stop();
	});

	test("does not manage votes when told not to", async () => {
		const h = await harness(
			async (store) => {
				await store.appendLocal(0, [{ kind: "config", config: { generation: 0, members: [...members("x"), { id: "y", kind: "node", voter: false }] } }]);
			},
			{ manageVoters: false },
		);
		await h.advance(100);
		expect(h.node.status().role).toBe("leader");
		const config = h.node.status().config;
		await h.advance(5000);
		expect(h.node.status().config).toEqual(config);
	});
});

describe("isMessage", () => {
	const entry: Entry = { index: 4, term: 2, kind: "data", data: new Uint8Array([1]) };
	const good: Message[] = [
		{ type: "prevote", term: 1, generation: 0, lastIndex: 0, lastTerm: 0 },
		{ type: "prevoteReply", term: 1, granted: true, voterTerm: 0 },
		{ type: "vote", term: 1, generation: 0, lastIndex: 3, lastTerm: 1, transfer: false },
		{ type: "voteReply", term: 1, granted: false },
		append(2, 3, 1, [entry, { index: 5, term: 2, kind: "noop" }, { index: 6, term: 2, kind: "config", config: membership(0, "x") }]),
		{ type: "appendReply", term: 2, seq: 1, success: false, matchIndex: -1, sentAt: 1.5, wallSentAt: 2, wallAt: 3 },
		{
			type: "snapshot",
			term: 2,
			seq: 1,
			generation: 0,
			sentAt: 1,
			wallSentAt: 1,
			snapshot: { index: 3, term: 1, config: membership(0, "x"), data: new Uint8Array(4), entries: [entry] },
		},
		{ type: "timeoutNow", term: 2 },
	];

	test("accepts every kind of message", () => {
		for (const message of good) expect(isMessage(message)).toBe(true);
		expect(isMessage(structuredClone(good[4]))).toBe(true);
	});

	test("refuses anything else", () => {
		const bad: unknown[] = [
			null,
			"append",
			[],
			{},
			{ type: "append", term: 1 },
			{ type: "unknown", term: 1 },
			{ ...good[0], term: -1 },
			{ ...good[0], term: 1.5 },
			{ ...good[0], lastIndex: "3" },
			{ ...good[2], transfer: 1 },
			{ ...good[4], entries: [{ index: 0, term: 1, kind: "noop" }] },
			{ ...good[4], entries: [{ index: 4, term: 1, kind: "data", data: [1, 2] }] },
			{ ...good[4], entries: [{ index: 4, term: 1, kind: "config", config: { generation: 0, members: [{ id: "x", kind: "admin", voter: true }] } }] },
			{ ...good[4], entries: [{ index: 4, term: 1, kind: "config", config: { generation: 0, members: [...members("x"), ...members("x")] } }] },
			{ ...good[4], entries: {} },
			{ ...good[4], sentAt: Number.NaN },
			{ ...good[5], matchIndex: -2 },
			{ ...good[6], snapshot: { index: 3, term: 1, config: membership(0, "x"), data: "AAAA", entries: [] } },
			{ ...good[6], snapshot: null },
		];
		for (const value of bad) expect(isMessage(value)).toBe(false);
	});

	test("keeps a node running when a member sends nonsense", async () => {
		const h = await harness(three);
		for (const value of [null, { type: "append", term: 9 }, { type: "append", term: 9, entries: "x" }, 42]) {
			await h.node.receive("y", value as unknown as Message);
		}
		expect(h.sent).toEqual([]);
		expect(h.node.status()).toMatchObject({ term: 0, role: "follower", lastIndex: 3 });
		await h.node.receive("y", append(2, 3, 1));
		expect(h.last()).toMatchObject({ success: true });
	});
});
