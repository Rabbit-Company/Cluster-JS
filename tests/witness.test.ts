import { describe, expect, test } from "bun:test";
import { ClusterError, MemoryWitnessStore, Witness } from "../src/cluster.ts";
import type { AppendMessage, Message, PrevoteMessage, VoteMessage } from "../src/cluster.ts";

interface Harness {
	witness: Witness;
	store: MemoryWitnessStore;
	sent: Array<{ to: string; message: Message }>;
	advance(ms: number): void;
	last(): Message;
}

async function harness(store = new MemoryWitnessStore()): Promise<Harness> {
	let now = 0;
	const sent: Array<{ to: string; message: Message }> = [];
	const witness = new Witness({
		id: "w",
		store,
		transport: { send: (to, message) => void sent.push({ to, message }) },
		clock: { now: () => now, wall: () => now },
		electionTimeout: 1000,
	});
	await witness.start();
	return {
		witness,
		store,
		sent,
		advance: (ms) => {
			now += ms;
		},
		last: () => sent[sent.length - 1]!.message,
	};
}

function append(term: number, prevTerm: number, prevIndex: number, generation = 0): AppendMessage {
	return { type: "append", term, seq: 1, prevIndex, prevTerm, entries: [], commit: 0, generation, sentAt: 5, wallSentAt: 5 };
}

function prevote(term: number, lastTerm: number, lastIndex: number, generation = 0): PrevoteMessage {
	return { type: "prevote", term, generation, lastTerm, lastIndex };
}

function vote(term: number, lastTerm: number, lastIndex: number, transfer = false, generation = 0): VoteMessage {
	return { type: "vote", term, generation, lastTerm, lastIndex, transfer };
}

describe("Witness", () => {
	test("remembers how far the leader's log went and answers it", async () => {
		const h = await harness();
		await h.witness.receive("a", append(1, 1, 10));
		expect(h.last()).toMatchObject({ type: "appendReply", term: 1, success: true, matchIndex: 10, sentAt: 5 });
		expect(h.witness.status()).toMatchObject({ term: 1, lastTerm: 1, lastIndex: 10, leaderId: "a" });
		expect(await h.store.load()).toMatchObject({ term: 1, lastTerm: 1, lastIndex: 10 });
	});

	test("never moves its record back", async () => {
		const h = await harness();
		await h.witness.receive("a", append(1, 1, 10));
		await h.witness.receive("a", append(1, 1, 7));
		expect(h.last()).toMatchObject({ success: false, matchIndex: 10 });
		expect(h.witness.status().lastIndex).toBe(10);
		await h.witness.receive("b", append(2, 2, 3));
		expect(h.last()).toMatchObject({ success: true, matchIndex: 3 });
		expect(h.witness.status()).toMatchObject({ term: 2, lastTerm: 2, lastIndex: 3 });
	});

	test("ignores a leader of an older term", async () => {
		const h = await harness();
		await h.witness.receive("a", append(3, 3, 10));
		await h.witness.receive("b", append(2, 2, 50));
		expect(h.last()).toMatchObject({ success: false, term: 3 });
		expect(h.witness.status()).toMatchObject({ term: 3, lastIndex: 10, leaderId: "a" });
	});

	test("stays loyal to a leader it heard from lately", async () => {
		const h = await harness();
		await h.witness.receive("a", append(1, 1, 10));
		h.advance(900);
		await h.witness.receive("b", prevote(2, 1, 10));
		expect(h.last()).toMatchObject({ type: "prevoteReply", granted: false });
		await h.witness.receive("b", vote(2, 1, 10));
		expect(h.last()).toMatchObject({ type: "voteReply", granted: false, term: 1 });
		h.advance(200);
		await h.witness.receive("b", prevote(2, 1, 10));
		expect(h.last()).toMatchObject({ type: "prevoteReply", granted: true });
		await h.witness.receive("b", vote(2, 1, 10));
		expect(h.last()).toMatchObject({ type: "voteReply", granted: true, term: 2 });
	});

	test("votes at once when the leader itself hands over", async () => {
		const h = await harness();
		await h.witness.receive("a", append(1, 1, 10));
		await h.witness.receive("b", vote(2, 1, 10, true));
		expect(h.last()).toMatchObject({ type: "voteReply", granted: true, term: 2 });
	});

	test("refuses a node whose log ends before its record", async () => {
		const h = await harness();
		await h.witness.receive("a", append(2, 2, 10));
		h.advance(2000);
		await h.witness.receive("b", prevote(3, 2, 9));
		expect(h.last()).toMatchObject({ granted: false });
		await h.witness.receive("b", prevote(3, 1, 500));
		expect(h.last()).toMatchObject({ granted: false });
		await h.witness.receive("b", vote(3, 2, 9));
		expect(h.last()).toMatchObject({ type: "voteReply", granted: false, term: 3 });
		await h.witness.receive("c", vote(3, 2, 10));
		expect(h.last()).toMatchObject({ type: "voteReply", granted: true, term: 3 });
	});

	test("votes only once in a term and remembers it across a restart", async () => {
		const h = await harness();
		h.advance(2000);
		await h.witness.receive("a", vote(1, 0, 0));
		expect(h.last()).toMatchObject({ granted: true });
		await h.witness.receive("b", vote(1, 0, 0));
		expect(h.last()).toMatchObject({ granted: false });
		await h.witness.receive("a", vote(1, 0, 0));
		expect(h.last()).toMatchObject({ granted: true });

		const again = await harness(h.store);
		again.advance(2000);
		await again.witness.receive("b", vote(1, 0, 0));
		expect(again.last()).toMatchObject({ granted: false });
		expect(again.witness.status()).toMatchObject({ term: 1, votedFor: "a" });
	});

	test("votes for nobody right after it started", async () => {
		const h = await harness();
		await h.witness.receive("a", prevote(1, 0, 0));
		expect(h.last()).toMatchObject({ granted: false });
		await h.witness.receive("a", vote(1, 0, 0));
		expect(h.last()).toMatchObject({ granted: false });
		h.advance(1000);
		await h.witness.receive("a", vote(1, 0, 0));
		expect(h.last()).toMatchObject({ granted: true });
	});

	test("lets a forced leader replace its record and shuts out the old cluster", async () => {
		const h = await harness();
		await h.witness.receive("a", append(5, 5, 100));
		await h.witness.receive("b", append(5, 4, 20, 1));
		expect(h.last()).toMatchObject({ success: true, matchIndex: 20 });
		expect(h.witness.status()).toMatchObject({ generation: 1, lastTerm: 4, lastIndex: 20 });
		const replies = h.sent.length;
		await h.witness.receive("a", append(6, 6, 300));
		expect(h.sent.length).toBe(replies);
		expect(h.witness.status()).toMatchObject({ term: 5, generation: 1, lastIndex: 20, leaderId: "b" });
		h.advance(5000);
		await h.witness.receive("a", vote(9, 9, 900, false, 0));
		expect(h.last()).toMatchObject({ type: "voteReply", granted: false });
		await h.witness.receive("c", vote(9, 1, 1, false, 2));
		expect(h.last()).toMatchObject({ type: "voteReply", granted: true });
	});

	test("never asks for votes or sends entries", async () => {
		const h = await harness();
		h.advance(60_000);
		await h.witness.receive("a", { type: "timeoutNow", term: 0 });
		await h.witness.receive("a", { type: "voteReply", term: 3, granted: true });
		expect(h.sent).toEqual([]);
		expect(h.witness.status().term).toBe(0);
	});

	test("stops when its store fails", async () => {
		const store = new MemoryWitnessStore();
		const h = await harness(store);
		store.save = async () => {
			throw new Error("disk full");
		};
		const error = await h.witness.receive("a", append(1, 1, 1)).catch((caught: unknown) => caught);
		expect(error).toBeInstanceOf(ClusterError);
		expect((error as ClusterError).code).toBe("halted");
		expect(h.sent).toEqual([]);
		expect(((await h.witness.receive("a", append(1, 1, 1)).catch((caught: unknown) => caught)) as ClusterError).code).toBe("halted");
	});
});
