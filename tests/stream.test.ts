import { describe, expect, test } from "bun:test";
import { ClusterNode, decodeMessage, encodeMessage, isMessage, MemoryLogStore } from "../src/cluster.ts";
import type { AppendReplyMessage, ClusterConfig, ClusterEvent, Message, SnapshotChunkMessage } from "../src/cluster.ts";

interface Sent {
	from: string;
	to: string;
	message: Message;
}

class Wire {
	readonly nodes = new Map<string, ClusterNode>();
	readonly stores = new Map<string, MemoryLogStore>();
	readonly events = new Map<string, ClusterEvent[]>();
	readonly restored = new Map<string, Uint8Array[]>();
	readonly log: Sent[] = [];
	now = 0;
	drop: (sent: Sent) => boolean = () => false;
	twice: (sent: Sent) => boolean = () => false;
	state = new Uint8Array(0);
	#queue: Sent[] = [];

	async add(id: string, bootstrap: boolean): Promise<ClusterNode> {
		let store = this.stores.get(id);
		if (!store) {
			const restored: Uint8Array[] = [];
			this.restored.set(id, restored);
			store = new MemoryLogStore({ streamed: true, capture: () => this.state, restore: (data) => void restored.push(data) });
			this.stores.set(id, store);
		}
		const events = this.events.get(id) ?? [];
		this.events.set(id, events);
		const node = new ClusterNode({
			id,
			store,
			bootstrap,
			transport: { send: (to, message) => void this.#queue.push({ from: id, to, message }) },
			clock: { now: () => this.now, wall: () => this.now },
			random: () => 0.5,
			maxBatchBytes: 32,
			onEvent: (event) => void events.push(event),
		});
		await node.start();
		this.nodes.set(id, node);
		return node;
	}

	async step(ms: number): Promise<void> {
		for (let passed = 0; passed < ms; passed += 25) {
			this.now += 25;
			for (const node of this.nodes.values()) await node.tick();
			while (this.#queue.length > 0) {
				const sent = this.#queue.shift()!;
				this.log.push(sent);
				const target = this.nodes.get(sent.to);
				if (!target || this.drop(sent)) continue;
				await target.receive(sent.from, structuredClone(sent.message));
				if (this.twice(sent)) await target.receive(sent.from, structuredClone(sent.message));
			}
		}
	}

	async write(id: string, bytes: number[]): Promise<void> {
		const entry = this.stores.get(id)!.write(Uint8Array.from(bytes));
		const confirmed = this.nodes.get(id)!.confirm(entry.index, entry.term);
		await this.step(100);
		await confirmed;
	}

	chunks(): SnapshotChunkMessage[] {
		return this.log.map((sent) => sent.message).filter((message): message is SnapshotChunkMessage => message.type === "snapshotChunk");
	}

	installs(id: string): number {
		return this.events.get(id)!.filter((event) => event.type === "snapshot").length;
	}
}

async function grown(): Promise<Wire> {
	const wire = new Wire();
	wire.state = Uint8Array.from({ length: 200 }, (_, index) => index);
	await wire.add("x", true);
	await wire.step(100);
	expect(wire.nodes.get("x")!.status().role).toBe("leader");
	for (let index = 0; index < 20; index += 1) await wire.write("x", [index, index, index]);
	await wire.nodes.get("x")!.compact(wire.nodes.get("x")!.status().commitIndex - 4);
	expect(wire.stores.get("x")!.snapshotIndex).toBeGreaterThan(10);
	return wire;
}

async function joined(wire: Wire): Promise<void> {
	const adding = wire.nodes.get("x")!.addMember({ id: "y", kind: "node" });
	await wire.step(100);
	await adding;
}

function same(wire: Wire): void {
	const x = wire.stores.get("x")!;
	const y = wire.stores.get("y")!;
	expect(y.lastIndex).toBe(x.lastIndex);
	expect(y.checksum()).toBe(x.checksum()!);
}

describe("a snapshot in pieces", () => {
	test("brings a new node up without ever sending the whole state at once", async () => {
		const wire = await grown();
		await wire.add("y", false);
		await joined(wire);
		await wire.step(3000);

		same(wire);
		const chunks = wire.chunks();
		expect(chunks.length).toBeGreaterThan(8);
		expect(Math.max(...chunks.map((chunk) => chunk.data.length))).toBeLessThanOrEqual(64);
		expect(chunks[0]).toMatchObject({ number: 0, last: false });
		expect(chunks[0]!.config).toBeDefined();
		expect(chunks[1]!.config).toBeUndefined();
		expect(chunks[chunks.length - 1]).toMatchObject({ last: true });
		expect(wire.log.some((sent) => sent.message.type === "snapshot")).toBe(false);
		expect(wire.installs("y")).toBe(1);
		expect(wire.restored.get("y")).toEqual([wire.state]);
		expect(wire.stores.get("y")!.snapshotIndex).toBe(chunks[0]!.index);

		await wire.write("x", [9, 9]);
		await wire.step(500);
		same(wire);
	});

	test("sends a lost piece again", async () => {
		const wire = await grown();
		await wire.add("y", false);
		let dropped = 0;
		wire.drop = (sent) => {
			if (sent.message.type !== "snapshotChunk" || sent.message.number !== 3 || dropped > 0) return false;
			dropped += 1;
			return true;
		};
		await joined(wire);
		await wire.step(6000);
		same(wire);
		expect(wire.chunks().filter((chunk) => chunk.number === 3)).toHaveLength(2);
		expect(wire.installs("y")).toBe(1);
	});

	test("starts over when the receiving node restarts in the middle", async () => {
		const wire = await grown();
		await wire.add("y", false);
		let restarted = false;
		wire.drop = (sent) => {
			if (restarted || sent.message.type !== "snapshotChunk" || sent.message.number !== 4) return false;
			restarted = true;
			wire.nodes.delete("y");
			return true;
		};
		await joined(wire);
		await wire.step(500);
		expect(restarted).toBe(true);
		expect(wire.stores.get("y")!.lastIndex).toBe(0);
		await wire.add("y", false);
		await wire.step(8000);
		same(wire);
		expect(new Set(wire.chunks().map((chunk) => chunk.stream)).size).toBeGreaterThan(1);
		expect(wire.installs("y")).toBe(1);
		expect(wire.restored.get("y")).toEqual([wire.state]);
	});

	test("does not install twice when the last answer is lost", async () => {
		const wire = await grown();
		await wire.add("y", false);
		let dropped = 0;
		wire.drop = (sent) => {
			const message = sent.message;
			if (message.type !== "appendReply" || !message.success || message.stream === undefined || dropped > 0) return false;
			dropped += 1;
			return true;
		};
		await joined(wire);
		await wire.step(6000);
		expect(dropped).toBe(1);
		same(wire);
		expect(wire.installs("y")).toBe(1);
		expect(new Set(wire.chunks().map((chunk) => chunk.stream)).size).toBe(1);
	});

	test("is not thrown off by answers and pieces that arrive twice", async () => {
		const wire = await grown();
		await wire.add("y", false);
		wire.twice = (sent) => sent.message.type === "appendReply" || sent.message.type === "snapshotChunk";
		await joined(wire);
		await wire.step(3000);
		same(wire);
		expect(new Set(wire.chunks().map((chunk) => chunk.stream)).size).toBe(1);
		expect(wire.installs("y")).toBe(1);
	});

	test("keeps the log from the snapshot point on while a transfer runs", async () => {
		const wire = await grown();
		await wire.add("y", false);
		let armed = true;
		let cut = false;
		wire.drop = (sent) => {
			if (armed && sent.message.type === "snapshotChunk" && sent.message.number === 3) {
				armed = false;
				cut = true;
			}
			return cut && (sent.to === "y" || sent.from === "y");
		};
		await joined(wire);
		await wire.step(50);
		expect(cut).toBe(true);
		const point = wire.chunks()[0]!.index;
		const x = wire.nodes.get("x")!;
		for (let index = 0; index < 3; index += 1) wire.stores.get("x")!.write(Uint8Array.of(5, index));
		await wire.step(100);
		expect(x.status().commitIndex).toBeGreaterThan(point);
		await x.compact(x.status().commitIndex);
		expect(wire.stores.get("x")!.snapshotIndex).toBeLessThanOrEqual(point);

		await wire.step(5000);
		await x.compact(x.status().commitIndex);
		expect(wire.stores.get("x")!.snapshotIndex).toBe(x.status().commitIndex);

		cut = false;
		await wire.step(8000);
		same(wire);
	});

	test("goes on from the log when the node already holds what the snapshot covers", async () => {
		const wire = await grown();
		await wire.add("y", false);
		await joined(wire);
		await wire.step(3000);
		same(wire);
		const before = wire.chunks().length;

		wire.nodes.delete("y");
		for (let index = 0; index < 5; index += 1) wire.stores.get("x")!.write(Uint8Array.of(7, index));
		await wire.step(100);
		await wire.add("y", false);
		await wire.step(3000);
		same(wire);
		expect(wire.installs("y")).toBe(1);
		expect(wire.chunks().length).toBe(before);
	});
});

describe("a node that receives a snapshot in pieces", () => {
	const config: ClusterConfig = {
		generation: 0,
		members: [
			{ id: "x", kind: "node", voter: true },
			{ id: "y", kind: "node", voter: true },
			{ id: "z", kind: "node", voter: true },
		],
	};

	async function source(): Promise<{ index: number; term: number; pieces: Uint8Array[]; store: MemoryLogStore }> {
		const store = new MemoryLogStore({ streamed: true, capture: () => Uint8Array.from({ length: 90 }, (_, index) => index) });
		await store.appendLocal(1, [{ kind: "config", config }]);
		await store.saveHardState({ term: 3, votedFor: "x", leading: true });
		for (let index = 0; index < 12; index += 1) store.write(Uint8Array.of(index));
		await store.compact(8, 3, config);
		const reader = await store.openSnapshot!(10);
		const pieces: Uint8Array[] = [];
		for (;;) {
			const piece = await reader.read(40);
			if (!piece) break;
			pieces.push(piece);
		}
		return { index: reader.index, term: reader.term, pieces, store };
	}

	async function follower(): Promise<{
		node: ClusterNode;
		store: MemoryLogStore;
		sent: Message[];
		events: ClusterEvent[];
		advance(ms: number): Promise<void>;
		reply(): AppendReplyMessage;
	}> {
		let now = 0;
		const sent: Message[] = [];
		const events: ClusterEvent[] = [];
		const store = new MemoryLogStore({ streamed: true });
		await store.appendLocal(1, [{ kind: "config", config }, { kind: "noop" }]);
		const node = new ClusterNode({
			id: "y",
			store,
			transport: { send: (_to, message) => void sent.push(message) },
			clock: { now: () => now, wall: () => now },
			random: () => 0.5,
			onEvent: (event) => void events.push(event),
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
			reply: () => sent[sent.length - 1] as AppendReplyMessage,
		};
	}

	function chunk(from: { index: number; term: number; pieces: Uint8Array[] }, number: number, extra: Partial<SnapshotChunkMessage> = {}): SnapshotChunkMessage {
		const message: SnapshotChunkMessage = {
			type: "snapshotChunk",
			term: 3,
			seq: number + 1,
			generation: 0,
			sentAt: 1,
			wallSentAt: 1,
			stream: 7,
			number,
			index: from.index,
			indexTerm: from.term,
			data: number === 0 || number > from.pieces.length ? new Uint8Array(0) : from.pieces[number - 1]!,
			last: number > from.pieces.length,
			...extra,
		};
		if (number === 0) message.config = config;
		return message;
	}

	test("answers every piece and shows nothing before the last one", async () => {
		const from = await source();
		const y = await follower();
		expect(from.pieces.length).toBeGreaterThan(3);
		for (let number = 0; number <= from.pieces.length; number += 1) {
			await y.node.receive("x", chunk(from, number));
			expect(y.reply()).toMatchObject({ type: "appendReply", success: false, stream: 7, next: number + 1, seq: number + 1 });
			expect(y.store.lastIndex).toBe(2);
			expect(y.node.status().snapshotIndex).toBe(0);
		}
		await y.node.receive("x", chunk(from, from.pieces.length + 1));
		expect(y.reply()).toMatchObject({ success: true, stream: 7, matchIndex: from.store.lastIndex });
		expect(y.store.checksum()).toBe(from.store.checksum()!);
		expect(y.node.status()).toMatchObject({ snapshotIndex: from.index, lastIndex: from.store.lastIndex, commitIndex: from.index, leaderId: "x" });
		expect(y.events.filter((event) => event.type === "snapshot")).toEqual([{ type: "snapshot", index: from.index }]);
	});

	test("takes a repeated piece once and names the piece it waits for", async () => {
		const from = await source();
		const y = await follower();
		await y.node.receive("x", chunk(from, 0));
		await y.node.receive("x", chunk(from, 0));
		expect(y.reply()).toMatchObject({ success: false, stream: 7, next: 1 });
		await y.node.receive("x", chunk(from, 1));
		await y.node.receive("x", chunk(from, 1));
		expect(y.reply()).toMatchObject({ success: false, stream: 7, next: 2 });
		await y.node.receive("x", chunk(from, 3));
		expect(y.reply()).toMatchObject({ success: false, stream: 7, next: 2 });
		for (let number = 2; number <= from.pieces.length + 1; number += 1) await y.node.receive("x", chunk(from, number));
		expect(y.reply()).toMatchObject({ success: true });
		expect(y.store.checksum()).toBe(from.store.checksum()!);

		await y.node.receive("x", chunk(from, from.pieces.length + 1));
		expect(y.reply()).toMatchObject({ success: true, stream: 7, matchIndex: from.store.lastIndex });
		expect(y.events.filter((event) => event.type === "snapshot")).toHaveLength(1);
	});

	test("does not know a transfer it never saw the start of", async () => {
		const from = await source();
		const y = await follower();
		await y.node.receive("x", chunk(from, 2));
		expect(y.reply()).toMatchObject({ success: false, stream: 7, next: -1 });
		const bare = chunk(from, 0);
		delete bare.config;
		await y.node.receive("x", bare);
		expect(y.reply()).toMatchObject({ success: false, stream: 7, next: -1 });
	});

	test("needs no snapshot for what it already holds", async () => {
		const from = await source();
		const y = await follower();
		await y.node.receive("x", chunk(from, 0, { index: 2, indexTerm: 1 }));
		expect(y.reply()).toMatchObject({ success: true, stream: 7, matchIndex: 2 });
		await y.node.receive("x", chunk(from, 1));
		expect(y.reply()).toMatchObject({ success: false, next: -1 });
	});

	test("drops what it received when it votes, and keeps its old log", async () => {
		const from = await source();
		const y = await follower();
		await y.node.receive("x", chunk(from, 0));
		await y.node.receive("x", chunk(from, 1));
		await y.advance(5000);
		await y.node.receive("z", { type: "vote", term: 9, generation: 0, lastIndex: 40, lastTerm: 8, transfer: true });
		expect(y.sent[y.sent.length - 1]).toEqual({ type: "voteReply", term: 9, granted: true });
		expect(y.store.lastIndex).toBe(2);
		await y.node.receive("x", chunk(from, 2, { term: 9 }));
		expect(y.reply()).toMatchObject({ success: false, stream: 7, next: -1 });
	});

	test("drops what it received when the leader goes quiet", async () => {
		const from = await source();
		const y = await follower();
		await y.node.receive("x", chunk(from, 0));
		await y.node.receive("x", chunk(from, 1));
		await y.advance(5000);
		await y.node.receive("x", chunk(from, 2));
		expect(y.reply()).toMatchObject({ success: false, stream: 7, next: -1 });
	});

	test("answers a heartbeat in between without claiming anything", async () => {
		const from = await source();
		const y = await follower();
		await y.node.receive("x", chunk(from, 0));
		await y.node.receive("x", { type: "append", term: 3, seq: 50, prevIndex: 2, prevTerm: 1, entries: [], commit: 2, generation: 0, sentAt: 1, wallSentAt: 1 });
		expect(y.reply()).toMatchObject({ success: false, seq: 50 });
		expect(y.reply().stream).toBeUndefined();
		await y.node.receive("x", chunk(from, 1));
		expect(y.reply()).toMatchObject({ success: false, stream: 7, next: 2 });
	});

	test("takes a newer transfer in place of the one it was receiving", async () => {
		const from = await source();
		const y = await follower();
		await y.node.receive("x", chunk(from, 0));
		await y.node.receive("x", chunk(from, 1));
		await y.node.receive("x", chunk(from, 0, { stream: 8 }));
		expect(y.reply()).toMatchObject({ success: false, stream: 8, next: 1 });
		await y.node.receive("x", chunk(from, 2));
		expect(y.reply()).toMatchObject({ success: false, stream: 7, next: -1 });
	});
});

describe("the wire format of a piece", () => {
	const piece: SnapshotChunkMessage = {
		type: "snapshotChunk",
		term: 2,
		seq: 9,
		generation: 1,
		sentAt: 1.5,
		wallSentAt: 2,
		stream: 3,
		number: 0,
		index: 40,
		indexTerm: 2,
		config: { generation: 1, members: [{ id: "x", kind: "node", voter: true }] },
		data: Uint8Array.of(1, 2, 3, 255),
		last: false,
	};

	test("survives the trip", () => {
		expect(decodeMessage(encodeMessage(piece))).toEqual(piece);
		const answer: AppendReplyMessage = {
			type: "appendReply",
			term: 2,
			seq: 9,
			success: false,
			matchIndex: 4,
			sentAt: 1,
			wallSentAt: 1,
			wallAt: 2,
			stream: 3,
			next: -1,
		};
		expect(decodeMessage(encodeMessage(answer))).toEqual(answer);
	});

	test("is refused when it is not well formed", () => {
		expect(isMessage(piece)).toBe(true);
		expect(isMessage({ ...piece, data: "AQID" })).toBe(false);
		expect(isMessage({ ...piece, number: -1 })).toBe(false);
		expect(isMessage({ ...piece, last: 1 })).toBe(false);
		expect(isMessage({ ...piece, config: { generation: 0 } })).toBe(false);
		expect(isMessage({ type: "appendReply", term: 2, seq: 9, success: false, matchIndex: 4, sentAt: 1, wallSentAt: 1, wallAt: 2, stream: 3, next: -2 })).toBe(
			false,
		);
		const bytes = encodeMessage(piece);
		expect(decodeMessage(bytes.subarray(0, bytes.length - 1))).toBeNull();
	});
});
