import { describe, expect, test } from "bun:test";
import { decodeMessage, encodeMessage } from "../src/codec.ts";
import type { ClusterConfig, Message } from "../src/cluster.ts";

const config: ClusterConfig = {
	generation: 2,
	members: [
		{ id: "a", kind: "node", voter: true, address: "a.example.com:8026", fingerprint: "f".repeat(43) },
		{ id: "w", kind: "witness", voter: false },
	],
};

const bytes = (...values: number[]): Uint8Array => Uint8Array.from(values);

const messages: Message[] = [
	{ type: "prevote", term: 3, generation: 1, lastIndex: 9, lastTerm: 2 },
	{ type: "prevoteReply", term: 3, granted: true, voterTerm: 2 },
	{ type: "vote", term: 3, generation: 1, lastIndex: 9, lastTerm: 2, transfer: false },
	{ type: "voteReply", term: 3, granted: false },
	{ type: "timeoutNow", term: 3 },
	{ type: "appendReply", term: 3, seq: 7, success: false, matchIndex: -1, sentAt: 12.5, wallSentAt: 1_700_000_000_000, wallAt: 1_700_000_000_004 },
	{
		type: "append",
		term: 3,
		seq: 8,
		prevIndex: 4,
		prevTerm: 2,
		entries: [
			{ index: 5, term: 2, kind: "data", data: bytes(1, 2, 3) },
			{ index: 6, term: 3, kind: "noop" },
			{ index: 7, term: 3, kind: "config", config },
			{ index: 8, term: 3, kind: "data", data: bytes() },
			{ index: 9, term: 3, kind: "data", data: bytes(255, 0, 254) },
		],
		commit: 6,
		generation: 2,
		sentAt: 0.25,
		wallSentAt: 1_700_000_000_000,
		clockOffset: -3.5,
	},
	{
		type: "snapshot",
		term: 3,
		seq: 9,
		snapshot: { index: 4, term: 2, config, data: bytes(9, 8, 7, 6), entries: [{ index: 5, term: 2, kind: "data", data: bytes(5) }] },
		generation: 2,
		sentAt: 1,
		wallSentAt: 2,
	},
];

describe("the wire codec", () => {
	test("every message survives the round trip", () => {
		for (const message of messages) {
			expect(decodeMessage(encodeMessage(message))).toEqual(message);
		}
	});

	test("the prefix leaves room for a header", () => {
		const message = messages[6] as Message;
		const plain = encodeMessage(message);
		const prefixed = encodeMessage(message, 5);
		expect(prefixed.length).toBe(plain.length + 5);
		expect([...prefixed.subarray(0, 5)]).toEqual([0, 0, 0, 0, 0]);
		expect(decodeMessage(prefixed.subarray(5))).toEqual(message);
	});

	test("the decoded data does not share memory with the buffer", () => {
		const wire = Buffer.from(encodeMessage(messages[6] as Message));
		const decoded = decodeMessage(wire);
		wire.fill(0);
		expect(decoded).toEqual(messages[6] as Message);
	});

	test("truncated, padded and damaged bytes are refused", () => {
		for (const message of messages) {
			const wire = encodeMessage(message);
			expect(decodeMessage(wire.subarray(0, wire.length - 1))).toBeNull();
			const padded = new Uint8Array(wire.length + 1);
			padded.set(wire);
			expect(decodeMessage(padded)).toBeNull();
		}
		expect(decodeMessage(bytes())).toBeNull();
		expect(decodeMessage(bytes(0, 0, 0))).toBeNull();
		expect(decodeMessage(bytes(0, 0, 0, 9, 1))).toBeNull();
		expect(decodeMessage(bytes(0, 0, 0, 2, 0x7b, 0x7d))).toBeNull();
		expect(decodeMessage(bytes(0, 0, 0, 2, 0x5b, 0x5d))).toBeNull();
		expect(decodeMessage(bytes(0, 0, 0, 2, 0xff, 0xfe))).toBeNull();
	});

	test("a data length that points outside the bytes is refused", () => {
		const encode = (value: unknown, tail: number[] = []): Uint8Array => {
			const json = new TextEncoder().encode(JSON.stringify(value));
			const out = new Uint8Array(4 + json.length + tail.length);
			new DataView(out.buffer).setUint32(0, json.length);
			out.set(json, 4);
			out.set(tail, 4 + json.length);
			return out;
		};
		const append = (data: unknown) => ({
			type: "append",
			term: 1,
			seq: 1,
			prevIndex: 0,
			prevTerm: 0,
			entries: [{ index: 1, term: 1, kind: "data", data }],
			commit: 0,
			generation: 0,
			sentAt: 0,
			wallSentAt: 0,
		});
		expect(decodeMessage(encode(append(2), [1, 2]))).not.toBeNull();
		expect(decodeMessage(encode(append(3), [1, 2]))).toBeNull();
		expect(decodeMessage(encode(append(-1), [1, 2]))).toBeNull();
		expect(decodeMessage(encode(append(1.5), [1, 2]))).toBeNull();
		expect(decodeMessage(encode(append("2"), [1, 2]))).toBeNull();
		expect(decodeMessage(encode({ ...append(0), entries: "none" }))).toBeNull();
		expect(decodeMessage(encode({ ...append(0), entries: [null] }))).toBeNull();
		expect(decodeMessage(encode({ type: "snapshot", term: 1, snapshot: null }))).toBeNull();
	});

	test("random bytes never make it throw", () => {
		let seed = 7;
		const random = (): number => {
			seed = (seed * 1_103_515_245 + 12_345) & 0x7fff_ffff;
			return seed / 0x7fff_ffff;
		};
		const wire = encodeMessage(messages[6] as Message);
		for (let round = 0; round < 2000; round += 1) {
			const damaged = wire.slice();
			for (let flips = 0; flips < 3; flips += 1) damaged[Math.floor(random() * damaged.length)] = Math.floor(random() * 256);
			const decoded = decodeMessage(damaged);
			if (decoded) expect(decoded.type).toBe("append");
		}
	});
});
