import { describe, expect, test } from "bun:test";
import { desiredVoters, quorumSize, votersOf } from "../src/cluster.ts";
import type { ClusterConfig, Member } from "../src/cluster.ts";
import { comparePosition, reachedBy, voterDifference } from "../src/quorum.ts";

function config(nodes: string[], witnesses: string[] = [], voters?: string[]): ClusterConfig {
	const members: Member[] = [
		...nodes.map((id): Member => ({ id, kind: "node", voter: voters ? voters.includes(id) : true })),
		...witnesses.map((id): Member => ({ id, kind: "witness", voter: voters ? voters.includes(id) : true })),
	];
	return { generation: 0, members };
}

function desired(nodes: string[], witnesses: string[], leader: string): string[] {
	return [...desiredVoters(config(nodes, witnesses), leader)].sort();
}

describe("desiredVoters", () => {
	test("lets a single node vote alone, with or without a witness", () => {
		expect(desired(["a"], [], "a")).toEqual(["a"]);
		expect(desired(["a"], ["w"], "a")).toEqual(["a"]);
	});

	test("lets only the leader vote in a pair without a witness", () => {
		expect(desired(["a", "b"], [], "a")).toEqual(["a"]);
		expect(desired(["a", "b"], [], "b")).toEqual(["b"]);
	});

	test("uses a witness to break the tie of a pair", () => {
		expect(desired(["a", "b"], ["w"], "b")).toEqual(["a", "b", "w"]);
	});

	test("keeps the witness out when the nodes are already odd", () => {
		expect(desired(["a", "b", "c"], ["w"], "a")).toEqual(["a", "b", "c"]);
		expect(desired(["a", "b", "c", "d"], ["w"], "a")).toEqual(["a", "b", "c", "d", "w"]);
	});

	test("leaves one node without a vote when the nodes are even, but never the leader", () => {
		expect(desired(["a", "b", "c", "d"], [], "a")).toEqual(["a", "b", "c"]);
		expect(desired(["a", "b", "c", "d"], [], "d")).toEqual(["a", "b", "d"]);
	});

	test("always picks an odd number of voters", () => {
		for (let nodes = 1; nodes <= 7; nodes += 1) {
			for (let witnesses = 0; witnesses <= 2; witnesses += 1) {
				const nodeIds = Array.from({ length: nodes }, (_, index) => `n${index}`);
				const witnessIds = Array.from({ length: witnesses }, (_, index) => `w${index}`);
				for (const leader of nodeIds) {
					const chosen = desiredVoters(config(nodeIds, witnessIds), leader);
					expect(chosen.size % 2).toBe(1);
					expect(chosen.has(leader)).toBe(true);
				}
			}
		}
	});
});

describe("quorum helpers", () => {
	test("need more than half of the voters", () => {
		expect(quorumSize(config(["a"]))).toBe(1);
		expect(quorumSize(config(["a", "b"]))).toBe(2);
		expect(quorumSize(config(["a", "b", "c"]))).toBe(2);
		expect(quorumSize(config(["a", "b", "c", "d", "e"]))).toBe(3);
		expect(quorumSize(config(["a", "b"], [], ["a"]))).toBe(1);
		expect(votersOf(config(["a", "b"], ["w"], ["a", "w"])).map((member) => member.id)).toEqual(["a", "w"]);
	});

	test("find the value that enough members reached", () => {
		expect(reachedBy([5, 3, 9], 2)).toBe(5);
		expect(reachedBy([5, 3, 9], 3)).toBe(3);
		expect(reachedBy([5], 2)).toBe(0);
		expect(reachedBy([5], 2, -1)).toBe(-1);
	});

	test("compare log positions by term first", () => {
		expect(comparePosition(2, 1, 1, 9)).toBe(1);
		expect(comparePosition(1, 9, 2, 1)).toBe(-1);
		expect(comparePosition(2, 3, 2, 4)).toBe(-1);
		expect(comparePosition(2, 4, 2, 4)).toBe(0);
	});

	test("count how many votes differ between two memberships", () => {
		expect(voterDifference(config(["a", "b", "c"]), config(["a", "b", "c"], [], ["a", "b"]))).toBe(1);
		expect(voterDifference(config(["a", "b"]), config(["a", "c"]))).toBe(2);
		expect(voterDifference(config(["a"]), config(["a"]))).toBe(0);
	});
});
