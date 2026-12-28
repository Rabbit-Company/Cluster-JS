import type { ClusterConfig, Member } from "./types.ts";

/** Returns the members whose votes count. */
export function votersOf(config: ClusterConfig): Member[] {
	return config.members.filter((member) => member.voter);
}

/** Returns how many voters must agree, which is more than half of them. */
export function quorumSize(config: ClusterConfig): number {
	return Math.floor(votersOf(config).length / 2) + 1;
}

/** Compares two log positions the way elections do: the later term wins, then the longer log. */
export function comparePosition(termA: number, indexA: number, termB: number, indexB: number): number {
	if (termA !== termB) return termA < termB ? -1 : 1;
	if (indexA !== indexB) return indexA < indexB ? -1 : 1;
	return 0;
}

/**
 * Returns the value that at least `count` of the given numbers reach.
 * With fewer numbers than `count` it returns `floor`.
 */
export function reachedBy(values: number[], count: number, floor = 0): number {
	if (count < 1 || values.length < count) return floor;
	const sorted = [...values].sort((a, b) => b - a);
	return sorted[count - 1] ?? floor;
}

/**
 * Picks which members should vote, so the number of voters is odd and a tie can never happen.
 *
 * Every node votes when that gives an odd number together with the witnesses. Otherwise one witness
 * stands by without a vote, or without witnesses the last node does. A single node votes alone, and so does
 * the leader of two nodes without a witness: the other node then holds a copy but takes over only when told to.
 *
 * @param config - The current membership.
 * @param leaderId - The leader, which always keeps its vote.
 * @returns The ids of the members that should vote.
 */
export function desiredVoters(config: ClusterConfig, leaderId: string): Set<string> {
	const byId = (a: Member, b: Member) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
	const nodes = config.members.filter((member) => member.kind === "node").sort((a, b) => (a.id === leaderId ? -1 : b.id === leaderId ? 1 : byId(a, b)));
	const witnesses = config.members.filter((member) => member.kind === "witness").sort(byId);

	if (nodes.length <= 1) return new Set(nodes.map((member) => member.id));

	const chosen = [...nodes, ...witnesses];
	if (chosen.length % 2 === 0) chosen.pop();
	return new Set(chosen.map((member) => member.id));
}

/** Returns how many members vote in one membership but not in the other. A safe change moves one vote at a time. */
export function voterDifference(a: ClusterConfig, b: ClusterConfig): number {
	const votersA = new Set(votersOf(a).map((member) => member.id));
	const votersB = new Set(votersOf(b).map((member) => member.id));
	let difference = 0;
	for (const id of votersA) if (!votersB.has(id)) difference += 1;
	for (const id of votersB) if (!votersA.has(id)) difference += 1;
	return difference;
}

/** Copies a membership, so later changes to one do not show in the other. */
export function cloneConfig(config: ClusterConfig): ClusterConfig {
	return { generation: config.generation, members: config.members.map((member) => ({ ...member })) };
}
