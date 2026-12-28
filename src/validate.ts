import type { ClusterConfig, Entry, Message } from "./types.ts";

function isCount(value: unknown): value is number {
	return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function isTime(value: unknown): value is number {
	return typeof value === "number" && Number.isFinite(value);
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Tells whether a value has the exact shape of a membership.
 *
 * @param value - The value to check.
 * @returns `true` when it is a well-formed membership with unique member ids.
 */
export function isConfig(value: unknown): value is ClusterConfig {
	if (!isRecord(value) || !isCount(value.generation) || !Array.isArray(value.members)) return false;
	const ids = new Set<string>();
	for (const member of value.members as unknown[]) {
		if (!isRecord(member) || typeof member.id !== "string" || member.id === "" || ids.has(member.id)) return false;
		if (member.kind !== "node" && member.kind !== "witness") return false;
		if (typeof member.voter !== "boolean") return false;
		if (member.address !== undefined && typeof member.address !== "string") return false;
		if (member.fingerprint !== undefined && typeof member.fingerprint !== "string") return false;
		ids.add(member.id);
	}
	return true;
}

function isEntry(value: unknown): value is Entry {
	if (!isRecord(value) || !isCount(value.index) || value.index === 0 || !isCount(value.term)) return false;
	if (value.kind === "noop") return true;
	if (value.kind === "data") return value.data instanceof Uint8Array;
	return value.kind === "config" && isConfig(value.config);
}

function isEntries(value: unknown): value is Entry[] {
	return Array.isArray(value) && value.every(isEntry);
}

/**
 * Tells whether a value has the exact shape of a message between members.
 * A node and a witness drop everything else, so a transport may pass on whatever it decoded.
 *
 * @param value - What the transport received.
 * @returns `true` when it is a well-formed message.
 */
export function isMessage(value: unknown): value is Message {
	if (!isRecord(value) || !isCount(value.term)) return false;
	switch (value.type) {
		case "prevote":
			return isCount(value.generation) && isCount(value.lastIndex) && isCount(value.lastTerm);
		case "prevoteReply":
			return typeof value.granted === "boolean" && isCount(value.voterTerm);
		case "vote":
			return isCount(value.generation) && isCount(value.lastIndex) && isCount(value.lastTerm) && typeof value.transfer === "boolean";
		case "voteReply":
			return typeof value.granted === "boolean";
		case "append":
			return (
				isCount(value.seq) &&
				isCount(value.prevIndex) &&
				isCount(value.prevTerm) &&
				isEntries(value.entries) &&
				isCount(value.commit) &&
				isCount(value.generation) &&
				isTime(value.sentAt) &&
				isTime(value.wallSentAt) &&
				(value.clockOffset === undefined || isTime(value.clockOffset))
			);
		case "appendReply":
			return (
				isCount(value.seq) &&
				typeof value.success === "boolean" &&
				typeof value.matchIndex === "number" &&
				Number.isSafeInteger(value.matchIndex) &&
				value.matchIndex >= -1 &&
				isTime(value.sentAt) &&
				isTime(value.wallSentAt) &&
				isTime(value.wallAt) &&
				(value.stream === undefined || isCount(value.stream)) &&
				(value.next === undefined || (typeof value.next === "number" && Number.isSafeInteger(value.next) && value.next >= -1))
			);
		case "snapshot": {
			const snapshot = value.snapshot;
			return (
				isCount(value.seq) &&
				isCount(value.generation) &&
				isTime(value.sentAt) &&
				isTime(value.wallSentAt) &&
				isRecord(snapshot) &&
				isCount(snapshot.index) &&
				isCount(snapshot.term) &&
				isConfig(snapshot.config) &&
				snapshot.data instanceof Uint8Array &&
				isEntries(snapshot.entries)
			);
		}
		case "snapshotChunk":
			return (
				isCount(value.seq) &&
				isCount(value.generation) &&
				isTime(value.sentAt) &&
				isTime(value.wallSentAt) &&
				isCount(value.stream) &&
				isCount(value.number) &&
				isCount(value.index) &&
				isCount(value.indexTerm) &&
				(value.config === undefined || isConfig(value.config)) &&
				value.data instanceof Uint8Array &&
				typeof value.last === "boolean"
			);
		case "timeoutNow":
			return true;
		default:
			return false;
	}
}
