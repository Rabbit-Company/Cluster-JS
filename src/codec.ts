import type { Entry, Message } from "./types.ts";
import { isMessage } from "./validate.ts";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

function strip(entries: Entry[], blobs: Uint8Array[]): unknown[] {
	return entries.map((entry) => {
		if (entry.kind !== "data") return entry;
		blobs.push(entry.data);
		return { index: entry.index, term: entry.term, kind: "data", data: entry.data.length };
	});
}

/**
 * Turns a message into bytes for the wire. The fields travel as JSON and the data of entries and snapshots
 * follows as raw bytes, so nothing is base64 encoded.
 *
 * @param message - The message to encode.
 * @param prefix - How many bytes to leave free at the start, for a transport that writes its own header there.
 * @returns The bytes, with `prefix` zero bytes in front.
 */
export function encodeMessage(message: Message, prefix = 0): Uint8Array {
	const blobs: Uint8Array[] = [];
	let wire: unknown = message;
	if (message.type === "append") {
		wire = { ...message, entries: strip(message.entries, blobs) };
	} else if (message.type === "snapshot") {
		blobs.push(message.snapshot.data);
		wire = { ...message, snapshot: { ...message.snapshot, data: message.snapshot.data.length, entries: strip(message.snapshot.entries, blobs) } };
	} else if (message.type === "snapshotChunk") {
		blobs.push(message.data);
		wire = { ...message, data: message.data.length };
	}
	const json = encoder.encode(JSON.stringify(wire));
	let length = prefix + 4 + json.length;
	for (const blob of blobs) length += blob.length;
	const out = new Uint8Array(length);
	new DataView(out.buffer).setUint32(prefix, json.length);
	out.set(json, prefix + 4);
	let offset = prefix + 4 + json.length;
	for (const blob of blobs) {
		out.set(blob, offset);
		offset += blob.length;
	}
	return out;
}

/**
 * Reads a message that {@link encodeMessage} wrote. It never throws and copies the data it returns,
 * so the caller may reuse the buffer.
 *
 * @param bytes - The bytes from the wire, without any prefix.
 * @returns The message, or `null` when the bytes are not a well-formed message.
 */
export function decodeMessage(bytes: Uint8Array): Message | null {
	if (bytes.length < 4) return null;
	const jsonLength = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(0);
	if (4 + jsonLength > bytes.length) return null;
	let value: unknown;
	try {
		value = JSON.parse(decoder.decode(bytes.subarray(4, 4 + jsonLength)));
	} catch {
		return null;
	}
	if (typeof value !== "object" || value === null || Array.isArray(value)) return null;

	let offset = 4 + jsonLength;
	const take = (length: unknown): Uint8Array | null => {
		if (typeof length !== "number" || !Number.isSafeInteger(length) || length < 0 || offset + length > bytes.length) return null;
		const blob = new Uint8Array(bytes.subarray(offset, offset + length));
		offset += length;
		return blob;
	};
	const restore = (entries: unknown): boolean => {
		if (!Array.isArray(entries)) return false;
		for (const entry of entries as unknown[]) {
			if (typeof entry !== "object" || entry === null) return false;
			const record = entry as Record<string, unknown>;
			if (record.kind !== "data") continue;
			const blob = take(record.data);
			if (!blob) return false;
			record.data = blob;
		}
		return true;
	};

	const record = value as Record<string, unknown>;
	if (record.type === "append") {
		if (!restore(record.entries)) return null;
	} else if (record.type === "snapshot") {
		const snapshot = record.snapshot;
		if (typeof snapshot !== "object" || snapshot === null) return null;
		const inner = snapshot as Record<string, unknown>;
		const blob = take(inner.data);
		if (!blob) return null;
		inner.data = blob;
		if (!restore(inner.entries)) return null;
	} else if (record.type === "snapshotChunk") {
		const blob = take(record.data);
		if (!blob) return null;
		record.data = blob;
	}
	if (offset !== bytes.length) return null;
	return isMessage(value) ? value : null;
}
