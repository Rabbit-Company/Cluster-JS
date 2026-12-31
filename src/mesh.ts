/**
 * The network between the members of a cluster: one TLS 1.3 connection per pair, with every member pinned by the
 * fingerprint of its own certificate, so no certificate authority, shared password or renewal is involved.
 *
 * A {@link Mesh} carries the messages of a `ClusterNode` or a `Witness`, requests between members with an answer,
 * and events without one. New members join with a one-time code from {@link Mesh.createJoinCode}.
 * It needs `node:tls`, so it runs on Bun and Node.js.
 *
 * @example
 * ```ts
 * import { ClusterNode, MemoryLogStore } from "@rabbit-company/cluster";
 * import { Mesh, generateIdentity } from "@rabbit-company/cluster/mesh";
 *
 * const identity = await generateIdentity();
 * const mesh = new Mesh({ id: "mail-1", identity, listen: { port: 8026 } });
 * const node = new ClusterNode({
 *   id: "mail-1",
 *   store: new MemoryLogStore(),
 *   transport: mesh.transport,
 *   address: "mail-1.example.com:8026",
 *   fingerprint: identity.fingerprint,
 *   bootstrap: true,
 * });
 *
 * await node.start();
 * mesh.attach(node);
 * await mesh.start();
 * setInterval(() => node.tick(), 25);
 *
 * const code = mesh.createJoinCode();
 * ```
 *
 * @module
 */
import { createHash, randomBytes } from "node:crypto";
import tls from "node:tls";
import { decodeMessage, encodeMessage } from "./codec.ts";
import { ClusterError, type ClusterErrorCode } from "./errors.ts";
import { certificateDer, fromBase64Url, isFingerprint, toBase64Url, type Identity } from "./identity.ts";
import type { ClusterNode } from "./node.ts";
import type { Member, MemberKind, Message, Transport } from "./types.ts";
import { isConfig } from "./validate.ts";
import type { Witness } from "./witness.ts";

export { certificateDer, fingerprintOf, generateIdentity, isFingerprint } from "./identity.ts";
export type { Identity } from "./identity.ts";

/** The members a mesh connects to, and how new that list is. */
export interface Roster {
	/** The generation of the membership the list comes from. */
	generation: number;
	/** The log entry that set the membership. */
	index: number;
	/** Every member. Only members with a fingerprint can connect. */
	members: Member[];
}

/** Something that happened on a mesh. */
export type MeshEvent =
	| { type: "connected"; id: string; outbound: boolean; info?: Record<string, string> }
	| { type: "disconnected"; id: string; reason: string }
	| { type: "rejected"; id?: string; address?: string; reason: string }
	| { type: "roster"; roster: Roster };

/** What a mesh reports about one other member. */
export interface MeshPeerStatus {
	/** The id of the member. */
	id: string;
	/** The address the mesh dials the member at, when it has one. */
	address?: string;
	/** Whether a connection to the member is open. */
	connected: boolean;
	/** Whether this side opened the connection. */
	outbound?: boolean;
	/** The last measured round trip in milliseconds. */
	roundTrip?: number;
	/** What the member last told about itself with `info`. It stays after the connection dropped and is gone after a restart of this mesh. */
	info?: Record<string, string>;
}

/** What a mesh reports about itself. */
export interface MeshStatus {
	/** The id of this member. */
	id: string;
	/** The fingerprint of this member's certificate. */
	fingerprint: string;
	/** The port the mesh listens on, when it listens. */
	port?: number;
	/** The members the mesh connects to. */
	roster: Roster;
	/** The other members and the state of their connections. */
	peers: MeshPeerStatus[];
}

/** Handles a request from another member. What it returns is the answer, and what it throws reaches the caller as a `ClusterError`. */
export type RequestHandler = (from: string, body: Uint8Array) => Uint8Array | void | Promise<Uint8Array | void>;

/** Options of a {@link Mesh}. */
export interface MeshOptions {
	/** The id of this member. */
	id: string;
	/** The certificate and key of this member, from `generateIdentity`. */
	identity: Identity;
	/** Where to accept connections. A member that leaves it off only dials out, which is enough behind a router. */
	listen?: { port: number; hostname?: string };
	/** The members known from an earlier run or from `joinCluster`. A mesh attached to a node takes them from the node. */
	roster?: Roster;
	/**
	 * What this member tells every other member about itself when a connection opens, such as a name and the version
	 * of your application. The others find it in `status().peers` and in the `connected` event. At most 16 entries of
	 * text, with names of up to 32 characters and values of up to 128.
	 */
	info?: Record<string, string>;
	/** Called for every cluster message, when nothing is attached. */
	onMessage?: (from: string, message: Message) => void;
	/** Called for everything that happens on the mesh. Save the roster of a `roster` event to pass it back at the next start. */
	onEvent?: (event: MeshEvent) => void;
	/** Milliseconds a connection may take to open and to say who it is. Default: 5000. */
	connectTimeout?: number;
	/** Milliseconds of silence after which a connection is dropped and opened again. Default: 10000. */
	idleTimeout?: number;
	/** Milliseconds of silence after which a ping is sent. Default: 2000. */
	pingInterval?: number;
	/** Milliseconds a request waits for its answer. Default: 10000. */
	requestTimeout?: number;
	/** The first delay before a failed connection is tried again, in milliseconds. It doubles up to `maxReconnectDelay`. Default: 250. */
	reconnectDelay?: number;
	/** The longest delay between two attempts, in milliseconds. Default: 5000. */
	maxReconnectDelay?: number;
	/** The largest frame a member may send, in bytes. Default: 64 MiB. */
	maxFrameBytes?: number;
	/** How many bytes may wait to be sent to one member before cluster messages and events to it are dropped. Default: 64 MiB. */
	maxBacklogBytes?: number;
	/** How many connections may be open without having said who they are. Default: 64. */
	maxPendingConnections?: number;
}

/** Options of {@link Mesh.createJoinCode}. */
export interface JoinCodeOptions {
	/** The address the new member dials. Default: this member's address in the roster. */
	address?: string;
	/** Milliseconds the code stays valid. Default: one hour. */
	ttl?: number;
}

/** Options of {@link joinCluster}. */
export interface JoinOptions {
	/** The code from {@link Mesh.createJoinCode}. */
	code: string;
	/** The id the new member wants. */
	id: string;
	/** Whether it holds data or only votes. Default: `node`. */
	kind?: MemberKind;
	/** The new member's own certificate and key. */
	identity: Identity;
	/** Where the others reach the new member. Leave it off for a member that only dials out. */
	address?: string;
	/**
	 * The port the new member listens on. Without an `address`, the member that takes the request then records the
	 * address it sees the connection come from, together with this port. The roster that comes back holds the result.
	 */
	port?: number;
	/** Milliseconds to wait for the answer. Default: 30000. */
	timeout?: number;
}

const PROTOCOL = 1;
const ALPN = "cluster/1";
const GROUPS = "X25519MLKEM768:X25519:P-384";
const EARLY_FRAME_BYTES = 16 * 1024;
const INFO_ENTRIES = 16;
const INFO_NAME = 32;
const INFO_VALUE = 128;
const JOIN_CODE_PREFIX = "cj1";
const JOIN_SECRET_BYTES = 16;
const EMPTY = new Uint8Array(0);
const ADMIT_TIMEOUT = 15_000;
const RETRIED: ReadonlySet<ClusterErrorCode> = new Set<ClusterErrorCode>([
	"not_leader",
	"not_ready",
	"transferring",
	"unreachable",
	"timeout",
	"unknown_outcome",
]);

const FRAME = {
	hello: 1,
	message: 2,
	request: 3,
	response: 4,
	event: 5,
	ping: 6,
	pong: 7,
	join: 8,
	joinReply: 9,
	reject: 10,
	roster: 11,
} as const;

const ERROR_CODES: ReadonlySet<string> = new Set<ClusterErrorCode>([
	"not_leader",
	"not_ready",
	"transferring",
	"discarded",
	"unknown_outcome",
	"timeout",
	"invalid",
	"halted",
	"unreachable",
	"refused",
	"failed",
]);

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

function positive(value: number | undefined, fallback: number, name: string): number {
	if (value === undefined) return fallback;
	if (!Number.isFinite(value) || value <= 0) throw new ClusterError("invalid", `${name} must be a positive number`);
	return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

function readInfo(value: unknown): Record<string, string> | undefined {
	if (!isRecord(value)) return undefined;
	const entries = Object.entries(value);
	if (entries.length > INFO_ENTRIES) return undefined;
	for (const [name, text] of entries) {
		if (name.length === 0 || name.length > INFO_NAME || typeof text !== "string" || text.length > INFO_VALUE) return undefined;
	}
	return Object.fromEntries(entries) as Record<string, string>;
}

function isLabel(value: unknown): value is string {
	return typeof value === "string" && value.length > 0 && value.length <= 255 && !/[\u0000-\u001f\u007f]/u.test(value);
}

function parseJson(bytes: Uint8Array): unknown {
	try {
		return JSON.parse(decoder.decode(bytes));
	} catch {
		return undefined;
	}
}

function json(value: unknown): Uint8Array {
	return encoder.encode(JSON.stringify(value));
}

function frame(type: number, payload: Uint8Array = EMPTY): Buffer {
	const out = Buffer.allocUnsafe(5 + payload.length);
	out.writeUInt32BE(payload.length + 1, 0);
	out[4] = type;
	out.set(payload, 5);
	return out;
}

function sha256(bytes: Uint8Array): Buffer {
	return createHash("sha256").update(bytes).digest();
}

function peerFingerprint(socket: tls.TLSSocket): string | null {
	const raw = socket.getPeerCertificate()?.raw;
	return raw && raw.length > 0 ? toBase64Url(sha256(raw)) : null;
}

function supportedGroups(): string | undefined {
	try {
		tls.createSecureContext({ ecdhCurve: GROUPS });
		return GROUPS;
	} catch {
		return undefined;
	}
}

/**
 * Splits `host:port` or `[ipv6]:port`.
 *
 * @param address - The address to split.
 * @returns The host and the port, or `null` when the address has another shape.
 */
export function parseAddress(address: string): { host: string; port: number } | null {
	const match = /^(?:\[([0-9A-Fa-f:.%]+)\]|([^\s:[\]]+)):(\d{1,5})$/u.exec(address);
	if (!match) return null;
	const port = Number(match[3]);
	if (port < 1 || port > 65535) return null;
	return { host: (match[1] ?? match[2]) as string, port };
}

/**
 * Tells whether a value has the exact shape of a roster.
 *
 * @param value - The value to check.
 * @returns `true` when it is a well-formed roster.
 */
export function isRoster(value: unknown): value is Roster {
	return (
		isRecord(value) && Number.isSafeInteger(value.index) && (value.index as number) >= 0 && isConfig({ generation: value.generation, members: value.members })
	);
}

function cloneRoster(roster: Roster): Roster {
	return { generation: roster.generation, index: roster.index, members: roster.members.map((member) => ({ ...member })) };
}

function newer(a: Roster, b: Roster): boolean {
	return a.generation > b.generation || (a.generation === b.generation && a.index > b.index);
}

function errorOf(value: unknown): ClusterError {
	if (isRecord(value) && typeof value.code === "string" && ERROR_CODES.has(value.code) && typeof value.message === "string") {
		return new ClusterError(value.code as ClusterErrorCode, value.message, { leaderId: typeof value.leaderId === "string" ? value.leaderId : null });
	}
	return new ClusterError("failed", "The other member failed to handle the request");
}

function errorBody(error: unknown): { code: ClusterErrorCode; message: string; leaderId?: string } {
	if (error instanceof ClusterError) {
		return error.leaderId ? { code: error.code, message: error.message, leaderId: error.leaderId } : { code: error.code, message: error.message };
	}
	return { code: "failed", message: "The other member failed to handle the request" };
}

class FrameReader {
	limit: number;
	#chunks: Buffer[] = [];
	#size = 0;
	#need = -1;

	constructor(limit: number) {
		this.limit = limit;
	}

	push(chunk: Buffer, onFrame: (type: number, payload: Buffer) => void): boolean {
		this.#chunks.push(chunk);
		this.#size += chunk.length;
		for (;;) {
			if (this.#need < 0) {
				if (this.#size < 4) return true;
				this.#need = this.#take(4).readUInt32BE(0);
				if (this.#need < 1 || this.#need > this.limit) return false;
			}
			if (this.#size < this.#need) return true;
			const body = this.#take(this.#need);
			this.#need = -1;
			onFrame(body[0] as number, body.subarray(1));
		}
	}

	#take(length: number): Buffer {
		let first = this.#chunks[0] as Buffer;
		if (first.length < length) {
			first = Buffer.concat(this.#chunks, this.#size);
			this.#chunks = [first];
		}
		this.#size -= length;
		if (first.length === length) this.#chunks.shift();
		else this.#chunks[0] = first.subarray(length);
		return first.subarray(0, length);
	}
}

interface Link {
	socket: tls.TLSSocket;
	outbound: boolean;
	expected: string | null;
	fingerprint: string | null;
	peerId: string | null;
	reader: FrameReader;
	closed: boolean;
	busy: boolean;
	greeted: boolean;
	lastReceived: number;
	lastPing: number;
	probe?: number;
	roundTrip?: number;
	timer: ReturnType<typeof setTimeout> | null;
}

interface Peer {
	member: Member;
	info?: Record<string, string>;
	link: Link | null;
	dialing: Link | null;
	timer: ReturnType<typeof setTimeout> | null;
	delay: number;
}

interface PendingRequest {
	link: Link;
	timer: ReturnType<typeof setTimeout>;
	resolve: (body: Uint8Array) => void;
	reject: (error: ClusterError) => void;
}

interface JoinEntry {
	expires: number;
	fingerprint: string | null;
	busy: boolean;
}

interface Candidate {
	id: string;
	kind: MemberKind;
	address?: string;
	fingerprint: string;
}

function isPort(value: unknown): value is number {
	return Number.isInteger(value) && (value as number) >= 1 && (value as number) <= 65535;
}

function seenAddress(remote: string | undefined, port: unknown): string | undefined | null {
	if (!isPort(port)) return null;
	if (!remote) return undefined;
	const host = (remote.startsWith("::ffff:") && remote.includes(".") ? remote.slice(7) : remote).split("%")[0] as string;
	return host.includes(":") ? `[${host}]:${port}` : `${host}:${port}`;
}

function isCandidate(value: unknown): value is Candidate {
	return (
		isRecord(value) &&
		isLabel(value.id) &&
		(value.kind === "node" || value.kind === "witness") &&
		(value.address === undefined || (isLabel(value.address) && parseAddress(value.address) !== null)) &&
		isFingerprint(value.fingerprint)
	);
}

/** The connections of one member to all the others. */
export class Mesh {
	/** The id of this member. */
	readonly id: string;
	/** The fingerprint of this member's certificate. */
	readonly fingerprint: string;
	/** Hands cluster messages to the mesh. Pass it to a `ClusterNode` or a `Witness`. */
	readonly transport: Transport;

	readonly #options: MeshOptions;
	readonly #hello: Buffer;
	readonly #connectTimeout: number;
	readonly #idleTimeout: number;
	readonly #pingInterval: number;
	readonly #requestTimeout: number;
	readonly #reconnectDelay: number;
	readonly #maxReconnectDelay: number;
	readonly #maxFrameBytes: number;
	readonly #maxBacklogBytes: number;
	readonly #maxPending: number;
	readonly #groups = supportedGroups();

	readonly #peers = new Map<string, Peer>();
	readonly #links = new Set<Link>();
	readonly #handlers = new Map<string, RequestHandler>();
	readonly #subscribers = new Map<string, Set<(from: string, body: Uint8Array) => void>>();
	readonly #requests = new Map<number, PendingRequest>();
	readonly #joinCodes = new Map<string, JoinEntry>();
	#roster: Roster = { generation: 0, index: 0, members: [] };
	#receive: ((from: string, message: Message) => void) | null;
	#node: ClusterNode | null = null;
	#server: tls.Server | null = null;
	#port: number | undefined;
	#timer: ReturnType<typeof setInterval> | null = null;
	#nextRequest = 1;
	#started = false;
	#stopped = false;

	/**
	 * Creates a mesh. Nothing connects before {@link start}.
	 *
	 * @param options - The id, the identity and the tuning of the mesh.
	 * @throws {ClusterError} `invalid` for options that make no sense.
	 */
	constructor(options: MeshOptions) {
		if (!isLabel(options.id)) throw new ClusterError("invalid", "A mesh needs an id of 1 to 255 characters without control characters");
		if (!isFingerprint(options.identity?.fingerprint)) throw new ClusterError("invalid", "A mesh needs an identity from generateIdentity");
		const actual = toBase64Url(sha256(certificateDer(options.identity.certificate)));
		if (actual !== options.identity.fingerprint) throw new ClusterError("invalid", "The fingerprint does not belong to the certificate of the identity");
		if (options.roster !== undefined && !isRoster(options.roster)) throw new ClusterError("invalid", "The roster is not well formed");
		if (options.info !== undefined && !readInfo(options.info)) {
			throw new ClusterError("invalid", "info holds at most 16 entries of text, with names of up to 32 characters and values of up to 128");
		}
		this.#options = options;
		this.#hello = frame(
			FRAME.hello,
			json(options.info === undefined ? { protocol: PROTOCOL, id: options.id } : { protocol: PROTOCOL, id: options.id, info: readInfo(options.info) }),
		);
		this.id = options.id;
		this.fingerprint = options.identity.fingerprint;
		this.#connectTimeout = positive(options.connectTimeout, 5000, "connectTimeout");
		this.#idleTimeout = positive(options.idleTimeout, 10_000, "idleTimeout");
		this.#pingInterval = positive(options.pingInterval, 2000, "pingInterval");
		this.#requestTimeout = positive(options.requestTimeout, 10_000, "requestTimeout");
		this.#reconnectDelay = positive(options.reconnectDelay, 250, "reconnectDelay");
		this.#maxReconnectDelay = positive(options.maxReconnectDelay, 5000, "maxReconnectDelay");
		this.#maxFrameBytes = positive(options.maxFrameBytes, 64 * 1024 * 1024, "maxFrameBytes");
		this.#maxBacklogBytes = positive(options.maxBacklogBytes, 64 * 1024 * 1024, "maxBacklogBytes");
		this.#maxPending = positive(options.maxPendingConnections, 64, "maxPendingConnections");
		this.#receive = options.onMessage ?? null;
		this.transport = { send: (to, message) => this.send(to, message) };
		if (options.roster) this.#roster = cloneRoster(options.roster);
		this.handle("cluster:join", async (_from, body) => {
			const candidate = parseJson(body);
			if (!isCandidate(candidate)) throw new ClusterError("invalid", "The join request is not well formed");
			return json(await this.#admit(candidate, false));
		});
	}

	/** The port the mesh listens on, once it has started with `listen`. */
	get port(): number | undefined {
		return this.#port;
	}

	/**
	 * Connects the mesh to a node or a witness: its messages arrive there, and the mesh follows the membership of a node
	 * and lets it admit new members. Call it after the node's own `start`.
	 *
	 * @param member - The node or the witness that runs on this member.
	 */
	attach(member: ClusterNode | Witness): void {
		this.#receive = (from, message) => {
			member.receive(from, message).catch(() => undefined);
		};
		if (!("propose" in member)) return;
		this.#node = member;
		member.subscribe((event) => {
			if (event.type === "config") this.#adopt({ generation: event.config.generation, index: event.index, members: event.config.members });
		});
		const status = member.status();
		if (status.config.members.length > 0) {
			this.#adopt({ generation: status.config.generation, index: status.configIndex, members: status.config.members });
		}
	}

	/**
	 * Starts listening, when `listen` is set, and connects to every member of the roster.
	 *
	 * @throws {ClusterError} `invalid` when it was started or stopped before. Whatever the listener throws passes through.
	 */
	async start(): Promise<void> {
		if (this.#started || this.#stopped) throw new ClusterError("invalid", "A mesh starts only once");
		this.#started = true;
		const listen = this.#options.listen;
		if (listen) {
			const server = tls.createServer({
				cert: this.#options.identity.certificate,
				key: this.#options.identity.privateKey,
				requestCert: true,
				rejectUnauthorized: false,
				minVersion: "TLSv1.3",
				ALPNProtocols: [ALPN],
				handshakeTimeout: this.#connectTimeout,
				...(this.#groups && { ecdhCurve: this.#groups }),
			});
			server.on("secureConnection", (socket) => this.#accept(socket));
			server.on("tlsClientError", () => undefined);
			server.on("error", () => undefined);
			await new Promise<void>((resolve, reject) => {
				const listening = (): void => {
					server.off("error", reject);
					resolve();
				};
				server.once("error", reject);
				if (listen.hostname === undefined) server.listen(listen.port, listening);
				else server.listen(listen.port, listen.hostname, listening);
			});
			const address = server.address();
			if (address && typeof address === "object") this.#port = address.port;
			this.#server = server;
		}
		this.#timer = setInterval(() => this.#sweep(), Math.max(50, Math.min(this.#pingInterval, this.#idleTimeout) / 2));
		this.#timer.unref?.();
		this.#applyRoster();
	}

	/** Closes every connection and stops listening. Requests that wait for an answer fail with `unknown_outcome`. */
	async stop(): Promise<void> {
		if (this.#stopped) return;
		this.#stopped = true;
		if (this.#timer) clearInterval(this.#timer);
		for (const peer of this.#peers.values()) {
			if (peer.timer) clearTimeout(peer.timer);
			peer.timer = null;
		}
		for (const link of [...this.#links]) this.#close(link, "stopped");
		const server = this.#server;
		this.#server = null;
		if (server) await new Promise<void>((resolve) => server.close(() => resolve()));
	}

	/**
	 * Replaces the roster by hand. A mesh attached to a node does this on its own.
	 *
	 * @param roster - The members to connect to.
	 * @throws {ClusterError} `invalid` when the roster is not well formed.
	 */
	setRoster(roster: Roster): void {
		if (!isRoster(roster)) throw new ClusterError("invalid", "The roster is not well formed");
		this.#adopt(roster);
	}

	/**
	 * Sends a cluster message to a member, if it is connected. It never waits and never throws.
	 *
	 * @param to - The member to send to.
	 * @param message - The message.
	 */
	send(to: string, message: Message): void {
		const link = this.#peers.get(to)?.link;
		if (!link || link.socket.writableLength > this.#maxBacklogBytes) return;
		let bytes: Uint8Array;
		try {
			bytes = encodeMessage(message, 5);
		} catch {
			return;
		}
		const out = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
		out.writeUInt32BE(out.length - 4, 0);
		out[4] = FRAME.message;
		this.#write(link, out);
	}

	/**
	 * Registers the handler for requests with a name. Names that start with `cluster:` belong to this package.
	 *
	 * @param name - The name of the request, up to 255 bytes.
	 * @param handler - Answers the request.
	 */
	handle(name: string, handler: RequestHandler): void {
		if (encoder.encode(name).length > 255 || name === "") throw new ClusterError("invalid", "A request name has 1 to 255 bytes");
		this.#handlers.set(name, handler);
	}

	/**
	 * Sends a request to a member and waits for its answer. A request to this member itself runs the handler directly.
	 *
	 * @param to - The member to ask.
	 * @param name - The name its handler was registered with.
	 * @param body - What to send.
	 * @param options - `timeout` in milliseconds, when the default of the mesh does not fit.
	 * @returns The answer.
	 * @throws {ClusterError} `unreachable` when nothing was sent, `timeout` or `unknown_outcome` when the answer never came,
	 * and whatever the handler on the other side threw.
	 */
	async request(to: string, name: string, body: Uint8Array = EMPTY, options: { timeout?: number } = {}): Promise<Uint8Array> {
		const label = encoder.encode(name);
		if (label.length > 255 || label.length === 0) throw new ClusterError("invalid", "A request name has 1 to 255 bytes");
		if (to === this.id) {
			const handler = this.#handlers.get(name);
			if (!handler) throw new ClusterError("invalid", `Nothing handles ${name}`);
			return (await handler(this.id, body)) ?? EMPTY;
		}
		const link = this.#peers.get(to)?.link;
		if (!link) throw new ClusterError("unreachable", `There is no connection to ${to}`);
		if (link.socket.writableLength > this.#maxBacklogBytes) throw new ClusterError("unreachable", `Too much is waiting to be sent to ${to}`);
		const id = this.#nextRequest;
		this.#nextRequest = id >= 0xffff_ffff ? 1 : id + 1;
		const payload = new Uint8Array(5 + label.length + body.length);
		new DataView(payload.buffer).setUint32(0, id);
		payload[4] = label.length;
		payload.set(label, 5);
		payload.set(body, 5 + label.length);
		return await new Promise<Uint8Array>((resolve, reject) => {
			const timer = setTimeout(() => {
				this.#requests.delete(id);
				reject(new ClusterError("timeout", `${to} did not answer ${name} in time`));
			}, options.timeout ?? this.#requestTimeout);
			this.#requests.set(id, { link, timer, resolve, reject });
			this.#write(link, frame(FRAME.request, payload));
		});
	}

	/**
	 * Calls a listener for every event with a name that another member publishes.
	 *
	 * @param name - The name of the event.
	 * @param listener - Called with the sender and the body. What it throws is ignored.
	 * @returns A function that stops the calls.
	 */
	subscribe(name: string, listener: (from: string, body: Uint8Array) => void): () => void {
		let listeners = this.#subscribers.get(name);
		if (!listeners) {
			listeners = new Set();
			this.#subscribers.set(name, listeners);
		}
		listeners.add(listener);
		return () => {
			listeners.delete(listener);
		};
	}

	/**
	 * Sends an event to the connected members, without an answer and without a promise that it arrives.
	 *
	 * @param name - The name of the event, up to 255 bytes.
	 * @param body - What to send.
	 * @param to - The members to send to. Default: every connected member.
	 * @returns How many members it was sent to.
	 */
	publish(name: string, body: Uint8Array = EMPTY, to?: string[]): number {
		const label = encoder.encode(name);
		if (label.length > 255 || label.length === 0) throw new ClusterError("invalid", "An event name has 1 to 255 bytes");
		const payload = new Uint8Array(1 + label.length + body.length);
		payload[0] = label.length;
		payload.set(label, 1);
		payload.set(body, 1 + label.length);
		const out = frame(FRAME.event, payload);
		let sent = 0;
		for (const id of to ?? this.#peers.keys()) {
			const link = this.#peers.get(id)?.link;
			if (!link || link.socket.writableLength > this.#maxBacklogBytes) continue;
			this.#write(link, out);
			sent += 1;
		}
		return sent;
	}

	/**
	 * Creates a code that lets one new member join through this member. The code names this member's address and
	 * fingerprint and holds a secret, so treat it like a password. It works for one identity only and expires.
	 *
	 * @param options - The address to dial and how long the code lasts.
	 * @returns The code to pass to {@link joinCluster} on the new member.
	 * @throws {ClusterError} `invalid` when this member is not attached to a node or has no usable address.
	 */
	createJoinCode(options: JoinCodeOptions = {}): string {
		if (!this.#node) throw new ClusterError("invalid", "Only a mesh attached to a node can admit new members");
		const address = options.address ?? this.#roster.members.find((member) => member.id === this.id)?.address;
		if (!address || !parseAddress(address)) throw new ClusterError("invalid", "A join code needs the address of this member as host:port");
		const ttl = positive(options.ttl, 3_600_000, "ttl");
		this.#pruneJoinCodes();
		const secret = randomBytes(JOIN_SECRET_BYTES);
		this.#joinCodes.set(sha256(secret).toString("hex"), { expires: Date.now() + ttl, fingerprint: null, busy: false });
		const location = encoder.encode(address);
		const bytes = new Uint8Array(32 + JOIN_SECRET_BYTES + location.length);
		bytes.set(fromBase64Url(this.fingerprint) as Uint8Array, 0);
		bytes.set(secret, 32);
		bytes.set(location, 32 + JOIN_SECRET_BYTES);
		return JOIN_CODE_PREFIX + toBase64Url(bytes);
	}

	/**
	 * Reports the roster and the state of every connection.
	 *
	 * @returns The status.
	 */
	status(): MeshStatus {
		const peers: MeshPeerStatus[] = [];
		for (const peer of this.#peers.values()) {
			const status: MeshPeerStatus = { id: peer.member.id, connected: peer.link !== null };
			if (peer.member.address !== undefined) status.address = peer.member.address;
			if (peer.info) status.info = { ...peer.info };
			if (peer.link) {
				status.outbound = peer.link.outbound;
				if (peer.link.roundTrip !== undefined) status.roundTrip = peer.link.roundTrip;
			}
			peers.push(status);
		}
		const status: MeshStatus = { id: this.id, fingerprint: this.fingerprint, roster: cloneRoster(this.#roster), peers };
		if (this.#port !== undefined) status.port = this.#port;
		return status;
	}

	#emit(event: MeshEvent): void {
		try {
			this.#options.onEvent?.(event);
		} catch {}
	}

	#adopt(roster: Roster): void {
		this.#roster = cloneRoster(roster);
		this.#emit({ type: "roster", roster: cloneRoster(roster) });
		if (this.#started && !this.#stopped) this.#applyRoster();
	}

	#applyRoster(): void {
		const wanted = new Map<string, Member>();
		for (const member of this.#roster.members) {
			if (member.id !== this.id && isFingerprint(member.fingerprint) && member.fingerprint !== this.fingerprint) wanted.set(member.id, member);
		}
		for (const [id, peer] of this.#peers) {
			const member = wanted.get(id);
			if (member && member.fingerprint === peer.member.fingerprint) {
				const moved = member.address !== peer.member.address;
				peer.member = { ...member };
				if (moved && !peer.link) {
					if (peer.dialing) this.#close(peer.dialing, "moved");
					this.#retry(peer, 0);
				}
				continue;
			}
			if (peer.dialing) this.#close(peer.dialing, "removed");
			if (peer.link) this.#close(peer.link, "removed");
			if (peer.timer) clearTimeout(peer.timer);
			peer.timer = null;
			this.#peers.delete(id);
		}
		for (const [id, member] of wanted) {
			if (this.#peers.has(id)) continue;
			const peer: Peer = { member: { ...member }, link: null, dialing: null, timer: null, delay: this.#reconnectDelay };
			this.#peers.set(id, peer);
			this.#retry(peer, 0);
		}
		const out = frame(FRAME.roster, json(this.#roster));
		for (const peer of this.#peers.values()) {
			if (peer.link) this.#write(peer.link, out);
		}
	}

	#retry(peer: Peer, delay: number): void {
		if (this.#stopped || peer.timer || peer.link || peer.dialing || !peer.member.address) return;
		peer.timer = setTimeout(() => {
			peer.timer = null;
			if (this.#peers.get(peer.member.id) === peer) this.#dial(peer);
		}, delay);
		peer.timer.unref?.();
	}

	#dial(peer: Peer): void {
		if (this.#stopped || peer.link || peer.dialing) return;
		const target = peer.member.address ? parseAddress(peer.member.address) : null;
		if (!target) return;
		let socket: tls.TLSSocket;
		try {
			socket = tls.connect({
				host: target.host,
				port: target.port,
				cert: this.#options.identity.certificate,
				key: this.#options.identity.privateKey,
				rejectUnauthorized: false,
				checkServerIdentity: () => undefined,
				minVersion: "TLSv1.3",
				ALPNProtocols: [ALPN],
				...(this.#groups && { ecdhCurve: this.#groups }),
			});
		} catch {
			this.#backOff(peer);
			return;
		}
		const link = this.#track(socket, true, peer.member.id);
		peer.dialing = link;
		socket.once("secureConnect", () => {
			if (link.closed) return;
			link.fingerprint = peerFingerprint(socket);
			if (socket.alpnProtocol !== ALPN || link.fingerprint !== peer.member.fingerprint) {
				this.#emit({ type: "rejected", id: peer.member.id, address: peer.member.address as string, reason: "wrong_identity" });
				this.#close(link, "wrong_identity");
				return;
			}
			if (peer.link) {
				this.#abandon(peer, link);
				return;
			}
			link.greeted = true;
			this.#write(link, this.#hello);
		});
	}

	#abandon(peer: Peer, link: Link): void {
		if (peer.dialing === link) peer.dialing = null;
		link.expected = null;
		this.#close(link, "duplicate");
	}

	#backOff(peer: Peer): void {
		const delay = peer.delay * (0.5 + Math.random() * 0.5);
		peer.delay = Math.min(this.#maxReconnectDelay, peer.delay * 2);
		this.#retry(peer, delay);
	}

	#accept(socket: tls.TLSSocket): void {
		let pending = 0;
		for (const link of this.#links) {
			if (!link.outbound && !link.peerId) pending += 1;
		}
		if (this.#stopped || pending >= this.#maxPending) {
			socket.destroy();
			return;
		}
		const link = this.#track(socket, false, null);
		link.fingerprint = peerFingerprint(socket);
		if (socket.alpnProtocol !== ALPN || !link.fingerprint) this.#close(link, "no_identity");
	}

	#track(socket: tls.TLSSocket, outbound: boolean, expected: string | null): Link {
		const now = performance.now();
		const link: Link = {
			socket,
			outbound,
			expected,
			fingerprint: null,
			peerId: null,
			reader: new FrameReader(EARLY_FRAME_BYTES),
			closed: false,
			busy: false,
			greeted: false,
			lastReceived: now,
			lastPing: now,
			timer: null,
		};
		this.#links.add(link);
		link.timer = setTimeout(() => {
			link.timer = null;
			if (!link.peerId && !link.busy) this.#close(link, "timeout");
		}, this.#connectTimeout);
		link.timer.unref?.();
		socket.setNoDelay(true);
		socket.setKeepAlive(true, 30_000);
		socket.on("data", (chunk: Buffer) => {
			if (link.closed) return;
			link.lastReceived = performance.now();
			const fine = link.reader.push(chunk, (type, payload) => {
				if (!link.closed) this.#onFrame(link, type, payload);
			});
			if (!fine) this.#close(link, "frame_too_large");
		});
		socket.on("error", () => this.#close(link, "error"));
		socket.on("close", () => this.#close(link, "closed"));
		socket.on("end", () => this.#close(link, "closed"));
		return link;
	}

	#write(link: Link, bytes: Buffer): void {
		if (link.closed) return;
		try {
			link.socket.write(bytes);
		} catch {
			this.#close(link, "error");
		}
	}

	#close(link: Link, reason: string): void {
		if (link.closed) return;
		link.closed = true;
		this.#links.delete(link);
		if (link.timer) clearTimeout(link.timer);
		link.timer = null;
		try {
			link.socket.destroy();
		} catch {}
		for (const [id, request] of this.#requests) {
			if (request.link !== link) continue;
			this.#requests.delete(id);
			clearTimeout(request.timer);
			request.reject(new ClusterError("unknown_outcome", "The connection closed before the answer came"));
		}
		const id = link.peerId ?? link.expected;
		const peer = id ? this.#peers.get(id) : undefined;
		if (!peer) return;
		if (peer.dialing === link) {
			peer.dialing = null;
			if (!link.peerId) this.#backOff(peer);
		}
		if (peer.link === link) {
			peer.link = null;
			this.#emit({ type: "disconnected", id: peer.member.id, reason });
			this.#retry(peer, this.#reconnectDelay * Math.random());
		}
	}

	#establish(link: Link, id: string, info: Record<string, string> | undefined): void {
		const peer = this.#peers.get(id);
		if (!peer) {
			this.#close(link, "removed");
			return;
		}
		const current = peer.link;
		link.peerId = id;
		link.reader.limit = this.#maxFrameBytes;
		if (link.timer) clearTimeout(link.timer);
		link.timer = null;
		if (peer.dialing === link) peer.dialing = null;
		else if (peer.dialing) this.#abandon(peer, peer.dialing);
		if (peer.timer) clearTimeout(peer.timer);
		peer.timer = null;
		peer.delay = this.#reconnectDelay;
		peer.link = link;
		if (current) {
			current.peerId = null;
			current.expected = null;
			this.#close(current, "replaced");
		}
		const event: MeshEvent = { type: "connected", id, outbound: link.outbound };
		if (info) {
			peer.info = info;
			event.info = { ...info };
		} else {
			delete peer.info;
		}
		this.#emit(event);
		this.#write(link, frame(FRAME.roster, json(this.#roster)));
	}

	#refuse(link: Link, reason: string): void {
		this.#finish(link, frame(FRAME.reject, json({ reason })));
	}

	#finish(link: Link, bytes: Buffer): void {
		this.#write(link, bytes);
		link.closed = true;
		this.#links.delete(link);
		if (link.timer) clearTimeout(link.timer);
		link.timer = null;
		link.socket.end();
		const timer = setTimeout(() => link.socket.destroy(), 1000);
		timer.unref?.();
	}

	#onFrame(link: Link, type: number, payload: Buffer): void {
		if (!link.peerId) {
			this.#onEarlyFrame(link, type, payload);
			return;
		}
		const from = link.peerId;
		switch (type) {
			case FRAME.message: {
				const message = decodeMessage(payload);
				if (!message) {
					this.#close(link, "protocol");
					return;
				}
				try {
					this.#receive?.(from, message);
				} catch {}
				return;
			}
			case FRAME.request:
				this.#onRequest(link, from, payload);
				return;
			case FRAME.response: {
				if (payload.length < 5) {
					this.#close(link, "protocol");
					return;
				}
				const id = payload.readUInt32BE(0);
				const request = this.#requests.get(id);
				if (!request || request.link !== link) return;
				this.#requests.delete(id);
				clearTimeout(request.timer);
				if (payload[4] === 0) request.resolve(new Uint8Array(payload.subarray(5)));
				else request.reject(errorOf(parseJson(payload.subarray(5))));
				return;
			}
			case FRAME.event: {
				const length = payload[0];
				if (length === undefined || length === 0 || payload.length < 1 + length) {
					this.#close(link, "protocol");
					return;
				}
				let name: string;
				try {
					name = decoder.decode(payload.subarray(1, 1 + length));
				} catch {
					this.#close(link, "protocol");
					return;
				}
				const listeners = this.#subscribers.get(name);
				if (!listeners || listeners.size === 0) return;
				const body = new Uint8Array(payload.subarray(1 + length));
				for (const listener of [...listeners]) {
					try {
						listener(from, body);
					} catch {}
				}
				return;
			}
			case FRAME.ping:
				if (payload.length === 8) this.#write(link, frame(FRAME.pong, payload));
				return;
			case FRAME.pong:
				if (payload.length === 8) {
					const roundTrip = performance.now() - payload.readDoubleBE(0);
					if (roundTrip >= 0 && roundTrip < this.#idleTimeout) link.roundTrip = roundTrip;
				}
				return;
			case FRAME.roster: {
				if (this.#node && this.#node.status().config.members.length > 0) return;
				const roster = parseJson(payload);
				if (isRoster(roster) && newer(roster, this.#roster)) this.#adopt(roster);
				return;
			}
			default:
				this.#close(link, "protocol");
		}
	}

	#onEarlyFrame(link: Link, type: number, payload: Buffer): void {
		const value = parseJson(payload);
		if (link.outbound) {
			if (type === FRAME.hello && isRecord(value) && value.protocol === PROTOCOL && value.id === link.expected) {
				this.#establish(link, link.expected as string, readInfo(value.info));
				return;
			}
			const reason = type === FRAME.reject && isRecord(value) && typeof value.reason === "string" ? value.reason.slice(0, 64) : "protocol";
			const peer = link.expected ? this.#peers.get(link.expected) : undefined;
			if (reason === "duplicate" && peer) {
				this.#abandon(peer, link);
				this.#retry(peer, this.#reconnectDelay);
				return;
			}
			const event: MeshEvent = { type: "rejected", reason };
			if (peer) {
				event.id = peer.member.id;
				if (peer.member.address !== undefined) event.address = peer.member.address;
			}
			this.#emit(event);
			this.#close(link, reason);
			return;
		}
		if (type === FRAME.hello) {
			if (!isRecord(value) || value.protocol !== PROTOCOL) {
				this.#refuse(link, "protocol");
				return;
			}
			const peer = typeof value.id === "string" ? this.#peers.get(value.id) : undefined;
			if (!peer || peer.member.fingerprint !== link.fingerprint) {
				this.#refuse(link, "not_member");
				return;
			}
			if (this.id < peer.member.id && (peer.dialing?.greeted || peer.link?.outbound)) {
				if (peer.link) {
					peer.link.probe = performance.now();
					peer.link.lastPing = peer.link.probe;
					const payload = Buffer.allocUnsafe(8);
					payload.writeDoubleBE(peer.link.probe, 0);
					this.#write(peer.link, frame(FRAME.ping, payload));
				}
				this.#refuse(link, "duplicate");
				return;
			}
			this.#write(link, this.#hello);
			this.#establish(link, peer.member.id, readInfo(value.info));
			return;
		}
		if (type === FRAME.join && !link.busy) {
			link.busy = true;
			void this.#onJoin(link, value);
			return;
		}
		this.#close(link, "protocol");
	}

	#onRequest(link: Link, from: string, payload: Buffer): void {
		const length = payload[4];
		if (length === undefined || length === 0 || payload.length < 5 + length) {
			this.#close(link, "protocol");
			return;
		}
		const id = new Uint8Array(payload.subarray(0, 4));
		let name: string;
		try {
			name = decoder.decode(payload.subarray(5, 5 + length));
		} catch {
			this.#close(link, "protocol");
			return;
		}
		const body = new Uint8Array(payload.subarray(5 + length));
		const answer = (status: number, content: Uint8Array): void => {
			const out = new Uint8Array(5 + content.length);
			out.set(id, 0);
			out[4] = status;
			out.set(content, 5);
			this.#write(link, frame(FRAME.response, out));
		};
		const handler = this.#handlers.get(name);
		if (!handler) {
			answer(1, json({ code: "invalid", message: `Nothing handles ${name}` }));
			return;
		}
		Promise.resolve()
			.then(() => handler(from, body))
			.then(
				(result) => answer(0, result ?? EMPTY),
				(error: unknown) => answer(1, json(errorBody(error))),
			);
	}

	async #onJoin(link: Link, value: unknown): Promise<void> {
		const reply = (body: unknown): void => this.#finish(link, frame(FRAME.joinReply, json(body)));
		const refused = { ok: false, code: "refused", message: "The join code is wrong, used or expired" };
		const secret = isRecord(value) && typeof value.secret === "string" ? fromBase64Url(value.secret) : null;
		const seen = isRecord(value) && value.address === undefined && value.port !== undefined;
		const address = isRecord(value) ? (seen ? seenAddress(link.socket.remoteAddress, value.port) : value.address) : undefined;
		const candidate = isRecord(value) ? { id: value.id, kind: value.kind, address, fingerprint: link.fingerprint } : null;
		if (!secret || secret.length !== JOIN_SECRET_BYTES || address === null || !isCandidate(candidate)) {
			reply({ ok: false, code: "invalid", message: "The join request is not well formed" });
			return;
		}
		this.#pruneJoinCodes();
		const entry = this.#joinCodes.get(sha256(secret).toString("hex"));
		if (!entry || (entry.fingerprint !== null && entry.fingerprint !== candidate.fingerprint)) {
			reply(refused);
			return;
		}
		if (entry.busy) {
			reply({ ok: false, code: "not_ready", message: "This join code is being used right now" });
			return;
		}
		entry.busy = true;
		try {
			const roster = await this.#admit(candidate, true);
			entry.fingerprint = candidate.fingerprint;
			reply({ ok: true, roster });
		} catch (error) {
			reply({ ok: false, ...errorBody(error) });
		} finally {
			entry.busy = false;
		}
	}

	async #admit(candidate: Candidate, forward: boolean): Promise<Roster> {
		const node = this.#node;
		if (!node) throw new ClusterError("refused", "This member cannot admit others");
		const deadline = Date.now() + ADMIT_TIMEOUT;
		for (;;) {
			const status = node.status();
			const existing = status.config.members.find((member) => member.id === candidate.id);
			if (existing) {
				if (existing.fingerprint !== candidate.fingerprint || existing.kind !== candidate.kind) {
					throw new ClusterError("refused", `The id ${candidate.id} belongs to another member`);
				}
				return { generation: status.config.generation, index: status.configIndex, members: status.config.members };
			}
			if (status.config.members.some((member) => member.fingerprint === candidate.fingerprint)) {
				throw new ClusterError("refused", "This identity is already a member under another id");
			}
			let failure: ClusterError;
			try {
				if (status.role === "leader") {
					await node.addMember(candidate);
					continue;
				}
				if (!forward || !status.leaderId) throw new ClusterError("not_leader", "This member does not lead", { leaderId: status.leaderId });
				const roster = parseJson(await this.request(status.leaderId, "cluster:join", json(candidate), { timeout: ADMIT_TIMEOUT }));
				if (!isRoster(roster)) throw new ClusterError("failed", "The leader answered the join request with something else than a roster");
				return roster;
			} catch (error) {
				if (!(error instanceof ClusterError) || !forward || !RETRIED.has(error.code)) throw error;
				failure = error;
			}
			if (this.#stopped || Date.now() >= deadline) throw failure;
			await new Promise((resolve) => setTimeout(resolve, 100));
		}
	}

	#pruneJoinCodes(): void {
		const now = Date.now();
		for (const [key, entry] of this.#joinCodes) {
			if (entry.expires <= now && !entry.busy) this.#joinCodes.delete(key);
		}
	}

	#sweep(): void {
		const now = performance.now();
		for (const link of [...this.#links]) {
			if (!link.peerId) continue;
			if (link.probe !== undefined && link.lastReceived > link.probe) link.probe = undefined;
			if (now - link.lastReceived > this.#idleTimeout || (link.probe !== undefined && now - link.probe > this.#pingInterval)) {
				this.#close(link, "idle");
				continue;
			}
			if (now - link.lastPing >= this.#pingInterval) {
				link.lastPing = now;
				const payload = Buffer.allocUnsafe(8);
				payload.writeDoubleBE(now, 0);
				this.#write(link, frame(FRAME.ping, payload));
			}
		}
		this.#pruneJoinCodes();
	}
}

/**
 * Asks a member to let this one into its cluster, with a code from {@link Mesh.createJoinCode}.
 * The connection is only trusted when the other side proves it holds the certificate the code names.
 *
 * @param options - The code, the id and the identity of the new member.
 * @returns The roster of the cluster. Pass it to the new member's {@link Mesh} as `roster`.
 * @throws {ClusterError} `invalid` for a malformed code, `unreachable` when the member cannot be reached,
 * `refused` when it turns the request down, and `timeout`.
 */
export async function joinCluster(options: JoinOptions): Promise<Roster> {
	const bytes = options.code.startsWith(JOIN_CODE_PREFIX) ? fromBase64Url(options.code.slice(JOIN_CODE_PREFIX.length)) : null;
	if (!bytes || bytes.length <= 32 + JOIN_SECRET_BYTES) throw new ClusterError("invalid", "This is not a join code");
	const fingerprint = toBase64Url(bytes.subarray(0, 32));
	const secret = toBase64Url(bytes.subarray(32, 32 + JOIN_SECRET_BYTES));
	let address: string;
	try {
		address = decoder.decode(bytes.subarray(32 + JOIN_SECRET_BYTES));
	} catch {
		throw new ClusterError("invalid", "This is not a join code");
	}
	const target = parseAddress(address);
	if (!target) throw new ClusterError("invalid", "This is not a join code");
	if (!isLabel(options.id)) throw new ClusterError("invalid", "A member needs an id of 1 to 255 characters without control characters");
	if (options.address !== undefined && !parseAddress(options.address)) throw new ClusterError("invalid", "The address must be host:port");
	if (options.port !== undefined && !isPort(options.port)) throw new ClusterError("invalid", "The port must be a number from 1 to 65535");
	const timeout = positive(options.timeout, 30_000, "timeout");
	const groups = supportedGroups();

	return await new Promise<Roster>((resolve, reject) => {
		let done = false;
		let socket: tls.TLSSocket | null = null;
		const reader = new FrameReader(4 * 1024 * 1024);
		const finish = (error: ClusterError | null, roster?: Roster): void => {
			if (done) return;
			done = true;
			clearTimeout(timer);
			socket?.destroy();
			if (error) reject(error);
			else resolve(roster as Roster);
		};
		const timer = setTimeout(() => finish(new ClusterError("timeout", `${address} did not answer the join request in time`)), timeout);
		try {
			socket = tls.connect({
				host: target.host,
				port: target.port,
				cert: options.identity.certificate,
				key: options.identity.privateKey,
				rejectUnauthorized: false,
				checkServerIdentity: () => undefined,
				minVersion: "TLSv1.3",
				ALPNProtocols: [ALPN],
				...(groups && { ecdhCurve: groups }),
			});
		} catch (cause) {
			finish(new ClusterError("unreachable", `Could not connect to ${address}`, { cause }));
			return;
		}
		const opened = socket;
		opened.once("secureConnect", () => {
			if (opened.alpnProtocol !== ALPN || peerFingerprint(opened) !== fingerprint) {
				finish(new ClusterError("refused", `The member at ${address} is not the one this join code names`));
				return;
			}
			const request: Record<string, unknown> = { secret, id: options.id, kind: options.kind ?? "node" };
			if (options.address !== undefined) request.address = options.address;
			else if (options.port !== undefined) request.port = options.port;
			opened.write(frame(FRAME.join, json(request)));
		});
		opened.on("data", (chunk: Buffer) => {
			const fine = reader.push(chunk, (type, payload) => {
				const value = parseJson(payload);
				if (type !== FRAME.joinReply || !isRecord(value)) {
					finish(new ClusterError("failed", `${address} answered the join request with something else`));
					return;
				}
				if (value.ok !== true) {
					finish(errorOf(value));
					return;
				}
				const roster = value.roster;
				const self = isRoster(roster) ? roster.members.find((member) => member.id === options.id) : undefined;
				if (!isRoster(roster) || self?.fingerprint !== options.identity.fingerprint) {
					finish(new ClusterError("failed", `${address} answered the join request with a roster that lacks this member`));
					return;
				}
				finish(null, cloneRoster(roster));
			});
			if (!fine) finish(new ClusterError("failed", `${address} answered the join request with too much data`));
		});
		opened.on("error", (cause) => finish(new ClusterError("unreachable", `Could not connect to ${address}`, { cause })));
		opened.on("close", () => finish(new ClusterError("unreachable", `${address} closed the connection before it answered`)));
	});
}
