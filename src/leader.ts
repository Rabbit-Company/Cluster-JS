/**
 * Helpers for the work only the leader may do: calls that any member sends to the leader, whole HTTP requests
 * forwarded to it, and jobs that run on the leader alone.
 *
 * @example
 * ```ts
 * import { LeaderCalls, LeaderJobs, RequestForwarder, isWriteRequest } from "@rabbit-company/cluster/leader";
 *
 * const calls = new LeaderCalls({ node, mesh });
 * const forwarder = new RequestForwarder({ calls, handler: (request) => app.fetch(request) });
 *
 * Bun.serve({
 *   fetch: (request) => (isWriteRequest(request) ? forwarder.forward(request) : app.fetch(request)),
 * });
 *
 * const jobs = new LeaderJobs({ node });
 * jobs.every("outbox", 5000, () => sendWaitingMail());
 * jobs.start();
 * ```
 *
 * @module
 */
import { ClusterError } from "./errors.ts";
import type { ClusterEvent, ClusterStatus } from "./types.ts";

/** The part of a `ClusterNode` these helpers need. */
export interface LeaderNode {
	/** The id of this member. */
	readonly id: string;
	/** Reports the role, the leader and the membership. */
	status(): ClusterStatus;
	/** Listens to the node's events. The function it returns stops listening. */
	subscribe(listener: (event: ClusterEvent) => void): () => void;
}

/** The part of a `Mesh` these helpers need. */
export interface LeaderTransport {
	/** Sets the handler for requests with this name. */
	handle(name: string, handler: (from: string, body: Uint8Array) => Uint8Array | void | Promise<Uint8Array | void>): void;
	/** Sends a request to a member and returns its answer. */
	request(to: string, name: string, body?: Uint8Array, options?: { timeout?: number }): Promise<Uint8Array>;
}

/** Runs on the leader and answers a call. */
export type LeaderHandler = (body: Uint8Array, from: string) => Uint8Array | void | Promise<Uint8Array | void>;

/** Options of {@link LeaderCalls}. */
export interface LeaderCallsOptions {
	/** The node of this member. */
	node: LeaderNode;
	/** The mesh of this member. */
	mesh: LeaderTransport;
	/** Milliseconds a call may take in all, with every new try. Default: 10000. */
	timeout?: number;
	/** Milliseconds between two tries while no leader can take the call. Default: 50. */
	retryDelay?: number;
	/**
	 * Milliseconds a member waits after a call until it holds what the leader wrote, so its own reads show it.
	 * The call resolves after that time in any case. Default: 2000.
	 */
	catchUpTimeout?: number;
}

/** Options of one {@link LeaderCalls.call}. */
export interface LeaderCallOptions {
	/** Milliseconds the call may take in all. Default: the `timeout` of the calls. */
	timeout?: number;
	/** Whether to wait until this member holds what the leader wrote. Default: `true`. */
	catchUp?: boolean;
}

const CALL = "cluster:call";
const RETRY = new Set(["not_leader", "not_ready", "transferring", "unreachable", "discarded"]);
const EMPTY = new Uint8Array(0);
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

function pause(milliseconds: number): Promise<void> {
	return new Promise((done) => setTimeout(done, milliseconds));
}

/**
 * Sends work to the leader from any member.
 *
 * A call that fails before the leader did anything is tried again on its own: while no leader is known, while
 * the leader hands over, and when the node it reached does not lead. A handler therefore has to be safe to run
 * again after it failed with `not_leader`, `not_ready`, `transferring` or `discarded`, which is true for one
 * write through the store. A call whose outcome is not known is never tried again.
 */
export class LeaderCalls {
	readonly #node: LeaderNode;
	readonly #mesh: LeaderTransport;
	readonly #timeout: number;
	readonly #retryDelay: number;
	readonly #catchUpTimeout: number;
	readonly #handlers = new Map<string, LeaderHandler>();

	/**
	 * Creates the calls of one member.
	 *
	 * @param options - The node, the mesh and the timeouts.
	 * @throws {ClusterError} `invalid` for options that make no sense.
	 */
	constructor(options: LeaderCallsOptions) {
		const number = (value: number | undefined, fallback: number, name: string): number => {
			const chosen = value ?? fallback;
			if (!Number.isFinite(chosen) || chosen < 0) throw new ClusterError("invalid", `${name} must not be negative`);
			return chosen;
		};
		this.#node = options.node;
		this.#mesh = options.mesh;
		this.#timeout = number(options.timeout, 10_000, "timeout");
		this.#retryDelay = number(options.retryDelay, 50, "retryDelay");
		this.#catchUpTimeout = number(options.catchUpTimeout, 2000, "catchUpTimeout");
		this.#mesh.handle(CALL, (from, body) => this.#onCall(from, body));
	}

	/** The id of this member. */
	get id(): string {
		return this.#node.id;
	}

	/** Whether this member leads right now. */
	get leading(): boolean {
		return this.#node.status().role === "leader";
	}

	/**
	 * Registers what the leader does for a call. Register the same handlers on every node, because any of them can lead.
	 *
	 * @param name - The name of the call, up to 255 bytes.
	 * @param handler - Runs on the leader with the body and the member that sent it.
	 */
	handle(name: string, handler: LeaderHandler): void {
		const length = encoder.encode(name).length;
		if (length === 0 || length > 255) throw new ClusterError("invalid", "The name of a call has 1 to 255 bytes");
		this.#handlers.set(name, handler);
	}

	/**
	 * Runs a call on the leader and returns its answer. On the leader itself the handler runs directly.
	 *
	 * @param name - The name the handler was registered with.
	 * @param body - What to send.
	 * @param options - The timeout, and whether to wait until this member holds what the leader wrote.
	 * @returns The answer of the handler.
	 * @throws {ClusterError} `timeout` when no leader took the call in time, `unknown_outcome` when the link broke
	 * while the leader worked, and whatever the handler threw.
	 */
	async call(name: string, body: Uint8Array = EMPTY, options: LeaderCallOptions = {}): Promise<Uint8Array> {
		const label = encoder.encode(name);
		if (label.length === 0 || label.length > 255) throw new ClusterError("invalid", "The name of a call has 1 to 255 bytes");
		const deadline = Date.now() + (options.timeout ?? this.#timeout);
		let last: ClusterError | null = null;
		let hint: string | null = null;
		let hops = 0;
		for (;;) {
			const status = this.#node.status();
			const target: string | null = status.role === "leader" ? this.#node.id : (hint ?? status.leaderId);
			hint = null;
			const left = deadline - Date.now();
			if (left <= 0) {
				throw new ClusterError("timeout", `No leader took the call ${name} in time`, { leaderId: status.leaderId, cause: last ?? undefined });
			}
			if (target !== null) {
				try {
					if (target === this.#node.id) return await this.#run(name, body, this.#node.id);
					const packed = new Uint8Array(1 + label.length + body.length);
					packed[0] = label.length;
					packed.set(label, 1);
					packed.set(body, 1 + label.length);
					const answer = await this.#mesh.request(target, CALL, packed, { timeout: left });
					if (answer.length < 8) throw new ClusterError("failed", "The leader sent an answer that is cut off");
					const index = new DataView(answer.buffer, answer.byteOffset, answer.byteLength).getFloat64(0);
					if (options.catchUp !== false) await this.reached(index, Math.min(this.#catchUpTimeout, Math.max(0, deadline - Date.now())));
					return answer.subarray(8);
				} catch (error) {
					if (!(error instanceof ClusterError) || !RETRY.has(error.code)) throw error;
					last = error;
					if (error.code === "not_leader" && error.leaderId && error.leaderId !== target && hops < 2) {
						hint = error.leaderId;
						hops += 1;
						continue;
					}
				}
			}
			hops = 0;
			await pause(Math.min(this.#retryDelay, Math.max(0, deadline - Date.now())));
		}
	}

	/**
	 * Waits until this member holds the log as final up to an entry, so its reads show what that entry wrote.
	 *
	 * @param index - The entry to wait for.
	 * @param timeout - Milliseconds to wait at most. Default: `catchUpTimeout`.
	 * @returns Whether the member got there in time.
	 */
	async reached(index: number, timeout: number = this.#catchUpTimeout): Promise<boolean> {
		if (this.#node.status().commitIndex >= index) return true;
		return await new Promise<boolean>((done) => {
			const finish = (result: boolean): void => {
				clearTimeout(timer);
				clearInterval(poll);
				stop();
				done(result);
			};
			const check = (): void => {
				if (this.#node.status().commitIndex >= index) finish(true);
			};
			const stop = this.#node.subscribe((event) => {
				if (event.type === "commit" || event.type === "snapshot") check();
			});
			const poll = setInterval(check, 25);
			const timer = setTimeout(() => finish(false), timeout);
		});
	}

	async #run(name: string, body: Uint8Array, from: string): Promise<Uint8Array> {
		const handler = this.#handlers.get(name);
		if (!handler) throw new ClusterError("invalid", `Nothing handles the call ${name}`);
		return (await handler(body, from)) ?? EMPTY;
	}

	async #onCall(from: string, packed: Uint8Array): Promise<Uint8Array> {
		const length = packed[0];
		if (length === undefined || length === 0 || packed.length < 1 + length) throw new ClusterError("invalid", "The call is not well formed");
		let name: string;
		try {
			name = decoder.decode(packed.subarray(1, 1 + length));
		} catch {
			throw new ClusterError("invalid", "The call is not well formed");
		}
		const status = this.#node.status();
		if (status.role !== "leader") throw new ClusterError("not_leader", "This node does not lead", { leaderId: status.leaderId });
		const answer = await this.#run(name, packed.subarray(1 + length), from);
		const out = new Uint8Array(8 + answer.length);
		new DataView(out.buffer).setFloat64(0, this.#node.status().commitIndex);
		out.set(answer, 8);
		return out;
	}
}

/** What the leader learns about a forwarded request. */
export interface ForwardInfo {
	/** The member that took the request from the client, or this member's own id when it was not forwarded. */
	from: string;
	/** The address of the client as that member saw it, when it passed one on. */
	client: string | null;
}

/** Options of {@link RequestForwarder}. */
export interface RequestForwarderOptions {
	/** The calls of this member. */
	calls: LeaderCalls;
	/** Answers a request on the leader, usually the `fetch` of your application. */
	handler: (request: Request, info: ForwardInfo) => Response | Promise<Response>;
	/** The largest body of a request or an answer that is forwarded, in bytes. Default: 32 MiB. */
	maxBodyBytes?: number;
	/** The name of the call that carries the requests. Default: `cluster:http`. */
	name?: string;
}

const SKIPPED = new Set(["connection", "content-length", "keep-alive", "transfer-encoding", "upgrade"]);

function plain(status: number, text: string, headers: Record<string, string> = {}): Response {
	return new Response(text, { status, headers: { "Content-Type": "text/plain; charset=utf-8", "Cache-Control": "no-store", ...headers } });
}

function headersOf(source: Headers): Array<[string, string]> {
	const out: Array<[string, string]> = [];
	source.forEach((value, name) => {
		if (!SKIPPED.has(name.toLowerCase())) out.push([name, value]);
	});
	const cookies = typeof source.getSetCookie === "function" ? source.getSetCookie() : [];
	if (cookies.length > 1) {
		const kept = out.filter(([name]) => name.toLowerCase() !== "set-cookie");
		for (const cookie of cookies) kept.push(["set-cookie", cookie]);
		return kept;
	}
	return out;
}

function join(head: unknown, body: Uint8Array): Uint8Array {
	const text = encoder.encode(JSON.stringify(head));
	const out = new Uint8Array(4 + text.length + body.length);
	new DataView(out.buffer).setUint32(0, text.length);
	out.set(text, 4);
	out.set(body, 4 + text.length);
	return out;
}

function split(packed: Uint8Array): { head: Record<string, unknown>; body: Uint8Array } {
	const broken = new ClusterError("invalid", "The forwarded request is not well formed");
	if (packed.length < 4) throw broken;
	const length = new DataView(packed.buffer, packed.byteOffset, packed.byteLength).getUint32(0);
	if (4 + length > packed.length) throw broken;
	let head: unknown;
	try {
		head = JSON.parse(decoder.decode(packed.subarray(4, 4 + length)));
	} catch {
		throw broken;
	}
	if (typeof head !== "object" || head === null || Array.isArray(head)) throw broken;
	return { head: head as Record<string, unknown>, body: packed.subarray(4 + length) };
}

function isPairs(value: unknown): value is Array<[string, string]> {
	return Array.isArray(value) && value.every((pair) => Array.isArray(pair) && pair.length === 2 && typeof pair[0] === "string" && typeof pair[1] === "string");
}

/**
 * Tells whether a request changes something, by its method: everything but `GET`, `HEAD` and `OPTIONS`.
 *
 * @param request - The request to look at.
 */
export function isWriteRequest(request: Request): boolean {
	const method = request.method.toUpperCase();
	return method !== "GET" && method !== "HEAD" && method !== "OPTIONS";
}

/**
 * Hands HTTP requests to the leader, so every member can take every request. The follower sends the request over
 * the mesh, the leader answers it with your handler, and the follower passes the answer on once it holds what
 * the leader wrote. Bodies are held in memory, so forward writes and answer reads where they arrive.
 */
export class RequestForwarder {
	readonly #calls: LeaderCalls;
	readonly #handler: (request: Request, info: ForwardInfo) => Response | Promise<Response>;
	readonly #maxBodyBytes: number;
	readonly #name: string;

	/**
	 * Creates the forwarder of one member. Create it on every node, because any of them can lead.
	 *
	 * @param options - The calls and the handler that answers on the leader.
	 */
	constructor(options: RequestForwarderOptions) {
		const maxBodyBytes = options.maxBodyBytes ?? 32 * 1024 * 1024;
		if (!Number.isFinite(maxBodyBytes) || maxBodyBytes < 0) throw new ClusterError("invalid", "maxBodyBytes must not be negative");
		this.#calls = options.calls;
		this.#handler = options.handler;
		this.#maxBodyBytes = maxBodyBytes;
		this.#name = options.name ?? "cluster:http";
		this.#calls.handle(this.#name, (body, from) => this.#answer(body, from));
	}

	/**
	 * Answers a request through the leader. On the leader itself the handler runs directly. When the cluster cannot
	 * take the request, the answer says so with status 503, and with 504 when the outcome is not known.
	 *
	 * @param request - The request as it arrived.
	 * @param info - The address of the client, when the leader should know it.
	 * @returns The answer of the leader.
	 */
	async forward(request: Request, info: { client?: string | null } = {}): Promise<Response> {
		if (this.#calls.leading) return await this.#handler(request, { from: this.#calls.id, client: info.client ?? null });
		const declared = Number(request.headers.get("content-length") ?? 0);
		if (declared > this.#maxBodyBytes) return plain(413, "The request is too large to be forwarded");
		let body: Uint8Array;
		try {
			body = new Uint8Array(await request.arrayBuffer());
		} catch {
			return plain(400, "The request could not be read");
		}
		if (body.length > this.#maxBodyBytes) return plain(413, "The request is too large to be forwarded");
		const head = { m: request.method, u: request.url, h: headersOf(request.headers), c: info.client ?? null };
		let packed: Uint8Array;
		try {
			packed = await this.#calls.call(this.#name, join(head, body));
		} catch (error) {
			const code = error instanceof ClusterError ? error.code : "failed";
			if (code === "unknown_outcome") return plain(504, "The leader did not answer, and the request may have been carried out");
			if (code === "timeout" || code === "not_leader" || code === "not_ready" || code === "transferring" || code === "unreachable") {
				return plain(503, "The cluster has no leader that can take the request right now", { "Retry-After": "1" });
			}
			return plain(502, "The leader could not answer the request");
		}
		try {
			const answer = split(packed);
			const status = answer.head.s;
			if (typeof status !== "number" || !Number.isInteger(status) || status < 200 || status > 599 || !isPairs(answer.head.h)) {
				return plain(502, "The leader sent an answer that is not well formed");
			}
			const headers = new Headers();
			for (const [name, value] of answer.head.h) headers.append(name, value);
			const empty = status === 204 || status === 205 || status === 304 || request.method.toUpperCase() === "HEAD";
			return new Response(empty ? null : (answer.body as Uint8Array<ArrayBuffer>), { status, headers });
		} catch {
			return plain(502, "The leader sent an answer that is not well formed");
		}
	}

	async #answer(packed: Uint8Array, from: string): Promise<Uint8Array> {
		const { head, body } = split(packed);
		if (typeof head.m !== "string" || typeof head.u !== "string" || !isPairs(head.h) || (head.c !== null && typeof head.c !== "string")) {
			throw new ClusterError("invalid", "The forwarded request is not well formed");
		}
		const method = head.m.toUpperCase();
		const headers = new Headers();
		for (const [name, value] of head.h) headers.append(name, value);
		const bodiless = method === "GET" || method === "HEAD";
		const request = new Request(head.u, { method, headers, body: bodiless ? null : (body as Uint8Array<ArrayBuffer>) });
		const response = await this.#handler(request, { from, client: head.c });
		const content = new Uint8Array(await response.arrayBuffer());
		if (content.length > this.#maxBodyBytes) throw new ClusterError("failed", "The answer is too large to be forwarded");
		return join({ s: response.status, h: headersOf(response.headers) }, content);
	}
}

/** Options of {@link LeaderJobs}. */
export interface LeaderJobsOptions {
	/** The node of this member. */
	node: LeaderNode;
	/** Milliseconds between two looks at whether this node still leads. Default: 100. */
	checkInterval?: number;
	/** Called with what a job threw and the name of the job. */
	onError?: (error: unknown, name: string) => void;
}

interface Job {
	name: string;
	interval: number | null;
	immediate: boolean;
	work: (signal: AbortSignal) => void | Promise<void>;
	current: Promise<void> | null;
}

/**
 * Runs jobs on the leader only, for work that must happen once in the cluster, such as sending queued mail or
 * renewing certificates.
 *
 * A node counts as leading while it is the leader and its lease holds. The lease runs out before another node
 * can be elected, so two nodes never count at the same time. Every job gets a signal that is aborted the moment
 * the node stops leading. Check it before anything that reaches outside the cluster. Writes to the store need no
 * check, because a node that no longer leads cannot write.
 */
export class LeaderJobs {
	readonly #node: LeaderNode;
	readonly #checkInterval: number;
	readonly #onError: ((error: unknown, name: string) => void) | undefined;
	readonly #jobs: Job[] = [];
	readonly #running = new Set<Promise<void>>();
	#timer: ReturnType<typeof setInterval> | null = null;
	#unsubscribe: (() => void) | null = null;
	#controller: AbortController | null = null;
	#started = false;

	/**
	 * Creates the jobs of one member. Nothing runs before {@link start}.
	 *
	 * @param options - The node and what to do with errors.
	 */
	constructor(options: LeaderJobsOptions) {
		const checkInterval = options.checkInterval ?? 100;
		if (!Number.isFinite(checkInterval) || checkInterval < 1) throw new ClusterError("invalid", "checkInterval must be at least 1");
		this.#node = options.node;
		this.#checkInterval = checkInterval;
		this.#onError = options.onError;
	}

	/** Whether this node leads right now and its lease holds. */
	get leading(): boolean {
		const status = this.#node.status();
		return status.role === "leader" && status.leaseValid;
	}

	/**
	 * Runs a job again and again while this node leads. The next run starts `interval` after the last one ended,
	 * so runs never overlap.
	 *
	 * @param name - A name for errors.
	 * @param interval - Milliseconds between the end of one run and the start of the next.
	 * @param work - The job. Its signal is aborted when the node stops leading.
	 * @param options - `immediate: false` waits one interval after the node became leader before the first run.
	 */
	every(name: string, interval: number, work: (signal: AbortSignal) => void | Promise<void>, options: { immediate?: boolean } = {}): void {
		if (!Number.isFinite(interval) || interval < 0) throw new ClusterError("invalid", "The interval must not be negative");
		this.#add({ name, interval, immediate: options.immediate !== false, work, current: null });
	}

	/**
	 * Runs a job once each time this node becomes leader, for something that keeps going until the signal is aborted.
	 *
	 * @param name - A name for errors.
	 * @param work - The job. Its signal is aborted when the node stops leading.
	 */
	whileLeading(name: string, work: (signal: AbortSignal) => void | Promise<void>): void {
		this.#add({ name, interval: null, immediate: true, work, current: null });
	}

	/** Starts watching the node. Jobs begin as soon as it leads. */
	start(): void {
		if (this.#started) return;
		this.#started = true;
		this.#unsubscribe = this.#node.subscribe((event) => {
			if (event.type === "role" || event.type === "leader") this.#check();
		});
		this.#timer = setInterval(() => this.#check(), this.#checkInterval);
		this.#check();
	}

	/** Stops every job and waits for the ones that are running to end. */
	async stop(): Promise<void> {
		if (!this.#started) return;
		this.#started = false;
		if (this.#timer) clearInterval(this.#timer);
		this.#timer = null;
		this.#unsubscribe?.();
		this.#unsubscribe = null;
		this.#controller?.abort();
		this.#controller = null;
		await Promise.all([...this.#running]);
	}

	#add(job: Job): void {
		this.#jobs.push(job);
		if (this.#controller) this.#launch(job, this.#controller.signal);
	}

	#check(): void {
		if (!this.#started) return;
		const leading = this.leading;
		if (leading && !this.#controller) {
			this.#controller = new AbortController();
			for (const job of this.#jobs) this.#launch(job, this.#controller.signal);
		} else if (!leading && this.#controller) {
			this.#controller.abort();
			this.#controller = null;
		}
	}

	#launch(job: Job, signal: AbortSignal): void {
		const wait = (milliseconds: number): Promise<void> =>
			new Promise((done) => {
				if (signal.aborted) return done();
				const timer = setTimeout(finish, milliseconds);
				function finish(): void {
					clearTimeout(timer);
					signal.removeEventListener("abort", finish);
					done();
				}
				signal.addEventListener("abort", finish);
			});
		const once = async (): Promise<void> => {
			try {
				await job.work(signal);
			} catch (error) {
				try {
					this.#onError?.(error, job.name);
				} catch {}
			}
		};
		const before = job.current;
		const run = (async (): Promise<void> => {
			if (before) await before;
			if (signal.aborted) return;
			if (job.interval === null) {
				await once();
				return;
			}
			if (!job.immediate) await wait(job.interval);
			while (!signal.aborted) {
				await once();
				if (signal.aborted) break;
				await wait(job.interval);
			}
		})();
		job.current = run;
		this.#running.add(run);
		void run.finally(() => {
			this.#running.delete(run);
			if (job.current === run) job.current = null;
		});
	}
}
