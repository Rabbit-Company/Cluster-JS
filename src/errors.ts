/**
 * Why a cluster operation failed.
 *
 * - `not_leader`: the node does not lead, so it cannot take the write. `leaderId` names the leader when it is known.
 * - `not_ready`: the leader cannot do this yet, because an earlier membership change is still in flight
 *   or the member it needs does not answer.
 * - `transferring`: the leader is handing over and takes no new writes for a moment.
 * - `discarded`: the entry was removed from the log before it became final. It was never applied anywhere for good.
 * - `unknown_outcome`: the node stopped following the entry before it learned whether it became final.
 * - `timeout`: the entry was not confirmed in time. It may still become final later.
 * - `invalid`: the request makes no sense, such as removing a member that does not exist.
 * - `halted`: the node stopped because its store failed or its log disagrees with the cluster. Restart it.
 * - `unreachable`: there is no connection to the member, so nothing was sent.
 * - `refused`: the other side turned the request down, such as a join code that is wrong, used or expired.
 * - `failed`: the other member tried to handle the request and failed.
 */
export type ClusterErrorCode =
	"not_leader" | "not_ready" | "transferring" | "discarded" | "unknown_outcome" | "timeout" | "invalid" | "halted" | "unreachable" | "refused" | "failed";

/** Error thrown by every operation of this package. */
export class ClusterError extends Error {
	/** Why the operation failed. */
	readonly code: ClusterErrorCode;
	/** The leader to send the write to, when the node knows one. */
	readonly leaderId?: string;

	/**
	 * Creates an error with a code.
	 *
	 * @param code - What kind of failure this is.
	 * @param message - A message written by this package.
	 * @param details - The known leader and the underlying cause.
	 */
	constructor(code: ClusterErrorCode, message: string, details: { leaderId?: string | null; cause?: unknown } = {}) {
		super(message, details.cause === undefined ? undefined : { cause: details.cause });
		this.name = "ClusterError";
		this.code = code;
		if (details.leaderId) this.leaderId = details.leaderId;
	}
}
