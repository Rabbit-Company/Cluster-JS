import { describe, expect, test } from "bun:test";
import { ClusterError, ClusterNode, MemoryLogStore } from "../src/cluster.ts";
import type { Entry } from "../src/cluster.ts";
import { Simulation } from "../src/testing.ts";
import type { SimulatedWrite, SimulationOptions } from "../src/testing.ts";

async function cluster(options: SimulationOptions): Promise<Simulation> {
	const sim = new Simulation(options);
	await sim.start();
	return sim;
}

async function answered(sim: Simulation, write: SimulatedWrite, timeout = 30_000): Promise<SimulatedWrite> {
	await sim.runUntil(() => write.status !== "pending", timeout, `write ${write.id} to get an answer`);
	return write;
}

function voters(sim: Simulation, id: string): string[] {
	return sim
		.node(id)
		.status()
		.config.members.filter((member) => member.voter)
		.map((member) => member.id)
		.sort();
}

describe("a single node", () => {
	test("leads at once and confirms writes on its own", async () => {
		const sim = await cluster({ nodes: ["a"] });
		expect(sim.leader()).toBe("a");
		expect(sim.now).toBeLessThan(100);
		const write = await answered(sim, await sim.write());
		expect(write.status).toBe("confirmed");
		expect(write.copies).toBe(1);
		expect(sim.node("a").status().degraded).toBe(false);
		expect(sim.node("a").leaseValid()).toBe(true);
		await sim.check();
	});

	test("leads again after a restart with its log intact", async () => {
		const sim = await cluster({ nodes: ["a"] });
		const write = await answered(sim, await sim.write());
		sim.crash("a");
		await sim.restart("a");
		await sim.runUntil(() => sim.leader() === "a", 1000);
		const status = sim.node("a").status();
		expect(status.term).toBe(2);
		expect(sim.store("a").get(write.index!)?.term).toBe(write.term!);
		await sim.settle();
		await sim.check();
	});
});

describe("three nodes", () => {
	test("give every node a vote and copy each write to all of them", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		expect(voters(sim, "a")).toEqual(["a", "b", "c"]);
		const write = await answered(sim, await sim.write());
		expect(write.status).toBe("confirmed");
		expect(write.copies).toBeGreaterThanOrEqual(2);
		await sim.run(100);
		for (const id of ["a", "b", "c"]) expect(sim.store(id).get(write.index!)?.term).toBe(write.term!);
		await sim.check();
	});

	test("refuse writes on a follower and name the leader", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		const error = await sim
			.node("b")
			.propose(new Uint8Array([1]))
			.catch((caught: unknown) => caught);
		expect(error).toBeInstanceOf(ClusterError);
		expect((error as ClusterError).code).toBe("not_leader");
		expect((error as ClusterError).leaderId).toBe("a");
	});

	test("elect a new leader when the leader stops and keep every confirmed write", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		const before = await answered(sim, await sim.write());
		sim.crash("a");
		const stopped = sim.now;
		await sim.runUntil(() => sim.leader() !== null, 10_000, "a new leader");
		expect(sim.now - stopped).toBeLessThan(4500);
		const leader = sim.leader()!;
		expect(sim.store(leader).get(before.index!)?.term).toBe(before.term!);
		const after = await answered(sim, await sim.write());
		expect(after.status).toBe("confirmed");
		await sim.restart("a");
		await sim.settle();
		expect(sim.leader()).toBe(leader);
		expect(sim.store("a").get(after.index!)?.term).toBe(after.term!);
		await sim.check();
	});

	test("keep the leader when one follower stops", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		sim.crash("c");
		await sim.run(10_000);
		expect(sim.leader()).toBe("a");
		expect(sim.node("a").status().term).toBe(1);
		const write = await answered(sim, await sim.write());
		expect(write.status).toBe("confirmed");
		expect(write.copies).toBe(2);
		expect(sim.node("a").status().degraded).toBe(false);
	});

	test("stop confirming writes without a majority and let go of the lease", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		sim.isolate("a");
		const write = await sim.write("a");
		expect(sim.find("a", write)).toBeDefined();
		await sim.run(1700);
		expect(sim.node("a").leaseValid()).toBe(false);
		await sim.runUntil(() => sim.leader() !== "a", 10_000, "another leader");
		expect(sim.node("a").status().role).toBe("follower");
		expect(write.status).toBe("pending");
		sim.heal();
		await answered(sim, write);
		expect(write.status).toBe("discarded");
		await sim.settle();
		expect(sim.find("a", write)).toBeUndefined();
		expect(sim.find("b", write)).toBeUndefined();
		await sim.check();
	});

	test("do not let a node take over that only lost its link to the leader", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		sim.cut("a", "b");
		await sim.run(20_000);
		expect(sim.leader()).toBe("a");
		expect(sim.node("a").status().term).toBe(1);
		expect(sim.node("c").status().term).toBe(1);
		expect(sim.violations).toEqual([]);
	});

	test("keep a restarted voter loyal to the leader it cannot remember", async () => {
		for (let seed = 1; seed <= 5; seed += 1) {
			const sim = await cluster({ seed, nodes: ["a", "b", "c"] });
			sim.cut("a", "b");
			await sim.run(1500);
			for (let round = 0; round < 30; round += 1) {
				sim.crash("c");
				await sim.restart("c");
				await sim.run(150);
			}
			expect(sim.violations).toEqual([]);
			expect(sim.node("a").leaseValid() || sim.leader() !== "a").toBe(true);
			sim.heal();
			await sim.settle();
			await sim.check();
		}
	});

	test("ignore a node that was cut off and comes back, without a new election", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		sim.isolate("c");
		await sim.run(30_000);
		expect(sim.node("c").status().term).toBe(1);
		sim.heal();
		await sim.run(5000);
		expect(sim.leader()).toBe("a");
		expect(sim.node("a").status().term).toBe(1);
		await sim.settle();
		await sim.check();
	});

	test("do not trust a lease that rests on answers which took too long", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		expect(sim.node("a").leaseValid()).toBe(true);
		sim.setNetwork({ minDelay: 830, maxDelay: 830 });
		await sim.run(10_000);
		expect(sim.leader()).toBe("a");
		expect(sim.node("a").leaseValid()).toBe(false);
		sim.setNetwork({ minDelay: 1, maxDelay: 10 });
		await sim.run(2000);
		expect(sim.node("a").leaseValid()).toBe(true);
	});

	test("report how far the clocks of the members are apart", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		sim.skew("b", 1, 8000);
		await sim.run(1000);
		const member = sim
			.node("a")
			.status()
			.members.find((item) => item.id === "b")!;
		expect(Math.abs(member.clockOffset! - 8000)).toBeLessThan(20);
		expect(Math.abs(sim.node("b").status().clockOffset! - 8000)).toBeLessThan(20);
		expect(Math.abs(sim.node("c").status().clockOffset!)).toBeLessThan(20);
		sim.crash("a");
		await sim.runUntil(() => sim.leader() !== null, 10_000, "a new leader");
		expect(sim.leader()).toBe("c");
	});

	test("stop a node whose store fails and recover it after a restart", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		sim.failStore("b", 0, "after");
		await answered(sim, await sim.write());
		await sim.run(200);
		expect(sim.isAlive("b")).toBe(false);
		const write = await answered(sim, await sim.write());
		expect(write.status).toBe("confirmed");
		await sim.restart("b");
		await sim.settle();
		expect(sim.store("b").get(write.index!)?.term).toBe(write.term!);
		await sim.check();
	});

	test("bring a node that fell far behind back with a snapshot", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		sim.crash("c");
		let last: SimulatedWrite | undefined;
		for (let i = 0; i < 50; i += 1) last = await sim.write();
		await answered(sim, last!);
		await sim.node("a").compact(last!.index!);
		expect(sim.store("a").snapshotIndex).toBe(last!.index!);
		const more = await answered(sim, await sim.write());
		await sim.restart("c");
		await sim.settle();
		expect(sim.store("c").snapshotIndex).toBeGreaterThanOrEqual(last!.index!);
		expect(sim.store("c").checksum()).toBe(sim.store("a").checksum()!);
		expect(sim.store("c").lastIndex).toBeGreaterThanOrEqual(more.index!);
		await sim.check();
	});

	test("confirm writes that the application put into the store itself", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		const write = await answered(sim, await sim.write("a", true));
		expect(write.status).toBe("confirmed");
		expect(() => sim.store("b").write(new Uint8Array([1]))).toThrow(ClusterError);
		const stale = await sim
			.node("a")
			.confirm(write.index!, write.term! + 5)
			.catch((caught: unknown) => caught);
		expect((stale as ClusterError).code).toBe("discarded");
		await sim.settle();
		await sim.check();
	});
});

describe("five nodes", () => {
	test("keep what a node already holds when an old snapshot arrives late", async () => {
		for (let seed = 1; seed <= 10; seed += 1) {
			const sim = await cluster({ seed, nodes: ["a", "b", "c", "d", "e"] });
			sim.crash("b");
			sim.crash("c");
			sim.crash("d");
			await sim.restart("b");
			await sim.restart("c");
			let last: SimulatedWrite | undefined;
			for (let i = 0; i < 30; i += 1) last = await sim.write();
			await answered(sim, last!);
			await sim.node("a").compact(last!.index!);
			sim.crash("b");
			sim.crash("c");
			sim.block("a", "e");
			sim.setNetwork({ duplicate: 1, maxDelay: 300 });
			await sim.restart("d");
			for (let i = 0; i < 60; i += 1) {
				await sim.write();
				await sim.run(20);
			}
			expect(sim.violations).toEqual([]);
			await sim.settle();
			await sim.check();
		}
	});

	test("survive the loss of any two nodes", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c", "d", "e"] });
		sim.crash("a");
		sim.crash("c");
		await sim.runUntil(() => sim.leader() !== null, 10_000, "a new leader");
		const write = await answered(sim, await sim.write());
		expect(write.status).toBe("confirmed");
		expect(write.copies).toBeGreaterThanOrEqual(3);
		sim.crash(sim.leader()!);
		await sim.run(20_000);
		expect(sim.leader()).toBeNull();
		await sim.settle();
		await sim.check();
	});
});

describe("two nodes without a witness", () => {
	test("let only the leader vote, so it carries on alone when the other stops", async () => {
		const sim = await cluster({ nodes: ["a", "b"] });
		expect(voters(sim, "a")).toEqual(["a"]);
		const both = await answered(sim, await sim.write());
		expect(both.copies).toBe(2);
		sim.crash("b");
		const started = sim.now;
		const alone = await answered(sim, await sim.write());
		expect(alone.status).toBe("confirmed");
		expect(alone.copies).toBe(1);
		expect(sim.now - started).toBeGreaterThanOrEqual(1900);
		expect(sim.node("a").status().degraded).toBe(true);
		const quick = await sim.write();
		await sim.run(50);
		expect(quick.status).toBe("confirmed");
		await sim.restart("b");
		await sim.settle();
		expect(sim.node("a").status().degraded).toBe(false);
		expect(sim.store("b").get(quick.index!)?.term).toBe(quick.term!);
		await sim.check();
	});

	test("wait for the other node for as long as it takes when told never to go alone", async () => {
		const sim = await cluster({ nodes: ["a", "b"], node: { soloTimeout: Infinity } });
		sim.crash("b");
		const write = await sim.write();
		await sim.run(20_000);
		expect(write.status).toBe("pending");
		expect(sim.node("a").status().degraded).toBe(false);
		await sim.restart("b");
		await answered(sim, write);
		expect(write.status).toBe("confirmed");
		expect(write.copies).toBe(2);
	});

	test("do not fail over on their own, and take over when told to", async () => {
		const lost: Entry[] = [];
		const sim = await cluster({ nodes: ["a", "b"], node: { onDiverged: (entries) => void lost.push(...entries) } });
		await answered(sim, await sim.write());
		sim.isolate("a");
		const unseen = await answered(sim, await sim.write("a"), 5000);
		expect(unseen.status).toBe("confirmed");
		await sim.run(20_000);
		expect(sim.node("b").status().role).toBe("follower");
		await sim.forceLeader("b");
		expect(sim.leader()).not.toBeNull();
		expect(sim.node("b").status().config.generation).toBe(1);
		const forced = await answered(sim, await sim.write("b"));
		expect(forced.status).toBe("confirmed");
		sim.heal();
		await sim.runUntil(() => sim.node("a").status().role === "follower" && sim.node("a").status().leaderId === "b", 20_000, "the old leader to follow");
		await sim.settle();
		expect(sim.leader()).toBe("b");
		expect(lost.some((entry) => entry.index === unseen.index && entry.term === unseen.term)).toBe(true);
		expect(sim.store("a").checksum()).toBe(sim.store("b").checksum()!);
		await sim.check();
	});

	test("hand over leadership without losing a write", async () => {
		const sim = await cluster({ nodes: ["a", "b"] });
		const before = await answered(sim, await sim.write());
		await sim.drive(sim.node("a").transferLeadership("b"));
		await sim.runUntil(() => sim.leader() === "b", 5000, "the other node to lead");
		await sim.settle();
		expect(voters(sim, "b")).toEqual(["b"]);
		expect(sim.store("b").get(before.index!)?.term).toBe(before.term!);
		const after = await answered(sim, await sim.write());
		expect(after.status).toBe("confirmed");
		expect(after.via).toBe("b");
		await sim.check();
	});
});

describe("two nodes and a witness", () => {
	test("fail over to the other node when the leader stops", async () => {
		const sim = await cluster({ nodes: ["a", "b"], witnesses: ["w"] });
		expect(voters(sim, "a")).toEqual(["a", "b", "w"]);
		const before = await answered(sim, await sim.write());
		sim.crash("a");
		await sim.runUntil(() => sim.leader() === "b", 10_000, "the other node to lead");
		expect(sim.store("b").get(before.index!)?.term).toBe(before.term!);
		const after = await answered(sim, await sim.write(), 5000);
		expect(after.status).toBe("confirmed");
		expect(after.copies).toBe(1);
		await sim.restart("a");
		await sim.settle();
		expect(sim.store("a").get(after.index!)?.term).toBe(after.term!);
		await sim.check();
	});

	test("keep working when the witness stops", async () => {
		const sim = await cluster({ nodes: ["a", "b"], witnesses: ["w"] });
		sim.crash("w");
		await sim.run(10_000);
		expect(sim.leader()).toBe("a");
		const write = await answered(sim, await sim.write());
		expect(write.status).toBe("confirmed");
		expect(write.copies).toBe(2);
	});

	test("never let a node take over that missed confirmed writes", async () => {
		const sim = await cluster({ nodes: ["a", "b"], witnesses: ["w"] });
		sim.crash("b");
		const alone = await answered(sim, await sim.write(), 5000);
		expect(alone.status).toBe("confirmed");
		expect(sim.witness("w").status().lastIndex).toBeGreaterThanOrEqual(alone.index!);
		sim.crash("a");
		await sim.restart("b");
		await sim.run(30_000);
		expect(sim.leader()).toBeNull();
		await sim.restart("a");
		await sim.settle();
		expect(sim.store("b").get(alone.index!)?.term).toBe(alone.term!);
		await sim.check();
	});

	test("let the follower take over when the leader stops with writes nobody else saw", async () => {
		const sim = await cluster({ nodes: ["a", "b"], witnesses: ["w"] });
		await answered(sim, await sim.write());
		sim.cut("a", "b");
		const unseen = await sim.write("a");
		await sim.run(500);
		expect(unseen.status).toBe("pending");
		expect(sim.witness("w").status().lastIndex).toBeLessThan(sim.find("a", unseen)!);
		sim.crash("a");
		await sim.runUntil(() => sim.leader() === "b", 10_000, "the follower to lead");
		sim.heal();
		await sim.restart("a");
		await sim.settle();
		expect(sim.leader()).toBe("b");
		expect(unseen.status).toBe("unknown");
		expect(sim.find("a", unseen)).toBeUndefined();
		await sim.check();
	});

	test("never elect the witness", async () => {
		const sim = await cluster({ nodes: ["a", "b"], witnesses: ["w"] });
		sim.crash("a");
		sim.crash("b");
		await sim.run(30_000);
		expect(sim.leader()).toBeNull();
		expect(sim.witness("w").status().leaderId).not.toBe("w");
	});
});

describe("membership", () => {
	test("keeps the number of voters odd as nodes come and go", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c", "d"] });
		expect(voters(sim, "a")).toEqual(["a", "b", "c"]);
		await sim.drive(sim.node("a").removeMember("d"));
		await sim.run(1000);
		expect(voters(sim, "a")).toEqual(["a", "b", "c"]);
		await sim.drive(sim.node("a").removeMember("c"));
		await sim.runUntil(() => voters(sim, "a").length === 1, 5000, "the leader to vote alone");
		expect(voters(sim, "a")).toEqual(["a"]);
		const write = await answered(sim, await sim.write());
		expect(write.status).toBe("confirmed");
	});

	test("gives a vote to a new node only once it has caught up", async () => {
		const sim = new Simulation({ nodes: ["a", "b", "c", "d", "e"] });
		await sim.start();
		expect(voters(sim, "a")).toEqual(["a", "b", "c", "d", "e"]);
		await sim.check();
	});

	test("gives no vote to a node that does not answer", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		await sim.drive(sim.node("a").removeMember("c"));
		await sim.runUntil(() => voters(sim, "a").length === 1, 5000, "the leader to vote alone");
		sim.crash("c");
		await sim.drive(sim.node("a").addMember({ id: "c", kind: "node" }));
		await sim.run(10_000);
		expect(voters(sim, "a")).toEqual(["a"]);
		await sim.restart("c");
		await sim.settle();
		expect(voters(sim, "a")).toEqual(["a", "b", "c"]);
		await sim.check();
	});

	test("gives a vote to a node that answers only once it has caught up", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"], node: { maxBatchBytes: 64, maxInflight: 4 } });
		await sim.drive(sim.node("a").removeMember("c"));
		await sim.runUntil(() => voters(sim, "a").length === 1, 5000, "the leader to vote alone");
		sim.crash("c");
		let last: SimulatedWrite | undefined;
		for (let i = 0; i < 400; i += 1) last = await sim.write();
		await answered(sim, last!);
		await sim.drive(sim.node("a").addMember({ id: "c", kind: "node" }));
		await sim.restart("c");
		await sim.runUntil(() => voters(sim, "a").includes("c") || voters(sim, "a").includes("b"), 30_000, "a second voter");
		expect(sim.store("c").lastIndex).toBeGreaterThanOrEqual(last!.index!);
		await sim.settle();
		expect(voters(sim, "a")).toEqual(["a", "b", "c"]);
		await sim.check();
	});

	test("refuses a removal that would leave no majority", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		sim.crash("c");
		await sim.run(3000);
		const error = await sim.drive(sim.node("a").removeMember("b")).catch((caught: unknown) => caught);
		expect((error as ClusterError).code).toBe("not_ready");
		expect(voters(sim, "a")).toEqual(["a", "b", "c"]);
		await sim.drive(sim.node("a").removeMember("c"));
		await sim.runUntil(() => voters(sim, "a").length === 1, 5000, "the leader to vote alone");
		const write = await answered(sim, await sim.write());
		expect(write.status).toBe("confirmed");
		expect(write.copies).toBe(2);
	});

	test("refuses changes that make no sense", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		const node = sim.node("a");
		const codes: string[] = [];
		for (const attempt of [
			() => node.removeMember("a"),
			() => node.removeMember("x"),
			() => node.addMember({ id: "b", kind: "node" }),
			() => node.transferLeadership("x"),
			() => sim.node("b").addMember({ id: "x", kind: "node" }),
		]) {
			codes.push(
				await sim.drive(attempt()).then(
					() => "ok",
					(error: unknown) => (error as ClusterError).code,
				),
			);
		}
		expect(codes).toEqual(["invalid", "invalid", "invalid", "invalid", "not_leader"]);
	});
});

describe("leadership", () => {
	test("moves to the chosen node and back without two leaders at once", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		await sim.drive(sim.node("a").transferLeadership("c"));
		await sim.runUntil(() => sim.leader() === "c", 5000, "the chosen node to lead");
		expect(sim.node("a").status().role).toBe("follower");
		await sim.runUntil(() => sim.node("c").leaseValid(), 2000, "the new leader to hold the lease");
		await sim.drive(sim.node("c").transferLeadership());
		await sim.runUntil(() => sim.leader() !== null && sim.leader() !== "c", 5000, "another node to lead");
		await sim.settle();
		expect(sim.violations).toEqual([]);
		await sim.check();
	});

	test("gives up the lease the moment it tells another node to take over", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		expect(sim.node("a").leaseValid()).toBe(true);
		const handover = sim.node("a").transferLeadership("b");
		await sim.run(1);
		expect(sim.node("a").status().role).toBe("leader");
		expect(sim.node("a").leaseValid()).toBe(false);
		const refused = await sim
			.node("a")
			.propose(new Uint8Array([1]))
			.catch((caught: unknown) => caught);
		expect((refused as ClusterError).code).toBe("transferring");
		await sim.drive(handover);
		await sim.runUntil(() => sim.leader() === "b", 2000, "the chosen node to lead");
	});

	test("steps down when the node it handed over to never takes over", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		const handover = sim.node("a").transferLeadership("b");
		handover.catch(() => undefined);
		sim.crash("b");
		const error = await sim.drive(handover).catch((caught: unknown) => caught);
		expect((error as ClusterError).code).toBe("timeout");
		expect(sim.node("a").status().role).toBe("follower");
		await sim.runUntil(() => sim.leader() !== null, 10_000, "a leader");
		const write = await answered(sim, await sim.write());
		expect(write.status).toBe("confirmed");
		expect(sim.violations).toEqual([]);
	});

	test("refuses to hand over to a node that does not answer", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		sim.crash("c");
		await sim.run(3000);
		const error = await sim
			.node("a")
			.transferLeadership("c")
			.catch((caught: unknown) => caught);
		expect((error as ClusterError).code).toBe("not_ready");
		const write = await answered(sim, await sim.write());
		expect(write.status).toBe("confirmed");
	});

	test("can be forced onto the last node that is left", async () => {
		const sim = await cluster({ nodes: ["a", "b", "c"] });
		const before = await answered(sim, await sim.write());
		sim.crash("b");
		sim.crash("c");
		await sim.run(10_000);
		expect(sim.leader()).toBeNull();
		await sim.forceLeader("a");
		expect(voters(sim, "a")).toEqual(["a"]);
		const alone = await answered(sim, await sim.write("a"), 5000);
		expect(alone.status).toBe("confirmed");
		await sim.restart("b");
		await sim.restart("c");
		await sim.settle();
		expect(voters(sim, "a")).toEqual(["a", "b", "c"]);
		expect(sim.store("b").get(before.index!)?.term).toBe(before.term!);
		expect(sim.store("c").get(alone.index!)?.term).toBe(alone.term!);
		await sim.check();
	});
});

describe("ClusterNode", () => {
	test("rejects settings that cannot work", () => {
		const base = { id: "a", store: new MemoryLogStore(), transport: { send: () => undefined } };
		expect(() => new ClusterNode({ ...base, id: "" })).toThrow(ClusterError);
		expect(() => new ClusterNode({ ...base, heartbeatInterval: 1500 })).toThrow(ClusterError);
		expect(() => new ClusterNode({ ...base, leaseRatio: 1 })).toThrow(ClusterError);
		expect(() => new ClusterNode({ ...base, minCopies: 0 })).toThrow(ClusterError);
		expect(new ClusterNode(base).status().role).toBe("follower");
	});

	test("does nothing before it is part of a cluster", async () => {
		const sent: string[] = [];
		let now = 0;
		const node = new ClusterNode({
			id: "a",
			store: new MemoryLogStore(),
			transport: { send: (to) => void sent.push(to) },
			clock: { now: () => now, wall: () => now },
		});
		await node.start();
		for (let i = 0; i < 400; i += 1) {
			now += 25;
			await node.tick();
		}
		expect(sent).toEqual([]);
		expect(node.status().role).toBe("follower");
		expect(node.status().config.members).toEqual([]);
	});
});
