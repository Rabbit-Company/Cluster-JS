import { describe, expect, test } from "bun:test";
import { Simulation, SimulationError } from "../src/testing.ts";
import type { ChaosFault, SimulationOptions } from "../src/testing.ts";

const shapes: Array<{ name: string; nodes: string[]; witnesses: string[] }> = [
	{ name: "two nodes", nodes: ["a", "b"], witnesses: [] },
	{ name: "two nodes and a witness", nodes: ["a", "b"], witnesses: ["w"] },
	{ name: "three nodes", nodes: ["a", "b", "c"], witnesses: [] },
	{ name: "three nodes and a witness", nodes: ["a", "b", "c"], witnesses: ["w"] },
	{ name: "four nodes", nodes: ["a", "b", "c", "d"], witnesses: [] },
	{ name: "four nodes and a witness", nodes: ["a", "b", "c", "d"], witnesses: ["w"] },
	{ name: "five nodes", nodes: ["a", "b", "c", "d", "e"], witnesses: [] },
];

const profiles: Array<{ name: string; node: SimulationOptions["node"]; network: SimulationOptions["network"]; faultEvery: number; faults?: ChaosFault[] }> = [
	{ name: "default timing", node: {}, network: {}, faultEvery: 700 },
	{
		name: "short timeouts on a slow network",
		node: { electionTimeout: 500, heartbeatInterval: 100, soloTimeout: 400 },
		network: { maxDelay: 60 },
		faultEvery: 700,
	},
	{ name: "three copies and rare faults", node: { electionTimeout: 1000, heartbeatInterval: 200, minCopies: 3 }, network: {}, faultEvery: 2500 },
	{ name: "only broken links and restarts", node: {}, network: {}, faultEvery: 1500, faults: ["partition", "crash"] },
	{ name: "a log that keeps few entries", node: { keepEntries: 12, maxBatchBytes: 48 }, network: {}, faultEvery: 900 },
];

const seeds = Number(process.env.CLUSTER_CHAOS_SEEDS ?? 6);
const firstSeed = Number(process.env.CLUSTER_CHAOS_FIRST_SEED ?? 1);

describe("a cluster under random faults", () => {
	for (const shape of shapes) {
		for (const profile of profiles) {
			test(`${shape.name}, ${profile.name}`, async () => {
				let confirmed = 0;
				for (let seed = firstSeed; seed < firstSeed + seeds; seed += 1) {
					const sim = new Simulation({
						seed,
						nodes: shape.nodes,
						witnesses: shape.witnesses,
						node: profile.node,
						network: profile.network,
						streamSnapshots: seed % 2 === 0,
					});
					await sim.start();
					try {
						await sim.chaos(
							profile.faults
								? { duration: 30_000, faultEvery: profile.faultEvery, faults: profile.faults }
								: { duration: 30_000, faultEvery: profile.faultEvery },
						);
					} catch (error) {
						if (!(error instanceof SimulationError)) throw error;
						throw new Error(`Seed ${seed} broke the rules:\n${error.violations.join("\n")}`);
					}
					confirmed += sim.writes.filter((write) => write.status === "confirmed").length;
				}
				expect(confirmed).toBeGreaterThan(0);
			});
		}
	}

	test("replays the same run from the same seed", async () => {
		const run = async (): Promise<string> => {
			const sim = new Simulation({ seed: 42, nodes: ["a", "b", "c"], witnesses: ["w"] });
			await sim.start();
			await sim.chaos({ duration: 20_000 });
			return JSON.stringify([sim.now, sim.writes, sim.store("a").checksum()]);
		};
		expect(await run()).toBe(await run());
	});
});
