import fs from "fs/promises";

await fs.rm("./module", { recursive: true, force: true });

const build = await Bun.build({
	entrypoints: [
		"./src/cluster.ts",
		"./src/testing.ts",
		"./src/mesh.ts",
		"./src/sqlite.ts",
		"./src/files.ts",
		"./src/blobs.ts",
		"./src/leader.ts",
		"./src/witness-server.ts",
		"./src/cluster-witness.ts",
	],
	outdir: "./module",
	target: "browser",
	external: ["node:*"],
	format: "esm",
	splitting: true,
	naming: { entry: "[name].js" },
	dts: true,
});
if (!build.success) throw new AggregateError(build.logs, "Build failed");
