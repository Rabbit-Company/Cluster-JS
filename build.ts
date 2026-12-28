import fs from "fs/promises";
import { $ } from "bun";

await fs.rm("./module", { recursive: true, force: true });

const build = await Bun.build({
	entrypoints: ["./src/cluster.ts", "./src/testing.ts"],
	outdir: "./module",
	target: "browser",
	format: "esm",
	splitting: true,
	naming: { entry: "[name].js" },
});
if (!build.success) throw new AggregateError(build.logs, "Build failed");

await $`tsc -p tsconfig.build.json`;
