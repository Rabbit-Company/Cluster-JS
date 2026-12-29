import fs from "fs/promises";
import path from "path";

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

const command = await Bun.build({
	entrypoints: ["./src/cluster-witness.ts"],
	outdir: "./module",
	target: "browser",
	external: ["node:*"],
	format: "esm",
	naming: { entry: "[name].js" },
});
if (!command.success) throw new AggregateError(command.logs, "Build of the witness command failed");

const files = await fs.readdir("./module", { withFileTypes: true });
const folders = files.filter((file) => file.isDirectory()).map((file) => file.name);
if (folders.length > 0) throw new Error(`The build put files into module/${folders.join(", module/")}, which the package does not ship`);

for (const file of files) {
	if (!file.name.endsWith(".d.ts")) continue;
	const text = await fs.readFile(path.join("./module", file.name), "utf8");
	for (const match of text.matchAll(/from "(\.[^"]+)"/g)) {
		const target = path.join("./module", (match[1] as string).replace(/\.js$/, ".d.ts"));
		if (!(await fs.exists(target))) throw new Error(`${file.name} refers to ${match[1]}, which the build did not write`);
	}
}
