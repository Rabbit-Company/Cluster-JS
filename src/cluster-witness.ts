#!/usr/bin/env node
import { runWitnessCommand } from "./witness-cli.ts";

const controller = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"] as const) process.on(signal, () => controller.abort());

process.exit(await runWitnessCommand(process.argv.slice(2), process.env, console, controller.signal));
