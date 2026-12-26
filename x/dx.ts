#!/usr/bin/env node

import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { dxPath, resolveInstallRoot } from "./install-dx.ts";
import { $, exited, root, run } from "./utils.ts";

const executable = dxPath(resolveInstallRoot(root, process.env));

if (!existsSync(executable)) {
  console.error(
    "Local Dioxus CLI not found. Building and installing via x/install-dx.ts...",
  );
  await run($`${process.execPath} x/install-dx.ts`);
}

process.exit(
  await exited(spawn(executable, process.argv.slice(2), { stdio: "inherit" })),
);
