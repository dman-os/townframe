#!/usr/bin/env node

import { spawn } from "node:child_process";
import { once } from "node:events";
import { $, root, run } from "./utils.ts";

if (!process.argv.includes("--quick")) {
  await run($`${process.execPath} x/gen-ffi-dayb.ts`);
}

const failurePattern =
  /(^|\n)(FAILED|FAILURE:|^e:|\bFAILED\b|Exception in thread|Exception during)/im;

const gradle = spawn("/bin/sh", ["-lc", "./gradlew hotReloadDesktopMain"], {
  cwd: `${root}/src/daybook_compose`,
  stdio: ["inherit", "pipe", "pipe"],
});
let printed = "";
for (const stream of [gradle.stdout, gradle.stderr]) {
  stream.setEncoding("utf8").on("data", (chunk) => {
    printed += chunk;
  });
}
const [code] = await once(gradle, "close");

if (code !== 0 || failurePattern.test(printed)) {
  console.log(printed);
  throw new Error("gradle check reported FAILED/ERROR");
}
