#!/usr/bin/env node

// Look at and drive the daytxt GUI without touching anyone's desktop: builds and serves the web
// shell through `x/daytxt-web.ts` on a free localhost port, then runs a headless Playwright
// browser (WebKit by default, the engine the desktop's WebKitGTK uses; or Chromium) against it
// through `src/daytxt_web/gui/driver.ts`. The web build is a dev and Playwright artifact only.
//
//   node x/daytxt-gui.ts shot <route> <out.png> [--theme <css>] [--browser webkit|chromium|firefox]
//   node x/daytxt-gui.ts inspect <selector> [--route <route>] [--theme <css>]
//   node x/daytxt-gui.ts run <script.ts> [--route <route>]
//
// `<route>` is `home`, `settings`, `themes`, `theme-lab`, an address (`#/tool/...`), or a raw
// `DAYTXT_SHELL_OPEN` spec (`settings,dayframe.cabinet`; a row inside a panel cannot be named here). Micros are admitted enabled (`?enable=all`, the web counterpart of
// `DAYTXT_ENABLE_MICROS=all`), so nothing needs clicking. Every process this starts is stopped on
// exit, on failure and on a signal.

import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import { mkdir } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import { freePort } from "./serve.ts";
import { exited, root } from "./utils.ts";

const { values: flags, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    browser: { type: "string", default: "webkit" },
    route: { type: "string", default: "home" },
    theme: { type: "string" },
    width: { type: "string", default: "1280" },
    height: { type: "string", default: "800" },
    port: { type: "string" },
    "full-page": { type: "boolean", default: false },
    verbose: { type: "boolean" },
    help: { type: "boolean" },
  },
});
const [action, target, out] = positionals;
const usage =
  "usage: x/daytxt-gui.ts shot <route> <out.png> | inspect <selector> | run <script.ts>  [--route r] [--theme css] [--browser webkit|chromium|firefox] [--width n] [--height n] [--full-page] [--verbose]";
const fail = (message: string): never => {
  console.error(`daytxt-gui: ${message}`);
  process.exit(1);
};
if (flags.help || !["shot", "inspect", "run"].includes(action) || !target) {
  fail(usage);
}
if (action === "shot" && !out) fail(usage);

const started: { child: ChildProcess; ended: Promise<number> }[] = [];

/// Every descendant of `pid`, deepest first: the web build runs cargo under node under us.
function descendants(pid: number): number[] {
  const { stdout } = spawnSync("pgrep", ["-P", String(pid)], {
    encoding: "utf8",
  });
  const kids = stdout.split("\n").filter(Boolean).map(Number);
  return [...kids.flatMap(descendants), ...kids];
}

let cleaned = false;
async function cleanup() {
  if (cleaned) return;
  cleaned = true;
  for (const { child, ended } of started) {
    // Without a pid it never started.
    if (child.pid === undefined) continue;
    for (const pid of [...descendants(child.pid), child.pid]) {
      try {
        process.kill(pid, "SIGTERM");
      } catch {
        /* already gone */
      }
    }
    await ended;
  }
}
for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
  process.on(signal, async () => {
    await cleanup();
    process.exit(130);
  });
}

async function main(): Promise<number> {
  const port = flags.port ? Number(flags.port) : await freePort();
  const base = `http://127.0.0.1:${port}`;

  // The serve process is the one `x/daytxt-web.ts` already is: it builds, then serves. Its output
  // is kept so a build failure is reported, not guessed at.
  const server = spawn(process.execPath, [`${root}/x/daytxt-web.ts`], {
    env: { ...process.env, HOST: "127.0.0.1", PORT: String(port) },
    stdio: ["inherit", "pipe", "pipe"],
  });
  const ended = exited(server);
  started.push({ child: server, ended });
  const tail: string[] = [];
  for (const input of [server.stdout, server.stderr]) {
    createInterface({ input }).on("line", (line) => {
      if (flags.verbose) console.error(line);
      tail.push(line);
      if (tail.length > 60) tail.shift();
    });
  }
  let serverExit: number | undefined;
  ended.then((code) => {
    serverExit = code;
  });

  // Ready is the server answering, not a delay; a build that dies stops the wait at once.
  console.error(`daytxt-gui: building and serving the web shell on ${base}`);
  for (;;) {
    if (serverExit !== undefined) {
      return fail(
        `the web shell server exited (${serverExit}) before it was ready:\n${tail.join(
          "\n",
        )}`,
      );
    }
    try {
      const response = await fetch(`${base}/`);
      await response.body?.cancel();
      if (response.ok) break;
    } catch {
      /* not listening yet */
    }
    await sleep(500);
  }

  const driverOptions = {
    base,
    browser: flags.browser,
    action,
    route: action === "shot" ? target : flags.route,
    out: out ? resolve(out) : undefined,
    selector: action === "inspect" ? target : undefined,
    script: action === "run" ? target : undefined,
    theme: flags.theme,
    width: Number(flags.width),
    height: Number(flags.height),
    fullPage: flags["full-page"],
  };
  if (driverOptions.theme) driverOptions.theme = resolve(driverOptions.theme);
  if (driverOptions.script) {
    driverOptions.script = resolve(driverOptions.script);
  }
  if (driverOptions.out) {
    await mkdir(dirname(driverOptions.out), {
      recursive: true,
    });
  }
  const driver = spawn(
    "node",
    [`${root}/src/daytxt_web/gui/driver.ts`, JSON.stringify(driverOptions)],
    { cwd: `${root}/src/daytxt_web`, stdio: "inherit" },
  );
  const done = exited(driver);
  started.push({ child: driver, ended: done });
  return await done;
}

let code = 1;
try {
  code = await main();
} finally {
  await cleanup();
}
process.exit(code);
