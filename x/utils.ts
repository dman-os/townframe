// What the scripts share. It uses `node:` modules only: the pre-commit hook runs some of the scripts
// in worktrees where nobody has installed anything.

import { type ChildProcess, spawn } from "node:child_process";
import { once } from "node:events";
import { realpathSync } from "node:fs";
import { constants } from "node:os";
import { join } from "node:path";
import type { Readable } from "node:stream";
import { text } from "node:stream/consumers";
import { styleText } from "node:util";

export const root = join(import.meta.dirname, "..");
export const toolsDir = join(root, "tools");
export const DOCKER_CMD = process.env.DOCKER_CMD ?? "docker";

// FIXME parity with ghjk.ts: podman compose profile discovery is still flaky.
export const allProfiles = ["auth", "db", "cli"];

/** Whether `module` is the script that was started, rather than imported by it. */
export const isMain = (module: ImportMeta) =>
  process.argv[1] !== undefined &&
  realpathSync(process.argv[1]) === module.filename;

/**
 * The arguments of a command, split at the spaces of the template. A string is always (part of) one
 * argument, whatever is in it, and an array is one argument for each item. No shell reads it.
 */
export function $(
  { raw }: TemplateStringsArray,
  ...values: (string | readonly string[])[]
): string[] {
  const command = raw.reduce((left, right, at) => `${left}«${at - 1}»${right}`);
  if (/["'`\\|<>&;$]/.test(command)) {
    throw new Error(`no shell reads this command: ${command}`);
  }
  return command.split(/\s+/).flatMap((word) => {
    const list = values[Number(word.match(/^«(\d+)»$/)?.[1])];
    if (Array.isArray(list)) return list;
    return word.replace(/«(\d+)»/g, (_, at) => String(values[at])) || [];
  });
}

type Options = {
  /** The repository's root unless given. */
  cwd?: string;
  /** Added to this process's environment. `undefined` takes a variable away. */
  env?: Record<string, string | undefined>;
  input?: string;
  /** Does not print the command. */
  quiet?: boolean;
  /** Sends its output to stderr, for a script whose own stdout is read by another program. */
  toStderr?: boolean;
};

/** The exit code of `child`, counting a signal as a shell does. Call it right after the spawn. */
export async function exited(child: ChildProcess): Promise<number> {
  const [code, signal] = await once(child, "exit");
  return code ?? 128 + constants.signals[signal as NodeJS.Signals];
}

function start(argv: string[], options: Options, stdout: "pipe" | "inherit") {
  if (!options.quiet) {
    const words = argv.map((word) =>
      /[^\w@%+=:,./-]/.test(word) ? `'${word}'` : word,
    );
    console.error(
      styleText("blue", `> ${words.join(" ")}`, { stream: process.stderr }),
    );
  }
  const child = spawn(argv[0], argv.slice(1), {
    cwd: options.cwd ?? root,
    env: { ...process.env, ...options.env },
    stdio: [
      options.input === undefined ? "inherit" : "pipe",
      options.toStderr ? 2 : stdout,
      "inherit",
    ],
  });
  // A command that ends without reading its input says why with its exit code, not with this error.
  child.stdin?.on("error", () => {}).end(options.input);
  const done = exited(child).then((code) => {
    if (code !== 0) throw new Error(`${argv[0]} exited with ${code}`);
  });
  return { child, done };
}

/** Runs a command to its end. Throws unless it exits with 0. */
export async function run(argv: string[], options: Options = {}) {
  await start(argv, options, "inherit").done;
}

/** Runs a command and returns what it printed, without the last newline. Throws like `run`. */
export async function output(argv: string[], options: Options = {}) {
  const { child, done } = start(argv, options, "pipe");
  const [printed] = await Promise.all([text(child.stdout as Readable), done]);
  return printed.replace(/\r?\n$/, "");
}
