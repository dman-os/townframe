import { mkdir, readFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { $, output, run } from "./utils.ts";

// Shipped components lose their DWARF sections to keep the payload small, while keeping the
// `name` section (guest panic frames resolve function names from it). Rust panic messages
// already carry compile-time file:line:col without DWARF. `--delete '^[.]debug_'` removes
// only DWARF; bare `wasm-tools strip` would also drop `name`, `producers` and
// `component-name`. Re-stripping is byte-identical.
async function stripDebug(from: string, to: string): Promise<void> {
  await run($`wasm-tools strip --delete ${"^[.]debug_"} ${from} -o ${to}`);
}

// Builds an example natively and runs the executable the build names. Not `cargo run`: mbx does not
// wrap it, so a second cargo with another environment would look at outputs that are hard links into
// mbx's store, find some stale (always once a low disk has made mbx drop generated sources), and
// have rustc fail to write over them.
async function runExample(
  options: readonly string[],
  example: string,
  argument: string,
): Promise<void> {
  const messages = await output(
    $`cargo build --locked ${options} --example ${example} --message-format json-render-diagnostics`,
  );
  const executable = messages
    .split("\n")
    .filter((line) => line.startsWith("{"))
    .map(
      (line) =>
        JSON.parse(line) as {
          target?: { name: string };
          executable?: string | null;
        },
    )
    .find(
      (message) => message.executable && message.target?.name === example,
    )?.executable;
  if (!executable) throw new Error(`cargo named no executable for ${example}`);
  await run($`${executable} ${argument}`);
}

// Each packaged micro has a wasm crate `micro_<name>` and a native manifest emitter
// `micro_<name>_manifest`. The desktop and web shells discover packages by these sidecars.
export const packagedMicros: readonly string[] = [
  "counter",
  "intxt",
  "layout",
  "lab",
  "theme_lab",
  "slides",
];

// Build the guests and print the DAYTXT_* paths for the shells and native tests.
// `testFixtures` adds components that tests load by environment variable, not packages.
// `trapper` adds sidecars for the e2e trapper and supplier/cards pair opened through the shell.
export async function prepareDaytxtPackages({
  testFixtures,
  trapper = false,
  guestProfile = "wasm-release",
}: {
  testFixtures: boolean;
  trapper?: boolean;
  guestProfile?: "dev" | "wasm-release";
}): Promise<Record<string, string>> {
  // Resolve features without the workspace's native closure. Optimize guests by default:
  // the lab's first diff render burns ~95M fuel with dev, ~9.6M optimized, against a 50M budget.
  const isolated = ["--config", 'resolver.feature-unification="selected"'];
  const targetArgs = ["--target", "wasm32-wasip3", "--profile", guestProfile];
  const micros = testFixtures
    ? [...packagedMicros, "collection_probe"]
    : packagedMicros;
  const crates = micros.flatMap((name) => ["-p", `micro_${name}`]);
  await run($`cargo build --locked ${isolated} ${crates} ${targetArgs}`);
  const examples = testFixtures
    ? ["sleeper", "egress", "dispatch", "overbudget", "lifecycle", "context"]
    : [];
  if (trapper) examples.push("trapper");
  if (testFixtures || trapper) {
    examples.push("props_supplier", "props_provider");
  }
  if (examples.length) {
    const wanted = examples.flatMap((name) => ["--example", name]);
    await run(
      $`cargo build --locked ${isolated} -p clay_mdk ${wanted} ${targetArgs}`,
    );
  }

  const metadata = JSON.parse(
    await output($`cargo metadata --locked --no-deps --format-version 1`),
  );
  const target: string = metadata.target_directory;
  const wasm = join(
    target,
    "wasm32-wasip3",
    guestProfile === "dev" ? "debug" : guestProfile,
  );
  const packages = join(
    target,
    "daytxt",
    guestProfile,
    trapper ? "packages-e2e" : "packages",
  );
  // The hosts scan *every* manifest, so this generated directory must reflect this run's
  // package set, not include obsolete sidecars from previous builds. Keep the e2e trapper
  // and dev-profile builds separate from a concurrently running desktop or plain web shell.
  await rm(packages, { recursive: true, force: true });
  await mkdir(packages, { recursive: true });
  const env: Record<string, string> = {
    DAYTXT_PACKAGE_DIR: packages,
  };
  for (const name of micros) {
    const component = join(wasm, `micro_${name}.wasm`);
    env[`DAYTXT_${name.toUpperCase()}_COMPONENT`] = component;
    if (!packagedMicros.includes(name)) continue;
    const stem = name.replaceAll("_", "-");
    await stripDebug(component, join(packages, `${stem}.component.wasm`));
    const manifest = join(packages, `${stem}.manifest.json`);
    await runExample(
      [...isolated, "-p", `micro_${name}_manifest`],
      "emit_manifest",
      manifest,
    );
    // The example executable name is shared by the emitters. Never package another
    // micro's sidecar if concurrent builds replaced the executable before it ran.
    const { id } = JSON.parse(await readFile(manifest, "utf8"));
    if (id !== `dayframe.${stem}`) {
      throw new Error(`${manifest}: expected dayframe.${stem}, got ${id}`);
    }
  }
  for (const name of examples) {
    env[`DAYTXT_${name.toUpperCase()}_COMPONENT`] = join(
      wasm,
      "examples",
      `${name}.wasm`,
    );
  }
  if (trapper) {
    await stripDebug(
      join(wasm, "examples", "props_supplier.wasm"),
      join(packages, "supplier.component.wasm"),
    );
    await stripDebug(
      join(wasm, "examples", "props_provider.wasm"),
      join(packages, "cards.component.wasm"),
    );
    await runExample(
      [...isolated, "-p", "clay_mdk"],
      "emit_props_manifest",
      packages,
    );
    await stripDebug(
      join(wasm, "examples", "trapper.wasm"),
      join(packages, "trapper.component.wasm"),
    );
    await runExample(
      [...isolated, "-p", "clay_mdk"],
      "emit_trapper_manifest",
      join(packages, "trapper.manifest.json"),
    );
  }
  for (const [key, value] of Object.entries(env)) {
    console.log(`${key}=${value}`);
  }
  return env;
}
