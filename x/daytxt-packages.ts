import { $ } from "./utils.ts";

// Shipped components lose their DWARF sections to keep the payload small, while keeping the
// `name` section (guest panic frames resolve function names from it). Rust panic messages
// already carry compile-time file:line:col without DWARF. `--delete '^[.]debug_'` removes
// only DWARF; bare `wasm-tools strip` would also drop `name`, `producers` and
// `component-name`. Re-stripping is byte-identical.
async function stripDebug(input: string, output: string): Promise<void> {
  await $`wasm-tools strip --delete "^[.]debug_" ${input} -o ${output}`;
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
export async function prepareDaytxtPackages(
  { testFixtures, trapper = false, guestProfile = "wasm-release" }: {
    testFixtures: boolean;
    trapper?: boolean;
    guestProfile?: "dev" | "wasm-release";
  },
): Promise<Record<string, string>> {
  // Resolve features without the workspace's native closure. Optimize guests by default:
  // the lab's first diff render burns ~95M fuel with dev, ~9.6M optimized, against a 50M budget.
  const isolated = ["--config", 'resolver.feature-unification="selected"'];
  const targetArgs = ["--target", "wasm32-wasip3", "--profile", guestProfile];
  const micros = testFixtures
    ? [...packagedMicros, "collection_probe"]
    : packagedMicros;
  await $`cargo build --locked ${isolated} ${
    micros.flatMap((name) => ["-p", `micro_${name}`])
  } ${targetArgs}`;
  const examples = testFixtures
    ? ["sleeper", "egress", "dispatch", "overbudget", "lifecycle", "context"]
    : [];
  if (trapper) examples.push("trapper");
  if (testFixtures || trapper) {
    examples.push("props_supplier", "props_provider");
  }
  if (examples.length) {
    await $`cargo build --locked ${isolated} -p clay_mdk ${
      examples.flatMap((name) => ["--example", name])
    } ${targetArgs}`;
  }

  const metadata = await $`cargo metadata --locked --no-deps --format-version 1`
    .json<{ target_directory: string }>();
  const target = $.path(metadata.target_directory);
  const wasm = target.join(
    "wasm32-wasip3",
    guestProfile === "dev" ? "debug" : guestProfile,
  );
  const packages = target.join(
    "daytxt",
    guestProfile,
    trapper ? "packages-e2e" : "packages",
  );
  // The hosts scan *every* manifest, so this generated directory must reflect this run's
  // package set, not include obsolete sidecars from previous builds. Keep the e2e trapper
  // and dev-profile builds separate from a concurrently running desktop or plain web shell.
  await $`rm -rf ${packages}`;
  await Deno.mkdir(packages.toString(), { recursive: true });
  const env: Record<string, string> = {
    DAYTXT_PACKAGE_DIR: packages.toString(),
  };
  for (const name of micros) {
    const component = wasm.join(`micro_${name}.wasm`);
    env[`DAYTXT_${name.toUpperCase()}_COMPONENT`] = component.toString();
    if (!packagedMicros.includes(name)) continue;
    const stem = name.replaceAll("_", "-");
    await stripDebug(
      component.toString(),
      packages.join(`${stem}.component.wasm`).toString(),
    );
    const manifest = packages.join(`${stem}.manifest.json`);
    await $`cargo run --locked ${isolated} -q -p ${`micro_${name}_manifest`} --example emit_manifest -- ${manifest}`;
    // The example executable name is shared by the emitters. Never package another
    // micro's sidecar if concurrent builds replaced the executable before it ran.
    const { id } = JSON.parse(await Deno.readTextFile(manifest.toString()));
    if (id !== `dayframe.${stem}`) {
      throw new Error(`${manifest}: expected dayframe.${stem}, got ${id}`);
    }
  }
  for (const name of examples) {
    env[`DAYTXT_${name.toUpperCase()}_COMPONENT`] = wasm.join(
      "examples",
      `${name}.wasm`,
    ).toString();
  }
  if (trapper) {
    await stripDebug(
      wasm.join("examples", "props_supplier.wasm").toString(),
      packages.join("supplier.component.wasm").toString(),
    );
    await stripDebug(
      wasm.join("examples", "props_provider.wasm").toString(),
      packages.join("cards.component.wasm").toString(),
    );
    await $`cargo run --locked ${isolated} -q -p clay_mdk --example emit_props_manifest -- ${packages}`;
    await stripDebug(
      wasm.join("examples", "trapper.wasm").toString(),
      packages.join("trapper.component.wasm").toString(),
    );
    await $`cargo run --locked ${isolated} -q -p clay_mdk --example emit_trapper_manifest -- ${
      packages.join("trapper.manifest.json")
    }`;
  }
  for (const [key, value] of Object.entries(env)) {
    console.log(`${key}=${value}`);
  }
  return env;
}
