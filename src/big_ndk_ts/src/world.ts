// Build tools only. Check the resulting component, not a source WIT world which the
// componentizer may have trimmed, and never infer access to a bucket from an import.
import { execFileSync } from "node:child_process";

type Nodule = {
  localState?: Record<string, { kind: string }>;
  routines: Record<
    string,
    { impl: { component: string }; uses: Record<string, object> }
  >;
};

export function checkWorld(
  component: string,
  imports: string[],
  nodule: Nodule,
) {
  const kv = imports
    .filter((name) => /^(wasmcloud|wasi):keyvalue\//.test(name))
    .sort();
  const required = [
    "wasmcloud:keyvalue/store@0.2.0",
    "wasmcloud:keyvalue/types@0.2.0",
  ];
  let previous: string | undefined;
  for (const [name, routine] of Object.entries(nodule.routines)) {
    if (routine.impl.component !== component) continue;
    const where = `component ${component}, routine ${name}`;
    const buckets = Object.keys(routine.uses)
      .filter((key) => nodule.localState?.[key]?.kind === "keyvalue")
      .sort()
      .map((key) => {
        const rights = routine.uses[key] as {
          read?: boolean;
          write?: boolean;
          create?: boolean;
          delete?: boolean;
        };
        const invalid = [
          rights.read,
          rights.write,
          rights.create,
          rights.delete,
        ].some((value) => value !== undefined && typeof value !== "boolean");
        if (
          invalid ||
          (!rights.read && !rights.write) ||
          rights.create ||
          rights.delete
        )
          throw new Error(
            `${where}: KV ${key} requires read or write (not create/delete)`,
          );
        return [key, !!rights.read, !!rights.write];
      });
    const expected = buckets.length ? required : [];
    if (kv.join(",") !== expected.join(","))
      throw new Error(
        `${where}: KV uses require [${expected}], built world imports [${kv}]`,
      );
    const normalized = JSON.stringify(buckets);
    if (previous !== undefined && previous !== normalized)
      throw new Error(
        `${where}: KV rights differ between routines sharing a component`,
      );
    previous = normalized;
  }
  if (previous === undefined && kv.length)
    throw new Error(`component ${component}: KV imports but no routine`);
}

export function checkComponent(
  component: string,
  wasm: string,
  nodule: Nodule,
) {
  const wit: {
    worlds: { imports: Record<string, { interface?: { id: number } }> }[];
    interfaces: { name: string; package: number }[];
    packages: { name: string }[];
  } = JSON.parse(
    execFileSync("wasm-tools", ["component", "wit", "-j", wasm], {
      encoding: "utf8",
      maxBuffer: 8 * 1024 * 1024,
    }),
  );
  const root = wit.worlds[0];
  if (!root) throw new Error(`missing world for ${component}`);
  const imports = Object.entries(root.imports).flatMap(([key, item]) => {
    if (!item.interface) return [];
    const iface = wit.interfaces[item.interface.id];
    if (!iface) throw new Error(`unknown interface ${key}`);
    const pkg = wit.packages[iface.package];
    if (!pkg) throw new Error(`unknown package ${iface.package}`);
    const [name, version] = pkg.name.split("@");
    if (
      name === "wasmcloud:keyvalue" &&
      key !== `interface-${item.interface.id}`
    )
      throw new Error(`labeled KV import ${key} in ${component}`);
    return [`${name}/${iface.name}@${version}`];
  });
  checkWorld(component, imports, nodule);
}
