// Operator only. The registry stages content, generates the pins, validates and signs the
// envelope. No private keys, network grants or forge credentials participate in installation.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { readFileSync } from "node:fs";
import { base58btc } from "multiformats/bases/base58";
import { cartridge } from "../src/cartridge.ts";
import { artifact, type build, production } from "./build.ts";

const registry = "org.example.daybook.cartridges";
const blobs = "org.example.daybook.blobs";
const docs = "org.example.daybook.docs";
const tag = "org.example.daybook.cartridge";

export async function day(...args: string[]): Promise<string> {
  const { err, stdout, stderr } = await new Promise<{
    err: Error | null;
    stdout: string;
    stderr: string;
  }>((resolve) => {
    execFile(
      process.env.DAY ?? "day",
      args,
      { maxBuffer: 8 * 1024 * 1024 },
      (err, stdout, stderr) => resolve({ err, stdout, stderr }),
    );
  });
  if (!err) return stdout;
  // execFile's error includes the full argv (which can contain an operator handle).
  const operation = args.slice(0, 2).join(" ");
  const cause = args[0] === "exec" && stdout ? JSON.parse(stdout) : undefined;
  throw new Error(
    `day ${operation} failed: ${stderr || (err as NodeJS.ErrnoException).code}`,
    { cause },
  );
}

export async function invoke(
  method: string,
  input: object,
  ...flags: string[]
) {
  return JSON.parse(await day("exec", method, JSON.stringify(input), ...flags));
}

async function pinVersion(id: string, version: string) {
  const { docId } = await invoke(`${registry}.getCartridge`, { id }, "--get");
  const { capabilityId } = await invoke(`${docs}.mintDocCapability`, {
    scope: {
      read: { [docId]: { only: [tag] } },
      write: {},
      create: [],
      drawers: {},
    },
    rights: ["use"],
  });
  const key = `${tag}/${version}`;
  const { heads } = await invoke(`${docs}.readDatums`, {
    capability: capabilityId,
    docId,
    at: { at: "current" },
    datums: [key],
  });
  // readDatums uses Automerge's hex; a stored DatumPin uses multibase change hashes.
  return {
    ref: `dtxt:datum:${docId}/${key}`,
    heads: heads.map((hex: string) => {
      assert.match(hex, /^[0-9a-f]{64}$/);
      return base58btc.encode(Buffer.from(hex, "hex"));
    }),
  };
}

export async function install({
  manifest,
  wasm,
  port,
}: ReturnType<typeof build>): Promise<string> {
  assert.ok(process.env.DAY_NODE, "select a private node with DAY_NODE");
  const { lexicons, ...fields } = cartridge(port);
  const handler = artifact(wasm);
  assert.deepEqual(JSON.parse(readFileSync(manifest, "utf8")), {
    ...fields,
    lexicons,
    handler,
  });
  await day("node", "status", "--json");
  const { publisher } = await invoke(`${registry}.getPublisher`, {}, "--get");
  const id = `${publisher}/${fields.name}`;
  const { version } = fields;
  const component = {
    $type: `${tag}.wasm`,
    ...handler,
    mediaType: "application/wasm",
  };
  // Resolve existing labels without uploading another blob. A concurrent publication during
  // staging still fails closed: rerun to verify the winner before installing it.
  const existing = await invoke(
    `${registry}.getCartridgeVersion`,
    { id, version },
    "--get",
  ).catch((error) => {
    if (!["UnknownCartridge", "UnknownVersion"].includes(error.cause?.error))
      throw error;
    return null;
  });
  let expected: { signature: unknown; lexicons: object; components: object };
  if (existing) {
    assert.ok(!existing.conflict, `conflicting versions for ${id} ${version}`);
    expected = existing.envelope;
  } else {
    const { capabilityId } = await invoke(`${blobs}.mintCapability`, {
      scope: { put: true },
      rights: ["use"],
    });
    const uploaded = await invoke(
      `${blobs}.put`,
      { capability: capabilityId },
      "--body",
      wasm,
    );
    assert.equal(uploaded.blobId, handler.digest);
    assert.equal(uploaded.lengthOctets, handler.size);
    const staged = await invoke(`${registry}.stageCartridgeVersion`, {
      id,
      version,
      lexicons,
      sidecars: {},
      components: {
        handler: {
          ...component,
          bytes: { ref: "dtxt:datum:self/staged/handler" },
        },
      },
    });
    assert.equal(staged.id, id);
    assert.equal(staged.version, version);
    const { record } = await invoke(`${registry}.publishCartridgeVersion`, {
      envelope: { ...staged, ...fields },
    });
    expected = record.envelope;
    assert.deepEqual(expected.lexicons, staged.lexicons);
    assert.deepEqual(expected.components, staged.components);
  }
  // Check exactly the pin we're about to install, including on reruns. A matching version
  // string alone is no evidence that it points at our bytes, schemas, or permission request.
  const pin = await pinVersion(id, version);
  const resolved = await invoke(`${registry}.resolveCartridgePin`, { pin });
  assert.ok(expected.signature);
  assert.deepEqual(resolved.cartridge, expected);
  assert.deepEqual(resolved.cartridge, {
    id,
    ...fields,
    signature: expected.signature,
    lexicons: expected.lexicons,
    components: expected.components,
  });
  assert.deepEqual(resolved.lexicons, lexicons);
  assert.deepEqual(resolved.sidecars, {});
  assert.deepEqual(Object.keys(resolved.components), ["handler"]);
  const { bytes, ...actual } = resolved.components.handler;
  assert.deepEqual(
    actual,
    component,
    `${id} ${version} already names a different component; use the original build or bump the version`,
  );
  await invoke(`${registry}.installCartridge`, { cartridge: pin });
  await invoke(`${registry}.setCartridgeEnabled`, {
    cartridgeId: id,
    component: "nodule",
    enabled: true,
  });
  return id;
}

if (import.meta.main) console.log(await install(production));
