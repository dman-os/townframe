// The operator installs a real signed version on a disposable node. No fixture executor,
// pre-granted handles, or direct call to the component. Live traffic is explicitly opt-in.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import {
  LexiconIterableIndexer,
  LexiconSchemaBuilder,
} from "@atproto/lex-document";
import { cartridge } from "../src/cartridge.ts";
import {
  BASE,
  GitHubFixture,
  HEAD,
  NUMBER,
  PUSHED,
  REPO_ID,
} from "../src/fixture.ts";
import { artifact, build, production } from "../tools/build.ts";
import { day, install, invoke } from "../tools/install.ts";

const repo = {
  forge: "github",
  instance: "github.com",
  path: "dman-os/townframe",
};
const list = "org.example.forges.listPullRequests";
const get = "org.example.forges.getPullRequest";
const live = process.env.FORGES_LIVE === "1";

test(`install → refuse → grant → read → withdraw (${live ? "GitHub" : "fixture"})`, async (t) => {
  const port = Number(process.env.PASEO_PORT2);
  if (!live) assert.ok(port, "set PASEO_PORT2 to an assigned loopback port");
  const release = live ? production : build(port);
  const index = new LexiconIterableIndexer(
    Object.values(cartridge(release.port).lexicons),
  );
  const listOutput = await LexiconSchemaBuilder.build(index, `${list}#output`);
  const getOutput = await LexiconSchemaBuilder.build(index, `${get}#output`);
  const fixture = new GitHubFixture(`http://host.daybook.internal:${port}`);
  if (!live) {
    const server = createServer((req, res) => {
      assert.equal(req.headers["x-nodule-capability"], undefined);
      assert.equal(req.headers.authorization, undefined);
      const answer = fixture.answer({
        method: req.method as string,
        path: req.url as string,
        headers: new Headers(req.headers as Record<string, string>),
      });
      res.writeHead(answer.status, answer.headers).end(answer.body);
    });
    server.listen(port, "127.0.0.1");
    await once(server, "listening");
    t.after(() => {
      server.close();
    });
  }
  // day appends /day/<64 hex digits>.sock and enforces a 100-byte socket path.
  const root = mkdtempSync(
    join(Buffer.byteLength(tmpdir()) <= 14 ? tmpdir() : "/tmp", "f-"),
  );
  const nodeDir = join(root, "node");
  Object.assign(process.env, {
    DAY_NODE: nodeDir,
    HOME: root,
    XDG_RUNTIME_DIR: root,
    XDG_DATA_HOME: join(root, "data"),
    XDG_CONFIG_HOME: join(root, "config"),
    XDG_CACHE_HOME: join(root, "cache"),
    DBUS_SESSION_BUS_ADDRESS: `unix:path=${root}/no-bus`,
  });
  let started = false;
  t.after(async () => {
    if (started) await day("node", "stop");
    rmSync(root, { recursive: true });
  });
  await day("node", "init", "--json");
  if (!live) {
    const path = join(nodeDir, "node.json");
    const config = JSON.parse(readFileSync(path, "utf8"));
    config.net = { allow_host_loopback: true };
    writeFileSync(path, JSON.stringify(config));
  }
  await day("node", "start", "--bg");
  started = true;
  const memory = (phase: string) => {
    if (process.platform !== "linux") return;
    const pid = readFileSync(join(nodeDir, "node.lock"), "utf8").split("\n")[0];
    const kib = (file: string, key: string) =>
      Number(
        readFileSync(`/proc/${pid}/${file}`, "utf8").match(
          new RegExp(`^${key}:\\s+(\\d+)`, "m"),
        )?.[1],
      );
    const peak = kib("status", "VmHWM");
    const pss = kib("smaps_rollup", "Pss");
    t.diagnostic(
      `${phase}: node peak RSS ${(peak / 1024).toFixed(1)} MiB, current PSS ${(pss / 1024).toFixed(1)} MiB`,
    );
    assert.ok(peak > 0 && pss > 0 && peak < 1024 * 1024);
  };
  memory("boot");
  const id = await install(release);
  assert.equal(await install(release), id);
  if (!live) {
    // Same label and valid local manifest, different component (one extra custom section).
    const wasm = join(root, "other.wasm");
    const manifest = join(root, "other.json");
    writeFileSync(
      wasm,
      Buffer.concat([readFileSync(release.wasm), Buffer.from([0, 2, 1, 65])]),
    );
    writeFileSync(
      manifest,
      JSON.stringify({ ...cartridge(port), handler: artifact(wasm) }),
    );
    await assert.rejects(
      install({ manifest, wasm, port }),
      /different component/,
    );
  }
  const denied = async () => {
    await assert.rejects(invoke(list, { repo }), (cause) => {
      assert.ok(cause instanceof Error);
      assert.partialDeepStrictEqual(cause.cause, {
        error: "MissingAuthority",
        operationError: {
          Context: { MissingAuthority: { cartridge: id, permbind: "github" } },
        },
      });
      return true;
    });
  };
  await denied();
  assert.equal(fixture.requests.length, 0);
  const grant = {
    cartridgeId: id,
    grant: live
      ? "net:api.github.com:443"
      : `net:host.daybook.internal:${port}`,
  };
  const permission = "org.example.daybook.cartridges.setCartridgeGrant";
  await invoke(permission, { ...grant, value: {} });
  const page = await invoke(list, { repo, state: "all", page: { perPage: 1 } });
  listOutput.parse(page);
  assert.equal(page.items.length, 1);
  assert.ok(page.cursor);
  const more = await invoke(list, {
    repo,
    state: "all",
    page: { cursor: page.cursor },
  });
  listOutput.parse(more);
  assert.equal(more.items.length, 1);
  assert.notEqual(more.items[0].number, page.items[0].number);
  const result = await invoke(get, {
    repo,
    number: NUMBER,
    files: { perPage: 2 },
  });
  getOutput.parse(result);
  assert.equal(result.pullRequest.number, NUMBER);
  assert.equal(result.pullRequest.repo.id, String(REPO_ID));
  assert.equal(result.pullRequest.base.sha, BASE);
  assert.equal(result.pullRequest.head.sha, HEAD);
  assert.equal(
    result.commits.items[0].sha,
    "1ab8882007201cbcb5e282e58af80bb01918e93c",
  );
  assert.match(result.files.items[0].patch, /^@@ -117,6 \+117,8 @@/);
  t.diagnostic(
    `${id} #${NUMBER}: ${result.pullRequest.head.sha}, ${result.files.items[0].path}`,
  );
  memory("after read");
  if (live) {
    assert.equal(
      createHash("sha256").update(result.files.items[0].patch).digest("hex"),
      "5314411b2198ed2a02ec8eaed1f82757c27c83eda10e504086c4177ecbdd385b",
    );
  } else {
    assert.ok(fixture.requests.length > 0);
    assert.ok(result.files.cursor);
    const next = await invoke(get, {
      repo,
      number: NUMBER,
      head: HEAD,
      files: { cursor: result.files.cursor },
    });
    assert.equal(next.files.items[0].path, "assets/logo.png");
    fixture.head = PUSHED;
    await assert.rejects(
      invoke(get, { repo, number: NUMBER, head: HEAD }),
      (cause) => {
        assert.ok(cause instanceof Error);
        assert.partialDeepStrictEqual(cause.cause, {
          operationError: { Moved: { head: PUSHED } },
        });
        return true;
      },
    );
  }
  await invoke(permission, grant);
  const before = fixture.requests.length;
  await denied();
  assert.equal(fixture.requests.length, before);
  memory("withdrawn");
});
