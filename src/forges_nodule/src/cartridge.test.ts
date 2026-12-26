import assert from "node:assert/strict";
import { test } from "node:test";
import {
  LexiconIterableIndexer,
  LexiconSchemaBuilder,
} from "@atproto/lex-document";
import { cartridge } from "./cartridge.ts";
import { GITHUB_COM, githubReads } from "./github.ts";

const repo = {
  forge: "github",
  instance: "github.com",
  path: "dman-os/townframe",
};

test("the release declares exactly the served methods and their GET-only network access", () => {
  const cart = cartridge();
  const served = githubReads(GITHUB_COM)
    .map(({ nsid }) => nsid)
    .sort();
  assert.deepEqual(Object.keys(cart.lexicons).sort(), served);
  assert.deepEqual(Object.keys(cart.permbinds), ["github"]);
  assert.equal(cart.permbinds.github.host, "api.github.com");
  assert.equal(cart.permbinds.github.port, 443);
  assert.deepEqual(cart.permbinds.github.methods, ["GET"]);
  assert.equal("browser" in cart.permbinds.github, false);
  assert.deepEqual(cartridge(8443).permbinds.github, {
    ...cart.permbinds.github,
    host: "host.daybook.internal",
    port: 8443,
    browser: false,
  });
  const routines = Object.values(cart.nodule.routines);
  assert.deepEqual(routines.map((r) => r.implements).sort(), served);
  for (const r of routines) {
    assert.equal(r.impl.component, "handler");
    assert.equal(r.impl.export, "handle");
    assert.deepEqual(r.uses, { github: {} });
  }
});

test("published Lexicons validate nested request and result fields, not just the envelope", async () => {
  const index = new LexiconIterableIndexer(Object.values(cartridge().lexicons));
  const schema = (ref: string) =>
    LexiconSchemaBuilder.build(index, `org.example.forges.${ref}`);
  const list = await schema("listPullRequests#input");
  list.parse({ repo });
  assert.throws(() => list.parse({ repo, state: "bogus" }));
  const get = await schema("getPullRequest#input");
  get.parse({ repo, number: 563, files: { perPage: 5 } });
  assert.throws(() => get.parse({ repo, number: 0 }));
  assert.throws(() =>
    get.parse({ repo, number: 1, commits: { perPage: 101 } }),
  );
  const result = await schema("getPullRequest#output");
  const branch = { ref: "main", sha: "a".repeat(40) };
  const valid = {
    pullRequest: {
      repo: { ...repo, id: "123" },
      number: 563,
      title: "PR",
      state: "open",
      draft: false,
      head: branch,
      base: branch,
      warnings: [],
    },
    commits: { items: [] },
    files: { items: [{ path: "foo", status: "added", patchState: "omitted" }] },
  };
  result.parse(valid);
  assert.throws(() =>
    result.parse({
      ...valid,
      files: { items: [{ path: "foo", status: "added" }] },
    }),
  );
  assert.throws(() =>
    result.parse({
      ...valid,
      commits: { items: [{ sha: "abc", parents: [1], message: "" }] },
    }),
  );
});
