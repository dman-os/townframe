import assert from "node:assert/strict";
import { test } from "node:test";
import {
  type Implementation,
  Refused,
  type Send,
  serve,
} from "@townframe/big_ndk_ts";
import {
  BASE,
  GitHubFixture,
  HEAD,
  NUMBER,
  PUSHED,
  REPO_ID,
} from "./fixture.ts";
import { githubReads } from "./github.ts";

const API = "http://fixture.test";
// biome-ignore lint/suspicious/noExplicitAny: the assertions walk an answer's JSON freely.
type Json = any;

const REPO = {
  forge: "github",
  instance: "github.com",
  path: "dman-os/townframe",
};
const routes = new Map<string, Implementation>(
  githubReads({ instance: "github.com", api: API }).map((implementation) => [
    implementation.nsid,
    implementation,
  ]),
);

/** Sends every request to `fixture`, as the host's egress would to api.github.com. */
function fixtureSend(fixture: GitHubFixture): Send {
  return async (url, init) => {
    assert.equal(url.origin, API, `a read left the API: ${url.href}`);
    const answer = fixture.answer({
      method: init.method,
      path: url.pathname + url.search,
      headers: init.headers,
    });
    return new Response(answer.body, {
      status: answer.status,
      headers: answer.headers,
    });
  };
}

/** Calls the forges method `name` with `input`, answering its outgoing reads with `send`. */
async function call(
  name: string,
  input: unknown,
  send: Send,
  headers: Record<string, string> = {},
): Promise<{ status: number; json: Json }> {
  const body = new TextEncoder().encode(JSON.stringify(input));
  const answer = await serve(
    routes,
    {
      method: "POST",
      path: `/xrpc/org.example.forges.${name}`,
      headers: new Headers(headers),
      body: async () => body,
    },
    send,
  );
  return {
    status: answer.status,
    json: JSON.parse(new TextDecoder().decode(answer.body)),
  };
}

const get = (input: object, fixture: GitHubFixture) =>
  call(
    "getPullRequest",
    { repo: REPO, number: NUMBER, ...input },
    fixtureSend(fixture),
  );

test("reads a pull request with its first pages, then the next pages of that head", async () => {
  const fixture = new GitHubFixture(API);
  const first = await get(
    { commits: { perPage: 2 }, files: { perPage: 2 } },
    fixture,
  );
  assert.equal(first.status, 200, JSON.stringify(first.json));
  const { pullRequest, commits, files } = first.json;
  assert.deepEqual(
    {
      repo: pullRequest.repo,
      number: pullRequest.number,
      state: pullRequest.state,
      head: pullRequest.head,
      base: pullRequest.base,
      stats: pullRequest.stats,
      checks: pullRequest.checks,
    },
    {
      repo: { ...REPO, id: String(REPO_ID) },
      number: NUMBER,
      state: "open",
      head: { ref: "adr-022", sha: HEAD },
      base: { ref: "main", sha: BASE },
      stats: { additions: 4002, deletions: 12, changedFiles: 3, commits: 3 },
      // No check runs and a combined status with no contexts: nothing to summarise.
      checks: {
        state: "unknown",
        total: 0,
        failed: 0,
        url: `https://github.com/dman-os/townframe/pull/${NUMBER}/checks`,
      },
    },
  );
  assert.deepEqual(pullRequest.warnings, []);
  assert.deepEqual(
    commits.items.map((commit: { sha: string }) => commit.sha.slice(0, 2)),
    ["1a", "2a"],
  );
  assert.deepEqual(commits.items[0].parents, [BASE]);
  assert.equal(
    commits.cursor,
    `/repositories/${REPO_ID}/pulls/${NUMBER}/commits?per_page=2&page=2`,
  );
  assert.equal(
    files.cursor,
    `/repositories/${REPO_ID}/pulls/${NUMBER}/files?per_page=2&page=2`,
  );
  // Anonymous reads cost GitHub's rate limit: the pull request, its check runs and status, a page
  // of each listing, and the pull request again to tell the pages are of one head.
  assert.equal(fixture.requests.length, 6, fixture.requests.join("\n"));

  const next = await get(
    {
      head: HEAD,
      commits: { cursor: commits.cursor },
      files: { cursor: files.cursor },
    },
    fixture,
  );
  assert.equal(next.status, 200, JSON.stringify(next.json));
  assert.deepEqual(
    next.json.commits.items.map((commit: { sha: string }) => commit.sha),
    [HEAD],
  );
  assert.equal(next.json.commits.cursor, undefined);
  assert.equal(next.json.files.cursor, undefined);
});

test("tells an inline patch from one the forge left out and from a change of no lines", async () => {
  const { status, json } = await get({}, new GitHubFixture(API));
  assert.equal(status, 200, JSON.stringify(json));
  assert.deepEqual(
    json.files.items.map((file: Record<string, unknown>) => [
      file.path,
      file.previousPath,
      file.status,
      file.patchState,
      file.patch,
    ]),
    [
      [
        "docs/adrs/022-authority-actors-capabilities-and-grants.md",
        undefined,
        "modified",
        "inline",
        "@@ -117,6 +117,8 @@ grants\n context\n+added\n+lines\n",
      ],
      ["src/huge.rs", undefined, "modified", "omitted", undefined],
      ["assets/logo.png", "logo.png", "renamed", "none", undefined],
    ],
  );
});

test("answers Moved for a head that is not the expected one, or that moved during the read", async () => {
  const stale = await get({ head: PUSHED }, new GitHubFixture(API));
  assert.deepEqual(
    [stale.status, stale.json.operationError],
    [400, { Moved: { head: HEAD } }],
  );

  const fixture = new GitHubFixture(API);
  fixture.afterPages = () => {
    fixture.head = PUSHED;
  };
  const moving = await get({}, fixture);
  assert.deepEqual(
    [moving.status, moving.json.operationError],
    [400, { Moved: { head: PUSHED } }],
  );
});

test("refuses a cursor it did not answer with", async () => {
  const fixture = new GitHubFixture(API);
  const commits = `/repositories/${REPO_ID}/pulls/${NUMBER}/commits`;
  const cursors = [
    // Another listing, another repository, another pull request.
    `/repositories/${REPO_ID}/pulls/${NUMBER}/files?page=2`,
    `/repositories/1/pulls/${NUMBER}/commits?page=2`,
    `/repositories/${REPO_ID}/pulls/1/commits?page=2`,
    // Another origin, and a query a next page does not carry.
    `https://api.github.com${commits}?page=2`,
    `//elsewhere.test${commits}?page=2`,
    `/\\elsewhere.test${commits}?page=2`,
    "//[",
    `${commits}?page=2&access_token=x`,
    `${commits}?page=2%26x`,
  ];
  for (const cursor of cursors) {
    const answer = await get({ head: HEAD, commits: { cursor } }, fixture);
    assert.deepEqual(
      [answer.status, answer.json.error],
      [400, "InvalidCursor"],
      cursor,
    );
  }
  const listing = await call(
    "listPullRequests",
    { repo: REPO, page: { cursor: `${commits}?page=2` } },
    fixtureSend(fixture),
  );
  assert.deepEqual(
    [listing.status, listing.json.error],
    [400, "InvalidCursor"],
  );
  // Only the cursor of another repository needed the pull request's read to be told apart, and
  // none was followed.
  assert.deepEqual(
    fixture.requests.map((request) => request.split("?")[0]),
    [
      `GET /repos/dman-os/townframe/pulls/${NUMBER}`,
      `GET /repos/dman-os/townframe/commits/${HEAD}/check-runs`,
      `GET /repos/dman-os/townframe/commits/${HEAD}/status`,
    ],
  );

  const unanchored = await get(
    { commits: { cursor: `${commits}?page=2` } },
    fixture,
  );
  assert.deepEqual(
    [unanchored.status, unanchored.json.message],
    [400, "head is required to read with a cursor"],
  );
});

test("lists pull requests a page at a time", async () => {
  const fixture = new GitHubFixture(API);
  const { status, json } = await call(
    "listPullRequests",
    { repo: REPO, state: "all", page: { perPage: 1 } },
    fixtureSend(fixture),
  );
  assert.equal(status, 200, JSON.stringify(json));
  assert.ok(json.cursor);
  for (const cursor of [json.cursor, `/repositories/${REPO_ID}/pulls?page=2`]) {
    const wrongRepo = await call(
      "listPullRequests",
      {
        repo: { ...REPO, path: "other/repository" },
        page: { cursor },
      },
      fixtureSend(fixture),
    );
    assert.equal(wrongRepo.json.operationError, "InvalidCursor");
  }
  assert.equal(fixture.requests.length, 1);
  const next = await call(
    "listPullRequests",
    { repo: REPO, state: "all", page: { cursor: json.cursor } },
    fixtureSend(fixture),
  );
  assert.equal(next.json.items[0].number, NUMBER - 1);
  assert.equal(next.json.cursor, undefined);
  assert.deepEqual(
    json.items.map((item: Record<string, unknown>) => [
      item.number,
      item.head,
      item.repo,
    ]),
    [[NUMBER, { ref: "adr-022", sha: HEAD }, { ...REPO, id: String(REPO_ID) }]],
  );
  assert.match(
    fixture.requests[0] as string,
    /^GET \/repos\/dman-os\/townframe\/pulls\?.*state=all/,
  );
});

test("answers what the forge said as the method's errors", async () => {
  const limited = new GitHubFixture(API);
  limited.rateLimited = true;
  const answers = [
    await call(
      "getPullRequest",
      { repo: REPO, number: 1 },
      fixtureSend(new GitHubFixture(API)),
    ),
    await get({}, limited),
    await call(
      "getPullRequest",
      { repo: { ...REPO, instance: "gitlab.com" }, number: 1 },
      () => assert.fail("an unsupported forge was read"),
    ),
  ];
  assert.deepEqual(
    answers.map((answer) => [answer.status, answer.json.operationError]),
    [
      [400, "NotFound"],
      [400, { RateLimited: { resetAt: "2026-12-14T19:42:10.000Z" } }],
      [400, "UnsupportedForge"],
    ],
  );
});

test("hands the host's refusals and the request's budget to the kit", async () => {
  const refusing: Send = async () =>
    new Response(
      JSON.stringify({
        error: "MissingAuthority",
        operationError: {
          Context: {
            MissingAuthority: {
              cartridge: "forges",
              permbind: "github",
              request: "r1",
            },
          },
        },
      }),
      { status: 403 },
    );
  const refused = await call(
    "getPullRequest",
    { repo: REPO, number: NUMBER },
    refusing,
  );
  assert.deepEqual(
    [refused.status, refused.json.operationError],
    [
      400,
      {
        Context: {
          MissingAuthority: {
            request: "r1",
            cartridge: "forges",
            permbind: "github",
          },
        },
      },
    ],
  );

  const denied: Send = async () =>
    new Response(JSON.stringify({ error: "Denied", message: "no permbind" }), {
      status: 403,
    });
  // No grant lifts a `Denied`: the call fails, with the refusal in the chain of causes.
  await assert.rejects(
    call("getPullRequest", { repo: REPO, number: NUMBER }, denied),
    (error) => Refused.find(error)?.refusal.kind === "Denied",
  );

  const hanging: Send = (_url, init) =>
    new Promise((_, reject) =>
      init.signal.addEventListener("abort", () => reject(init.signal.reason)),
    );
  const late = await call(
    "getPullRequest",
    { repo: REPO, number: NUMBER },
    hanging,
    {
      "x-timeout-ms": "20",
    },
  );
  assert.deepEqual(
    [late.status, late.json.operationError],
    [400, { Context: "DeadlineExceeded" }],
  );
});
