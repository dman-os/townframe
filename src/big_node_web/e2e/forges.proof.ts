import { createHash } from "node:crypto";
import { gzipSync } from "node:zlib";
import { expect, type Request, test } from "@playwright/test";
import {
  BASE,
  GitHubFixture,
  HEAD,
  NUMBER,
  PUSHED,
  REPO_ID,
} from "../../forges_nodule/src/fixture";

const live = process.env.FORGES_LIVE === "1";
const api = "https://api.github.com";

test("a mismatched handler cannot be installed under the recipe's authority", async ({
  page,
}) => {
  await page.route("**/forges.json", async (route) => {
    const response = await route.fetch();
    const recipe = await response.json();
    recipe.handler.size += 1;
    await route.fulfill({ json: recipe });
  });
  await page.goto("/?ephemeral&port&forges");
  await expect(page.locator("#status")).toContainText(
    "the service handler does not match the recipe",
    { timeout: 5 * 60_000 },
  );
});

test(`installed forge service: deny → grant → PR → withdraw (${live ? "GitHub" : "fixture"})`, async ({
  page,
  context,
}) => {
  const failures: string[] = [];
  page.on("pageerror", (error) => failures.push(error.message));
  page.on("console", (message) => {
    if (message.type() === "error") failures.push(message.text());
  });
  const requests: Request[] = [];
  context.on("request", (request) => {
    if (new URL(request.url()).origin === api) requests.push(request);
  });
  if (!live) {
    const github = new GitHubFixture(api);
    await context.route(`${api}/**`, async (route) => {
      const request = route.request();
      const url = new URL(request.url());
      const answer = github.answer({
        method: request.method(),
        path: url.pathname + url.search,
        headers: new Headers(await request.allHeaders()),
      });
      // Move only after the first read's final, repository-id-addressed head check.
      if (url.pathname === `/repositories/${REPO_ID}/pulls/${NUMBER}`)
        github.head = PUSHED;
      // Fetch hands the worker decoded bytes and the compressed Content-Length;
      // GitHub's CORS policy doesn't expose Content-Encoding. Model that boundary.
      if (url.pathname.endsWith("/commits")) {
        answer.headers["content-length"] = String(gzipSync(answer.body).length);
      }
      await route.fulfill({
        ...answer,
        headers: {
          ...answer.headers,
          "access-control-allow-origin": "*",
          "access-control-expose-headers": "Link",
        },
      });
    });
  }
  await page.goto(`/?ephemeral&port&forges${live ? "" : "&push"}`);
  const status = page.locator("#status");
  await expect(status).not.toHaveText("running", { timeout: 5 * 60_000 });
  expect(await status.textContent()).toBe("ok");
  const proof = await page.evaluate(
    () =>
      (
        window as Window & {
          forgeProof?: {
            id: string;
            patch: string;
            head: string;
            base: string;
            number: number;
            repo: string;
            commit: string;
            path: string;
            moved: string | null;
          };
        }
      ).forgeProof,
  );
  if (!proof) throw new Error("the page returned no forge proof");
  expect(proof).toMatchObject({
    id: expect.stringMatching(/^did:key:[^/]+\/forges$/),
    number: NUMBER,
    state: "open",
    repo: String(REPO_ID),
    head: HEAD,
    base: BASE,
    commit: "1ab8882007201cbcb5e282e58af80bb01918e93c",
    path: "docs/adrs/022-authority-actors-capabilities-and-grants.md",
    moved: live ? null : PUSHED,
  });
  const patch = proof.patch;
  expect(patch).toMatch(/^@@ -117,6 \+117,8 @@/);
  if (live) {
    expect(createHash("sha256").update(patch).digest("hex")).toBe(
      "5314411b2198ed2a02ec8eaed1f82757c27c83eda10e504086c4177ecbdd385b",
    );
  } else {
    expect(patch).toContain("\n+added\n+lines\n");
  }
  for (const request of requests) {
    expect(request.method()).toBe("GET");
    const headers = await request.allHeaders();
    for (const name of ["authorization", "cookie", "x-nodule-capability"]) {
      expect(headers).not.toHaveProperty(name);
    }
  }
  // Neither of the two refused list calls may reach the browser network stack.
  const paths = requests.map((request) => new URL(request.url()).pathname);
  expect(paths.filter((path) => path.endsWith("/pulls"))).toHaveLength(1);
  expect(paths).toContain(`/repositories/${REPO_ID}/pulls/${NUMBER}`);
  expect(failures).toEqual([]);
  console.log(
    `#${proof.number}: head ${proof.head}, commit ${proof.commit}, ${proof.path} ${patch.split("\n")[0]}`,
  );
});
