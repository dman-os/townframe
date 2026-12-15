import {
  expect,
  type Locator,
  type Page,
  type Request,
  test,
} from "@playwright/test";
import {
  BASE,
  GitHubFixture,
  HEAD,
  NUMBER,
  REPO_ID,
} from "../../forges_nodule/src/fixture";
import { watchFailures } from "./shell";

// intxt on a phone, in the actual webnode shell (delivery step 1 of
// `docs/scratch/intxt-forge-mvp.md`): the panel is opened by tapping through the shell, the
// operator grants what it declares in Settings, and the forge answers through the sandboxed
// service on the node. GitHub itself is a fixture here, so the empty, denied and unavailable
// states are each reached on purpose.
const api = "https://api.github.com";

// A phone: its viewport and touch, in the browser the farm pins.
test.use({
  viewport: { width: 390, height: 844 },
  hasTouch: true,
  isMobile: true,
  trace: "off",
});

/// Shows a shell destination the way a reader on a phone gets to one: the sidebar's own button
/// when the sidebar is on screen, and otherwise the one inside the sidebar drawer. A details pane
/// covers the frame on a phone, where the frame offers only the way back, so that is taken first.
///
/// The shell's controls are looked up over the whole page: its navigation rack is a group whose
/// buttons another micro places, so a lookup scoped to the rack finds the group and none of them.
async function show(page: Page, destination: string) {
  const direct = page.getByRole("button", { name: destination, exact: true });
  const open = page.getByRole("button", { name: "Open sidebar", exact: true });
  const back = page.getByRole("button", { name: "Back", exact: true });
  for (let step = 0; step < 8; step++) {
    // A shell that is still starting offers none of them yet, and deciding from that waits for a
    // control that is about to arrive.
    await expect
      .poll(
        async () =>
          (await direct.isVisible()) ||
          (await open.isVisible()) ||
          (await back.isVisible()),
        { timeout: 60_000 },
      )
      .toBe(true);
    if (await direct.isVisible()) {
      await direct.click({ timeout: 30_000 });
      return;
    }
    if (await open.isVisible()) {
      await open.click({ timeout: 30_000 });
      const drawer = page.getByRole("dialog", { name: "Sidebar" });
      await drawer
        .getByRole("button", { name: destination, exact: true })
        .click({ timeout: 30_000 });
      await expect(drawer).toBeHidden({ timeout: 30_000 });
      return;
    }
    await back.click({ timeout: 30_000 });
  }
  throw new Error(`the shell offers no way to ${destination}`);
}

/// Opens intxt the way a reader does: Layout, then its panel in the layout's list.
async function openIntxt(
  page: Page,
  bootTimeoutMs = 180_000,
): Promise<Locator> {
  await expect(page.locator("html[data-daytxt-node='connected']")).toHaveCount(
    1,
    { timeout: bootTimeoutMs },
  );
  await show(page, "Show Layout");
  const panels = page.getByRole("toolbar", { name: "Panels", exact: true });
  const showIntxt = panels.getByRole("button", {
    name: "Show Intxt panel",
    exact: true,
  });
  const hideIntxt = panels.getByRole("button", {
    name: "Hide Intxt panel",
    exact: true,
  });
  // The layout's rows arrive after its frame, and one toggle or the other says the panel is
  // listed: which one says whether it is already shown.
  await expect
    .poll(async () => (await showIntxt.count()) + (await hideIntxt.count()), {
      timeout: 60_000,
    })
    .toBeGreaterThan(0);
  if (await showIntxt.isVisible()) await showIntxt.click({ timeout: 60_000 });
  const intxt = page.getByRole("region", { name: "Intxt panel", exact: true });
  await expect(intxt).toBeVisible({ timeout: 60_000 });
  return intxt;
}

/// Settings' Node access section, scoped to one cartridge of the node.
async function openNodeAccess(page: Page, cartridge: string): Promise<Locator> {
  await show(page, "Show Settings");
  const section = page.getByRole("button", {
    name: "Open Node access settings",
  });
  const access = page.getByRole("region", {
    name: `Node access of ${cartridge}`,
    exact: true,
  });
  // The shell keeps where it was: the row that opens the section is there when Settings is a
  // list, and the section itself when it is already the details.
  await expect
    .poll(
      async () => (await section.isVisible()) || (await access.isVisible()),
      { timeout: 60_000 },
    )
    .toBe(true);
  if (await section.isVisible()) await section.click({ timeout: 30_000 });
  await expect(access).toBeVisible({ timeout: 60_000 });
  return access;
}

/// The operator's consent to everything one cartridge declares as a whole.
async function grantEverything(page: Page, cartridge: string, granted: string) {
  const access = await openNodeAccess(page, cartridge);
  await access
    .getByRole("button", {
      name: `Grant ${cartridge} everything it declares`,
      exact: true,
    })
    .click({ timeout: 30_000 });
  await expect(
    access.getByRole("button", {
      name: `Withdraw from ${cartridge}: ${granted}`,
      exact: true,
    }),
  ).toBeVisible({ timeout: 60_000 });
  await expect(
    access.getByRole("button", { name: new RegExp(`^Grant ${cartridge}: `) }),
  ).toHaveCount(0);
}

/// Asks the panel for the repository its field holds, and waits until the read is answered.
async function refresh(intxt: Locator, name: string) {
  const refresh = intxt.getByRole("button", { name, exact: true });
  await expect(refresh).toBeEnabled({ timeout: 60_000 });
  await refresh.click({ timeout: 30_000 });
  await expect(refresh).toBeEnabled({ timeout: 60_000 });
}

async function repository(intxt: Locator, path: string) {
  await intxt
    .getByRole("textbox", { name: "Repository", exact: true })
    .fill(path);
}

test("intxt browses open changes on a phone once the operator grants it, and says so when it cannot", async ({
  page,
  context,
}) => {
  test.setTimeout(20 * 60_000);
  const failures = watchFailures(page);
  const requests: Request[] = [];
  context.on("request", (request) => {
    if (new URL(request.url()).origin === api) requests.push(request);
  });
  const github = new GitHubFixture(api);
  await context.route(`${api}/**`, async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    // A repository with no open change, and one whose forge cannot be reached.
    if (url.pathname === "/repos/dman-os/empty/pulls") {
      await route.fulfill({
        status: 200,
        contentType: "application/json; charset=utf-8",
        headers: { "access-control-allow-origin": "*" },
        body: "[]",
      });
      return;
    }
    if (url.pathname.startsWith("/repos/dman-os/down/")) {
      await route.abort("failed");
      return;
    }
    const answer = github.answer({
      method: request.method(),
      path: url.pathname + url.search,
      headers: new Headers(await request.allHeaders()),
    });
    await route.fulfill({
      ...answer,
      headers: {
        ...answer.headers,
        "access-control-allow-origin": "*",
        "access-control-expose-headers": "Link",
      },
    });
  });

  await page.goto("/?enable=all");

  // Denied: intxt declares two forge reads and holds neither, so its first listing is refused
  // before anything reaches the forge. No request left the browser.
  let intxt = await openIntxt(page);
  await expect(intxt.getByText("Not granted yet")).toBeVisible({
    timeout: 60_000,
  });
  await expect(
    intxt.getByText("Grant it in Settings, under Node access"),
  ).toBeVisible();
  expect(requests).toEqual([]);

  // The operator grants intxt its two reads. The forge service itself still holds no network
  // grant, which is a different thing to grant and is said as such.
  await grantEverything(
    page,
    "dayframe.intxt",
    "List open changes from the forge",
  );
  intxt = await openIntxt(page);
  await refresh(intxt, "Refresh changes");
  await expect(intxt.getByText("Forge access not granted")).toBeVisible({
    timeout: 60_000,
  });
  await expect(intxt.getByText("no network grant")).toBeVisible();
  expect(requests).toEqual([]);

  // With the service's network grant too, the open changes arrive.
  await grantEverything(page, "forges", "Network api.github.com:443");
  intxt = await openIntxt(page);
  await refresh(intxt, "Refresh changes");
  const changes = intxt.getByRole("list", {
    name: "Open changes of dman-os/townframe",
    exact: true,
  });
  await expect(changes).toBeVisible({ timeout: 60_000 });
  await expect(changes.getByRole("listitem")).toHaveCount(2);
  // The row of the change this walk opens. The fixture serves both open changes under one title,
  // so the title alone names two rows.
  const row = changes.getByRole("listitem").filter({
    has: page.getByRole("button", {
      name: `Open change ${NUMBER}`,
      exact: true,
    }),
  });
  await expect(
    row.getByRole("heading", {
      name: "Authority, actors, capabilities and grants",
    }),
  ).toBeVisible();
  await expect(row.getByText("Opened by dman-os")).toBeVisible();
  await expect(row.getByText("adr-022 into main")).toBeVisible();

  // Opening one reads it: what the forge says about the change, at its head.
  await intxt
    .getByRole("button", { name: `Open change ${NUMBER}`, exact: true })
    .click({ timeout: 30_000 });
  await expect(
    intxt.getByRole("heading", { name: `Change #${NUMBER}` }),
  ).toBeVisible({ timeout: 60_000 });
  await expect(intxt.getByText("Opened by dman-os")).toBeVisible();
  await expect(
    intxt.getByText(
      `adr-022 (${HEAD.slice(0, 7)}) into main (${BASE.slice(0, 7)})`,
    ),
  ).toBeVisible();
  await expect(intxt.getByText("3 commits · 3 files")).toBeVisible();
  await expect(intxt.getByText("The ADR.")).toBeVisible();
  const paths = requests.map((request) => new URL(request.url()).pathname);
  expect(paths).toContain(`/repos/dman-os/townframe/pulls`);
  expect(paths).toContain(`/repos/dman-os/townframe/pulls/${NUMBER}`);
  expect(paths).toContain(`/repos/dman-os/townframe/pulls/${NUMBER}/commits`);
  expect(paths).toContain(`/repos/dman-os/townframe/pulls/${NUMBER}/files`);
  // The head is read again after the pages, by the repository's own id, to tell whether they are
  // all of one revision.
  expect(paths).toContain(`/repositories/${REPO_ID}/pulls/${NUMBER}`);

  // Empty: a repository with no open change is an answer, not a failure.
  await intxt
    .getByRole("button", { name: "Back to the open changes" })
    .click({ timeout: 30_000 });
  await repository(intxt, "dman-os/empty");
  await refresh(intxt, "Refresh changes");
  await expect(
    intxt.getByText("No open changes in dman-os/empty."),
  ).toBeVisible({ timeout: 60_000 });

  // Unavailable: the forge cannot be reached, and nothing is shown as if it were empty.
  await repository(intxt, "dman-os/down");
  await refresh(intxt, "Refresh changes");
  await expect(intxt.getByText("Forge unavailable")).toBeVisible({
    timeout: 60_000,
  });
  await expect(intxt.getByText("No open changes")).toHaveCount(0);

  // Nothing intxt sent to the forge carried a credential, and nothing on the page shows one.
  for (const request of requests) {
    expect(request.method()).toBe("GET");
    const headers = await request.allHeaders();
    for (const name of ["authorization", "cookie", "x-nodule-capability"]) {
      expect(headers).not.toHaveProperty(name);
    }
  }
  expect(failures).toEqual([]);
});
