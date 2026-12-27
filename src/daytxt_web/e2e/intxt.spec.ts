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

// The forge service is in the site only when it was built with this set. Without it the panel says
// "Node unavailable", which reads like a fault of the node.
test.beforeAll(() => {
  if (!process.env.DAYTXT_WEB_URL && !process.env.BIG_NDK_TS_RUNTIME)
    throw new Error(
      "set BIG_NDK_TS_RUNTIME (x/big-ndk-ts-runtime.ts) to bundle the forge service",
    );
});

/// Shows a shell destination the way a reader on a phone gets to one: the sidebar's own button
/// when the sidebar is on screen, and otherwise the one inside the sidebar drawer. A details pane
/// offers neither on a phone: leave it with the browser's back first.
///
/// The shell's controls are looked up over the whole page: its navigation rack is a group whose
/// buttons another micro places, so a lookup scoped to the rack finds the group and none of them.
async function show(page: Page, destination: string) {
  const direct = page.getByRole("button", { name: destination, exact: true });
  const open = page.getByRole("button", { name: "Open sidebar", exact: true });
  // A shell that is still starting offers neither yet, and deciding from that waits for a control
  // that is about to arrive.
  await expect
    .poll(async () => (await direct.isVisible()) || (await open.isVisible()), {
      timeout: 60_000,
    })
    .toBe(true);
  if (await direct.isVisible()) {
    await direct.click({ timeout: 30_000 });
    return;
  }
  await open.click({ timeout: 30_000 });
  const drawer = page.getByRole("dialog", { name: "Sidebar" });
  await drawer
    .getByRole("button", { name: destination, exact: true })
    .click({ timeout: 30_000 });
  await expect(drawer).toBeHidden({ timeout: 30_000 });
}

/// Opens intxt the way a reader does, from the Intxts destination in the shell sidebar, and gives
/// its content. The `Intxts` region is the shell's and only holds a slot: the panel is slotted into it
/// from outside, so a lookup scoped to the region would never find what the reader sees there.
async function openIntxt(
  page: Page,
  bootTimeoutMs = 180_000,
): Promise<Locator> {
  await expect(page.locator("html[data-daytxt-node='connected']")).toHaveCount(
    1,
    { timeout: bootTimeoutMs },
  );
  await show(page, "Show Intxts");
  await expect(
    page.getByRole("region", { name: "Intxts", exact: true }),
  ).toBeVisible({ timeout: 60_000 });
  const intxt = page.locator(".ct-intxt");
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

/// The operator's consent to everything one cartridge declares as a whole. Leaves the section for
/// the Settings list again, with the browser's back: the shell draws no button of its own for that.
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
  // A drawer is only ever granted by name, so the node's own stays ungranted here.
  await expect(
    access.getByRole("button", {
      name: new RegExp(`^Grant ${cartridge}: (?!Drawer )`),
    }),
  ).toHaveCount(0);
  await page.goBack();
}

/// Shows the panel's forge browser. The panel opens on the shared sessions and keeps whichever view
/// was last shown while it stays mounted, so the browser may be the one on screen already. The view
/// that is not shown stays in the page hidden, where a role lookup does not find it: exactly one
/// of the two buttons is there.
async function showForgeBrowser(intxt: Locator) {
  const pulls = intxt.getByRole("button", {
    name: "Show pull requests",
    exact: true,
  });
  const sessions = intxt.getByRole("button", {
    name: "Show sessions",
    exact: true,
  });
  await expect(pulls.or(sessions)).toBeVisible({ timeout: 60_000 });
  if (await pulls.isVisible()) await pulls.click({ timeout: 30_000 });
  await expect(sessions).toBeVisible({ timeout: 60_000 });
}

/// `text` in the view on screen. The sessions and the forge browser share notice titles, and a
/// text lookup finds the hidden view's too.
function shown(intxt: Locator, text: string): Locator {
  return intxt.getByText(text).filter({ visible: true });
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
  // The e2e site has the forge service but doesn't list it (`x/daytxt-web.ts`).
  await context.route("**/services/index.json", (route) =>
    route.fulfill({
      json: [
        {
          manifest: "services/forges.json",
          wasm: "services/forges_nodule.wasm",
        },
      ],
    }),
  );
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

  // The panel opens on the shared sessions, where someone who followed an invitation arrives with
  // nothing granted: it says what to grant for reading them, and names nothing of the forge. The
  // forge browser is not in the page yet, so it has asked for nothing.
  let intxt = await openIntxt(page);
  await expect(
    intxt.getByRole("heading", { name: "Intxts", exact: true }),
  ).toBeVisible({ timeout: 60_000 });
  await expect(shown(intxt, "Not granted yet")).toBeVisible({
    timeout: 60_000,
  });
  await expect(
    shown(
      intxt,
      "Open Settings, then Node access. Under dayframe.intxt, grant the three intxt reads and the one drawer you joined.",
    ),
  ).toBeVisible();
  await expect(intxt.getByText(/forge/i)).toHaveCount(0);
  await expect(intxt.getByLabel("Repository", { exact: true })).toHaveCount(0);
  expect(requests).toEqual([]);

  // Denied: intxt declares two forge reads and holds neither, so the browser's first listing is
  // refused before anything reaches the forge. No request left the browser.
  await showForgeBrowser(intxt);
  await expect(shown(intxt, "Not granted yet")).toBeVisible({
    timeout: 60_000,
  });
  await expect(
    shown(intxt, "Grant it in Settings, under Node access"),
  ).toBeVisible();
  expect(requests).toEqual([]);

  // The operator grants intxt every read it declares, its two forge reads among them. The forge
  // service itself still holds no network grant, which is a different thing to grant and is said
  // as such.
  await grantEverything(
    page,
    "dayframe.intxt",
    "List open changes from the forge",
  );
  intxt = await openIntxt(page);
  await showForgeBrowser(intxt);
  await refresh(intxt, "Refresh changes");
  await expect(shown(intxt, "Forge access not granted")).toBeVisible({
    timeout: 60_000,
  });
  await expect(shown(intxt, "no network grant")).toBeVisible();
  expect(requests).toEqual([]);

  // With the service's network grant too, the open changes arrive.
  await grantEverything(page, "forges", "Network api.github.com:443");
  intxt = await openIntxt(page);
  await showForgeBrowser(intxt);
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
  await expect(shown(intxt, "No open changes in dman-os/empty.")).toBeVisible({
    timeout: 60_000,
  });

  // Unavailable: the forge cannot be reached, and nothing is shown as if it were empty.
  await repository(intxt, "dman-os/down");
  await refresh(intxt, "Refresh changes");
  await expect(shown(intxt, "Forge unavailable")).toBeVisible({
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
