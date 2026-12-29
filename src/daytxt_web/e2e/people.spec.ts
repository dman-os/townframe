import { spawn } from "node:child_process";
import { createServer } from "node:net";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { type Browser, expect, type Page, test } from "@playwright/test";
import { proveDelivery, withMother } from "./mother";
import { watchFailures } from "./shell";

// Invite links are transferable secrets. Do not retain action arguments or DOM snapshots.
test.use({ trace: "off" });

const REPO_ROOT = resolve(import.meta.dirname, "../../..");

async function assertNoBearerLeak(page: Page) {
  const leaked = await page.evaluate(() => {
    const bearer =
      /Bearer\s+[0-9a-f-]+|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.[0-9a-f]{8}-[0-9a-f]{4}-|capability=/i;
    const hits: string[] = [];
    if (bearer.test(location.href)) hits.push("url");
    const walk = (root: Element | ShadowRoot) => {
      if (bearer.test(root.innerHTML)) hits.push("dom");
      for (const element of root.querySelectorAll("*")) {
        if (
          (element instanceof HTMLInputElement ||
            element instanceof HTMLTextAreaElement) &&
          bearer.test(element.value)
        ) {
          hits.push(element.tagName);
        }
        if (element.shadowRoot) walk(element.shadowRoot);
      }
    };
    walk(document.documentElement);
    return hits;
  });
  expect(leaked).toEqual([]);
}

async function freePort(): Promise<number> {
  return new Promise((resolvePort, reject) => {
    const server = createServer();
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (!address || typeof address === "string") {
        server.close();
        reject(new Error("could not allocate a free loopback port"));
        return;
      }
      const { port } = address;
      server.close((error) => (error ? reject(error) : resolvePort(port)));
    });
    server.on("error", reject);
  });
}

async function waitForHttpOk(url: string, timeoutMs = 30_000) {
  const deadline = performance.now() + timeoutMs;
  let lastError = "no response";
  while (performance.now() < deadline) {
    try {
      const response = await fetch(url);
      if (response.ok) return;
      lastError = `HTTP ${response.status}`;
    } catch (error) {
      lastError = String(error);
    }
    await delay(200);
  }
  throw new Error(`${url} did not answer within ${timeoutMs}ms: ${lastError}`);
}

type ExtraOriginServer = {
  origin: string;
  close: () => Promise<void>;
};

async function ensureExtraOrigin(
  configured: string | undefined,
  relayUrl: string,
): Promise<ExtraOriginServer> {
  if (configured) {
    await waitForHttpOk(`${configured}/fixture.json`);
    return { origin: configured, close: async () => {} };
  }
  const port = await freePort();
  const origin = `http://127.0.0.1:${port}`;
  const child = spawn("node", ["x/daytxt-web.ts", "--serve-only"], {
    cwd: REPO_ROOT,
    env: {
      ...process.env,
      HOST: "127.0.0.1",
      PORT: String(port),
      RELAY_URL: relayUrl,
    },
    stdio: "ignore",
  });
  try {
    await waitForHttpOk(`${origin}/fixture.json`);
  } catch (error) {
    child.kill("SIGTERM");
    throw error;
  }
  return {
    origin,
    close: async () => {
      if (child.exitCode !== null) return;
      child.kill("SIGTERM");
      await new Promise<void>((done) => {
        child.once("exit", () => done());
        setTimeout(() => {
          if (child.exitCode === null) child.kill("SIGKILL");
          done();
        }, 3_000);
      });
    },
  };
}

// The open note. Beside a wide enough list its first line is on the page twice, in its row as well.
const reading = (page: Page, text: string) =>
  page.locator('[part~="drawers-source"]').getByText(text, { exact: true });

// End-to-end live People & Sharing across two isolated browser origins sharing only the local Iroh
// relay, driven purely through the built-in Drawers shell with zero Refresh buttons.
test("two isolated origins invite via /invite-unstable#u, admit live, sync notes both ways, remove and dismiss lapsed", async ({
  browser,
  baseURL,
}) => {
  test.setTimeout(360_000);
  if (!baseURL) throw new Error("playwright baseURL is required");
  await share(browser, new URL(baseURL).origin);
});

// Run alone: this proof rebuilds the development site with the local mother's ticket.
if (process.env.DAYTXT_TEST_MOTHER === "1") {
  test("a mother delivers ciphertext after the owner closes", async ({
    browser,
  }) => {
    test.setTimeout(20 * 60_000);
    const address = process.env.DAYTXT_WEB_URL;
    if (!address)
      throw new Error("Set DAYTXT_WEB_URL to a free loopback origin");
    const origin = new URL(address).origin;
    await withMother(origin, (mother) => share(browser, origin, mother));
  });
}

async function share(
  browser: Browser,
  ownerOrigin: string,
  mother?: Parameters<typeof proveDelivery>[3],
) {
  const fixture = (await (
    await fetch(`${ownerOrigin}/fixture.json`)
  ).json()) as {
    relay_url?: string;
  };
  if (!fixture.relay_url) {
    throw new Error(
      `${ownerOrigin}/fixture.json did not advertise a relay_url`,
    );
  }

  const peerServer = await ensureExtraOrigin(
    mother ? ownerOrigin : process.env.DAYTXT_WEB_ORIGIN_2,
    fixture.relay_url,
  );

  const ownerContext = await browser.newContext({ baseURL: ownerOrigin });
  const peerContext = await browser.newContext({ baseURL: peerServer.origin });
  const ownerPage = await ownerContext.newPage();
  const peerPage = await peerContext.newPage();
  const ownerFailures = watchFailures(ownerPage);
  const peerFailures = watchFailures(peerPage);

  try {
    // 1. Owner opens the built-in Drawers browser, creates a drawer, writes a note, and issues a
    //    Curator ("Can edit") invite URL suffixed with /invite-unstable#u….
    await ownerPage.goto("/?open=dayframe.cabinet");
    await expect(
      ownerPage.locator(
        "html[data-daytxt-node='connected'][data-daytxt-ready]",
      ),
    ).toHaveCount(1, { timeout: 120_000 });
    await expect(
      ownerPage.getByRole("button", {
        name: "Open Default drawer",
        exact: true,
      }),
    ).toBeVisible({ timeout: 30_000 });

    // No manual refresh button exists in the Drawers shell.
    await expect(
      ownerPage.getByRole("button", { name: /refresh/i }),
    ).toHaveCount(0);

    await ownerPage
      .getByRole("button", { name: "New drawer", exact: true })
      .click();
    const createdDrawerRow = ownerPage.getByRole("button", {
      name: /^Open Drawer /,
    });
    await expect(createdDrawerRow).toHaveCount(1, { timeout: 30_000 });
    const sharedDrawerRowLabel = (
      (await createdDrawerRow.getAttribute("aria-label")) ??
      (await createdDrawerRow.textContent()) ??
      ""
    ).trim();
    const sharedDrawerName = sharedDrawerRowLabel.replace(/^Open /, "");
    expect(sharedDrawerName).toMatch(/^Drawer /);

    await ownerPage
      .getByRole("button", { name: "New note", exact: true })
      .click();
    await ownerPage
      .getByRole("textbox", { name: "Note text", exact: true })
      .fill("owner note before invite");
    await ownerPage.getByRole("button", { name: "Save", exact: true }).click();
    await expect(
      ownerPage.getByRole("button", { name: "Edit", exact: true }),
    ).toBeVisible({ timeout: 30_000 });
    await expect(reading(ownerPage, "owner note before invite")).toBeVisible({
      timeout: 30_000,
    });

    // Return to the drawer page and record the owner's note row label, then open People.
    await ownerPage.goBack();
    const ownerNoteRows = ownerPage.getByRole("button", {
      name: /^Open note /,
    });
    await expect(ownerNoteRows).toHaveCount(1, { timeout: 30_000 });
    // A row is called by its note's first line, once that is read, and then by its id, which is
    // the same on every device.
    const ownerFirstNoteLabel = (
      (await ownerNoteRows.first().getAttribute("aria-label")) ?? ""
    ).match(/\S+ · \S+$/)?.[0];
    if (!ownerFirstNoteLabel) throw new Error("Missing note ID and slot");

    const peopleTab = ownerPage.getByRole("tab", { name: /^People/ });
    await peopleTab.click();
    const people = ownerPage.getByRole("tabpanel", { name: /^People/ });
    await expect(people.getByText("Owner", { exact: true })).toBeVisible({
      timeout: 30_000,
    });
    await expect(people.getByText(/self-reported/i)).toHaveCount(0);
    if (mother) {
      const hosts = people.getByRole("region", { name: "Mother nodes" });
      await expect(hosts).toContainText(
        "Stores encrypted data · No read access",
        { timeout: 90_000 },
      );
      await expect(
        people.getByRole("region", { name: "Members" }),
      ).not.toContainText("Mother node");
      await hosts.getByRole("button").click();
      await expect(people.getByText("Active", { exact: true })).toBeVisible({
        timeout: 60_000,
      });
      await people.getByRole("button", { name: "Back to People" }).click();
      await ownerPage.getByRole("button", { name: "Show context" }).click();
      const details = ownerPage.getByRole("dialog", { name: "Context" });
      await expect(details).toContainText("Active");
      await expect(details).toContainText("Expires");
      await expect(details).toContainText("16 MiB");
      await expect(details).not.toContainText(
        /endpoint|capability=|owner note/,
      );
      await ownerPage.goBack();
    }

    await people
      .getByRole("button", { name: "Invite someone", exact: true })
      .click();
    const ownerDialog = ownerPage.getByRole("dialog", {
      name: "Invite someone",
      exact: true,
    });
    await ownerDialog
      .getByRole("button", { name: "Create invite link", exact: true })
      .click();
    const inviteInput = ownerDialog.getByRole("textbox", {
      name: "Generated invite link",
      exact: true,
    });
    await expect(inviteInput).toHaveValue(/\/invite-unstable#u/, {
      timeout: 30_000,
    });
    const issuedUrl = await inviteInput.inputValue();
    const parsed = new URL(issuedUrl);
    expect(parsed.pathname).toBe("/invite-unstable");
    expect(parsed.hash).toMatch(/^#u/);
    const peerInviteUrl = `${peerServer.origin}${parsed.pathname}${parsed.hash}`;

    await ownerPage
      .getByRole("button", { name: "Dismiss Invite someone", exact: true })
      .click();
    await expect(ownerDialog).toBeHidden();
    await assertNoBearerLeak(ownerPage);

    // 2. Peer opens /invite-unstable#u… directly: URL & history are scrubbed immediately, Join
    //    sheet previews the invite without auto-submitting, and Bob submits his request manually.
    await peerPage.goto(peerInviteUrl);
    await expect(
      peerPage.locator("html[data-daytxt-node='connected'][data-daytxt-ready]"),
    ).toHaveCount(1, { timeout: 120_000 });

    const scrubbedUrl = new URL(peerPage.url());
    expect(scrubbedUrl.pathname).toBe("/");
    expect(scrubbedUrl.hash).toBe("");

    const joinDialog = peerPage.getByRole("dialog", {
      name: "Join a drawer",
      exact: true,
    });
    await expect(joinDialog).toBeVisible({ timeout: 30_000 });
    await expect(
      joinDialog.getByText("Invitation preview", { exact: true }),
    ).toBeVisible({ timeout: 60_000 });
    // Opening the link must never auto-submit a join request.
    await expect(
      joinDialog.getByText("Request sent", { exact: true }),
    ).toHaveCount(0);

    await joinDialog
      .getByRole("textbox", { name: "Your name", exact: true })
      .fill("Bob");
    await joinDialog
      .getByRole("button", { name: "Request to join", exact: true })
      .click();
    await expect(
      joinDialog.getByText("Request sent", { exact: true }),
    ).toBeVisible({ timeout: 60_000 });
    await assertNoBearerLeak(peerPage);

    // 3. Owner sees Bob's pending request appear live without any Refresh button, and admits Bob.
    //    Bob's name is in the profile his request presents, which is fetched only once somebody
    //    looks at the request. Until then it goes by a key.
    const request = people.getByRole("button", {
      name: /^Inspect request from /,
    });
    await expect(request).toBeVisible({ timeout: 60_000 });
    await request.click();
    await expect(people.getByText("Bob", { exact: true })).toBeVisible({
      timeout: 60_000,
    });
    await expect(people.getByText(/^Verified\./)).toBeVisible();
    await people.getByRole("button", { name: /^Admit/ }).click();
    const viewBob = people.getByRole("button", {
      name: "View Bob",
      exact: true,
    });
    await expect(viewBob).toBeVisible({ timeout: 60_000 });
    await expect(viewBob).toContainText("Can edit");

    // 4. Bob dismisses the Join sheet, sees the shared drawer appear live, reads owner's note, and
    //    writes a new note as Curator that syncs back to Owner live.
    await peerPage
      .getByRole("button", { name: "Dismiss Join a drawer", exact: true })
      .click();
    const peerSharedDrawer = peerPage.getByRole("button", {
      name: `Open ${sharedDrawerName}`,
      exact: true,
    });
    await expect(peerSharedDrawer).toBeVisible({ timeout: 60_000 });
    await peerSharedDrawer.click();

    const peerOwnerNoteRow = peerPage.getByRole("button", {
      name: ownerFirstNoteLabel,
    });
    await expect(peerOwnerNoteRow).toBeVisible({ timeout: 60_000 });
    await peerOwnerNoteRow.click();
    await expect(reading(peerPage, "owner note before invite")).toBeVisible({
      timeout: 30_000,
    });
    await peerPage.goBack();

    if (mother) {
      await proveDelivery(ownerPage, peerPage, sharedDrawerName, mother);
      expect(ownerFailures).toEqual([]);
      expect(peerFailures).toEqual([]);
      return;
    }

    await peerPage
      .getByRole("button", { name: "New note", exact: true })
      .click();
    await peerPage
      .getByRole("textbox", { name: "Note text", exact: true })
      .fill("curator note from bob");
    await peerPage.getByRole("button", { name: "Save", exact: true }).click();
    await expect(
      peerPage.getByRole("button", { name: "Edit", exact: true }),
    ).toBeVisible({ timeout: 30_000 });
    await expect(reading(peerPage, "curator note from bob")).toBeVisible({
      timeout: 30_000,
    });
    await peerPage.goBack();

    // Owner goes back to the notes and sees Bob's appear live among them.
    await ownerPage.getByRole("tab", { name: "Notes", exact: true }).click();
    await expect(ownerNoteRows).toHaveCount(2, { timeout: 60_000 });
    let bobNoteIndex = -1;
    for (let i = 0; i < 2; i += 1) {
      const label = (
        (await ownerNoteRows.nth(i).getAttribute("aria-label")) ?? ""
      ).trim();
      if (!label.endsWith(ownerFirstNoteLabel)) {
        bobNoteIndex = i;
        break;
      }
    }
    expect(bobNoteIndex).toBeGreaterThanOrEqual(0);
    await ownerNoteRows.nth(bobNoteIndex).click();
    await expect(reading(ownerPage, "curator note from bob")).toBeVisible({
      timeout: 30_000,
    });
    await ownerPage.goBack();

    // 5. Owner removes Bob from the drawer; Bob's view transitions to Lapsed and Bob dismisses it.
    await peopleTab.click();
    await viewBob.click();
    await people
      .getByRole("button", { name: "Remove from drawer", exact: true })
      .click();
    await expect(viewBob).toContainText("Removed", { timeout: 30_000 });

    // Bob is on the drawer view; access lapses live and Bob removes it from his list.
    const removeFromList = peerPage.getByRole("button", {
      name: "Remove from list",
      exact: true,
    });
    await expect(removeFromList).toBeVisible({ timeout: 60_000 });
    await removeFromList.click();
    await expect(peerSharedDrawer).toHaveCount(0, { timeout: 30_000 });

    await assertNoBearerLeak(ownerPage);
    await assertNoBearerLeak(peerPage);
    expect(ownerFailures).toEqual([]);
    expect(peerFailures).toEqual([]);
  } finally {
    await ownerContext.close();
    await peerContext.close();
    await peerServer.close();
  }
}
