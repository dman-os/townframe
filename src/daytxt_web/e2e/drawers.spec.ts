import { spawn } from "node:child_process";
import { writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { arch, cpus, loadavg, platform } from "node:os";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import {
  type Browser,
  type BrowserContext,
  type CDPSession,
  expect,
  type Locator,
  type Page,
  test,
} from "@playwright/test";
import { sampleRendererIdle, servedGuestSizes } from "../gui/bench/probes";
import { watchFailures } from "./shell";

// Invite links are transferable secrets. Do not retain action arguments or DOM snapshots.
test.use({ trace: "off" });

const REPO_ROOT = resolve(import.meta.dirname, "../../..");

/// Shows the Lab's drawer experiment. The Lab on screen is the node's cartridge (the shell
/// installs its bundled package on the node), so what it lists is what the node answers it.
async function openDrawers(
  page: Page,
  bootTimeoutMs = 120_000,
): Promise<Locator> {
  await expect(page.locator("html[data-daytxt-node='connected']")).toHaveCount(
    1,
    { timeout: bootTimeoutMs },
  );
  await page
    .getByRole("button", { name: "Show Layout", exact: true })
    .click({ timeout: 60_000 });
  const panels = page.getByRole("list", { name: "Panels", exact: true });
  await expect(panels).toBeVisible({ timeout: 60_000 });
  const showLab = panels.getByRole("button", {
    name: "Show Lab panel",
    exact: true,
  });
  if (await showLab.isVisible()) {
    await showLab.click();
  }
  const lab = page.getByRole("region", { name: "Lab panel", exact: true });
  await expect(lab).toBeVisible({ timeout: 60_000 });
  // The shell draws the region before the Lab has drawn anything in it, so wait for one of the two
  // pages the Lab may be on before deciding which it is.
  const open = lab.getByRole("button", { name: "Open Drawers", exact: true });
  const drawers = lab.getByRole("heading", { name: /^Drawers?$/ });
  await expect(open.or(drawers)).toBeVisible({ timeout: 60_000 });
  if (await open.isVisible()) {
    await open.click({ timeout: 60_000 });
  }
  await expect(drawers).toBeVisible({ timeout: 30_000 });
  return lab;
}

async function openNodeAccess(
  page: Page,
  bootTimeoutMs = 120_000,
): Promise<Locator> {
  await expect(page.locator("html[data-daytxt-node='connected']")).toHaveCount(
    1,
    { timeout: bootTimeoutMs },
  );
  await page
    .getByRole("button", { name: "Show Settings", exact: true })
    .click({ timeout: 60_000 });
  const section = page.getByRole("button", {
    name: "Open Node access settings",
  });
  if (await section.isVisible()) {
    await section.click();
  }
  const access = page.getByRole("region", {
    name: "Node access of dayframe.lab",
    exact: true,
  });
  await expect(access).toBeVisible({ timeout: 30_000 });
  return access;
}

/// The operator's consent, in Settings: everything the Lab declares as a whole. This is the
/// shell's own panel over the operator port, never a guest's.
async function grantLabEverything(page: Page) {
  const access = await openNodeAccess(page);
  await access
    .getByRole("button", {
      name: "Grant dayframe.lab everything it declares",
      exact: true,
    })
    .click();
  // Every need the Lab declares as a whole reads as granted once the grants are read back
  // from the node. A drawer is granted by name, one at a time, so its row is left as it was.
  await expect(
    access.getByRole("button", {
      name: "Withdraw from dayframe.lab: Every drawer",
      exact: true,
    }),
  ).toBeVisible({ timeout: 30_000 });
  await expect(
    access.getByRole("button", { name: /^Grant dayframe\.lab: (?!Drawer )/ }),
  ).toHaveCount(0);
}

async function assertNoBearerLeak(page: Page) {
  const leaked = await page.evaluate(() => {
    const bearer =
      /Bearer\s+[0-9a-f-]+|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.[0-9a-f]{8}-[0-9a-f]{4}-|capability=/i;
    const hits: string[] = [];
    // Only report the surface, never the matched value. Serialized HTML omits both
    // shadow trees and the live value of a field that has been edited.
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

async function refreshDrawersOnce(lab: Locator) {
  const refresh = lab.getByRole("button", {
    name: "Refresh drawers",
    exact: true,
  });
  await expect(refresh).toBeEnabled({ timeout: 30_000 });
  await refresh.click();
  await expect(refresh).toBeEnabled({ timeout: 30_000 });
}

async function refreshUntilVisible(
  lab: Locator,
  target: Locator,
  timeoutMs = 60_000,
) {
  const deadline = performance.now() + timeoutMs;
  while (performance.now() < deadline) {
    if (await target.isVisible()) return;
    await refreshDrawersOnce(lab);
    if (await target.isVisible()) return;
    await delay(400);
  }
  await expect(target).toBeVisible({ timeout: 5_000 });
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
  const child = spawn(
    "deno",
    ["run", "--allow-all", "x/daytxt-web.ts", "--serve-only"],
    {
      cwd: REPO_ROOT,
      env: {
        ...process.env,
        HOST: "127.0.0.1",
        PORT: String(port),
        RELAY_URL: relayUrl,
      },
      stdio: "ignore",
    },
  );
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

type WsCounters = {
  sentFrames: number;
  receivedFrames: number;
  sentBytes: number;
  receivedBytes: number;
};

type PeerHandle = {
  name: string;
  origin: string;
  context: BrowserContext;
  page: Page;
  cdp: CDPSession;
  failures: string[];
  resetWs: () => void;
  readWs: () => WsCounters;
  snapshotMemory: (lab: Locator) => Promise<{
    labPresentationElements: number;
    isolateJsHeapUsedBytes: number;
    isolateBackingStorageBytes: number;
    targetDomNodes: number;
  }>;
  close: () => Promise<void>;
};

function wsFrameBytes(frame: { opcode: number; payloadData: string }): number {
  if (frame.opcode === 2) {
    return Buffer.from(frame.payloadData, "base64").byteLength;
  }
  return Buffer.byteLength(frame.payloadData, "utf8");
}

async function openOriginPeer(
  browser: Browser,
  name: string,
  origin: string,
): Promise<PeerHandle> {
  const context = await browser.newContext({ baseURL: origin });
  const page = await context.newPage();
  const failures = watchFailures(page);
  const cdp = await context.newCDPSession(page);

  let counters: WsCounters = {
    sentFrames: 0,
    receivedFrames: 0,
    sentBytes: 0,
    receivedBytes: 0,
  };
  const onSent = (params: {
    response: { opcode: number; payloadData: string };
  }) => {
    counters.sentFrames += 1;
    counters.sentBytes += wsFrameBytes(params.response);
  };
  const onReceived = (params: {
    response: { opcode: number; payloadData: string };
  }) => {
    counters.receivedFrames += 1;
    counters.receivedBytes += wsFrameBytes(params.response);
  };

  // The Iroh socket lives in a dedicated worker. In non-flattened mode its events
  // arrive as session messages, not page events. Keep counts, never frame contents.
  const workerSessions = new Set<string>();
  cdp.on("Network.webSocketFrameSent", onSent);
  cdp.on("Network.webSocketFrameReceived", onReceived);
  cdp.on(
    "Target.attachedToTarget",
    async (event: { sessionId: string; targetInfo: { type: string } }) => {
      if (event.targetInfo.type !== "worker") return;
      workerSessions.add(event.sessionId);
      try {
        await cdp.send("Target.sendMessageToTarget", {
          sessionId: event.sessionId,
          message: JSON.stringify({ id: 1, method: "Network.enable" }),
        });
      } catch (error) {
        // A reload can end a worker before Network.enable is delivered.
        if (workerSessions.has(event.sessionId) && !page.isClosed()) {
          failures.push(`Worker network measurement failed: ${error}`);
        }
      }
    },
  );
  cdp.on("Target.detachedFromTarget", ({ sessionId }) => {
    workerSessions.delete(sessionId);
  });
  cdp.on("Target.receivedMessageFromTarget", ({ sessionId, message }) => {
    if (!workerSessions.has(sessionId)) return;
    const { id, error, method, params } = JSON.parse(message);
    if (id === 1 && error) failures.push("Worker rejected Network.enable");
    if (method === "Network.webSocketFrameSent") onSent(params);
    if (method === "Network.webSocketFrameReceived") onReceived(params);
  });
  await cdp.send("Network.enable");
  await cdp.send("Target.setAutoAttach", {
    autoAttach: true,
    waitForDebuggerOnStart: false,
    flatten: false,
  });

  return {
    name,
    origin,
    context,
    page,
    cdp,
    failures,
    resetWs: () => {
      counters = {
        sentFrames: 0,
        receivedFrames: 0,
        sentBytes: 0,
        receivedBytes: 0,
      };
    },
    readWs: () => ({ ...counters }),
    snapshotMemory: async (lab: Locator) => {
      const [heap, dom, labPresentationElements] = await Promise.all([
        cdp.send("Runtime.getHeapUsage"),
        cdp.send("Memory.getDOMCounters"),
        lab.locator("[data-clay-presentation]").count(),
      ]);
      return {
        labPresentationElements,
        isolateJsHeapUsedBytes: heap.usedSize,
        isolateBackingStorageBytes: heap.backingStorageSize,
        targetDomNodes: dom.nodes,
      };
    },
    close: async () => {
      await cdp.detach().catch(() => {});
      await context.close();
    },
  };
}

// Before the operator grants anything the node refuses the Lab. A refusal is not a list of
// zero drawers, and the Lab says where consent is given instead of looking empty.
test("the Lab reaches no drawer until the operator grants it node access", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?enable=all&open=dayframe.layout");
  const lab = await openDrawers(page);
  const refusal = lab.getByRole("alert");
  await expect(refusal).toContainText("Not granted yet");
  await expect(refusal).toContainText("Settings, under Node access");
  await expect(
    lab.getByText("No drawers in this scope.", { exact: true }),
  ).toHaveCount(0);
  await expect(lab.getByRole("button", { name: /^Open z/ })).toHaveCount(0);

  // Refreshing or reopening without consent asks the node again and is refused again, never
  // falling back to an empty list.
  const refresh = lab.getByRole("button", {
    name: "Refresh drawers",
    exact: true,
  });
  await refresh.click();
  await expect(refresh).toBeEnabled();
  await expect(refusal).toContainText("Not granted yet");
  await expect(
    lab.getByText("No drawers in this scope.", { exact: true }),
  ).toHaveCount(0);

  const firstRefusal = await refusal.evaluateHandle((element) => element);
  await lab.getByRole("button", { name: "Back", exact: true }).click();
  await expect(
    lab.getByRole("heading", { name: "Drawers", exact: true }),
  ).toHaveCount(0);
  expect(await firstRefusal.evaluate((element) => element.isConnected)).toBe(
    false,
  );
  await firstRefusal.dispose();

  await lab.getByRole("button", { name: "Open Drawers", exact: true }).click();
  await expect(refusal).toContainText("Not granted yet");
  expect(failures).toEqual([]);
});

// The owner's whole path on one device: consent, a new drawer, a note saved through the
// node, and an invite link to hand over. Nothing here claims another device has anything.
test("a granted Lab creates a drawer, saves a note in it and issues an invite link", async ({
  page,
}) => {
  test.setTimeout(180_000);
  const failures = watchFailures(page);
  await page.goto("/?enable=all&open=dayframe.layout");
  await grantLabEverything(page);

  const lab = await openDrawers(page);
  const drawers = lab.getByRole("list", {
    name: "Drawers in this scope",
    exact: true,
  });
  // Consent waited for the composition to bind the re-minted handles, so the Lab's first
  // listing already sees the node's answer, including the drawer the node keeps for itself.
  await expect(drawers.getByText("This device's own drawer.")).toBeVisible({
    timeout: 30_000,
  });
  await expect(lab.getByRole("alert")).toHaveCount(0);

  await lab.getByRole("button", { name: "New drawer", exact: true }).click();
  // A success is a status, not an alert.
  await expect(
    lab.getByRole("status").filter({ hasText: "Drawer created" }),
  ).toBeVisible({ timeout: 30_000 });
  const created = drawers
    .getByRole("listitem")
    .filter({ hasText: "Standing: Owner" })
    .filter({ hasNotText: "This device's own drawer." });
  await expect(created).toHaveCount(1, { timeout: 30_000 });
  await created.getByRole("button", { name: /^Open / }).click();

  const notes = lab.getByRole("region", { name: "Notes", exact: true });
  await expect(notes.getByText("No notes in this drawer.")).toBeVisible({
    timeout: 30_000,
  });
  await lab.getByRole("button", { name: "New note", exact: true }).click();
  const note = notes.getByRole("textbox", { name: "Note 1", exact: true });
  await expect(note).toBeVisible({ timeout: 30_000 });
  const save = notes.getByRole("button", { name: "Save note 1", exact: true });
  // Nothing to save until the text differs from what the node holds.
  await expect(save).toBeDisabled();
  await note.fill("first note of the drawer");
  await save.click();
  await expect(
    notes.getByRole("status").filter({ hasText: "Saved on this device" }),
  ).toBeVisible({ timeout: 30_000 });
  // A local write is local: the panel never says another member has it.
  await expect(lab.getByText(/synced/i)).toHaveCount(0);
  // The field keeps what was typed after the node's own echo of the save arrives.
  await expect(note).toHaveValue("first note of the drawer");

  await lab
    .getByRole("button", { name: "Create invite link", exact: true })
    .click();
  const link = lab.getByRole("textbox", {
    name: "Invite link to hand over",
    exact: true,
  });
  await expect(link).toHaveValue(/\S/, { timeout: 30_000 });

  // The drawer and its note are the node's, not this panel's: leaving and coming back reads
  // them again.
  await lab.getByRole("button", { name: "Back", exact: true }).click();
  await created.getByRole("button", { name: /^Open / }).click();
  await expect(
    notes.getByRole("textbox", { name: "Note 1", exact: true }),
  ).toHaveValue("first note of the drawer", { timeout: 30_000 });

  await assertNoBearerLeak(page);
  expect(failures).toEqual([]);
});

// Ordinary `#drawers` consent beside `#unstableDrawerSteward`: selecting one drawer in Settings
// without `Every drawer` lists and edits only that drawer, refuses steward-only actions as
// `Access denied`, hides the second drawer, and answers `Not granted yet` (never an empty list)
// once the selected drawer's grant is withdrawn.
test("selecting one drawer instead of Every drawer narrows the Lab to that drawer until it is withdrawn", async ({
  page,
}) => {
  test.setTimeout(180_000);
  const failures = watchFailures(page);
  await page.goto("/?enable=all&open=dayframe.layout");
  await grantLabEverything(page);

  let lab = await openDrawers(page);
  const userDrawers = () =>
    lab
      .getByRole("list", { name: "Drawers in this scope", exact: true })
      .getByRole("listitem")
      .filter({ hasText: "Standing: Owner" })
      .filter({ hasNotText: "This device's own drawer." });

  await lab.getByRole("button", { name: "New drawer", exact: true }).click();
  await expect(userDrawers()).toHaveCount(1, { timeout: 30_000 });
  const firstId = (
    (await userDrawers().first().locator("h3").textContent()) ?? ""
  ).trim();
  expect(firstId).toMatch(/^z/);
  await lab
    .getByRole("button", { name: `Open ${firstId}`, exact: true })
    .click();
  await lab.getByRole("button", { name: "New note", exact: true }).click();
  const notes = () => lab.getByRole("region", { name: "Notes", exact: true });
  await notes()
    .getByRole("textbox", { name: "Note 1", exact: true })
    .fill("note in the granted drawer");
  await notes()
    .getByRole("button", { name: "Save note 1", exact: true })
    .click();
  await expect(
    notes().getByRole("status").filter({ hasText: "Saved on this device" }),
  ).toBeVisible({ timeout: 30_000 });
  await lab.getByRole("button", { name: "Back", exact: true }).click();

  await lab.getByRole("button", { name: "New drawer", exact: true }).click();
  await expect(userDrawers()).toHaveCount(2, { timeout: 30_000 });
  const secondId = (
    (await userDrawers()
      .filter({ hasNotText: firstId })
      .first()
      .locator("h3")
      .textContent()) ?? ""
  ).trim();
  expect(secondId).toMatch(/^z/);
  expect(secondId).not.toEqual(firstId);
  await lab
    .getByRole("button", { name: `Open ${secondId}`, exact: true })
    .click();
  await lab.getByRole("button", { name: "New note", exact: true }).click();
  await notes()
    .getByRole("textbox", { name: "Note 1", exact: true })
    .fill("note in the ungranted drawer");
  await notes()
    .getByRole("button", { name: "Save note 1", exact: true })
    .click();
  await expect(
    notes().getByRole("status").filter({ hasText: "Saved on this device" }),
  ).toBeVisible({ timeout: 30_000 });
  await lab.getByRole("button", { name: "Back", exact: true }).click();

  // Switch from steward consent to a single per-drawer `#drawers` grant on `firstId` (withdrawing
  // and re-granting `firstId` exercises the Settings per-drawer `EntryAccess::Write` toggle).
  let access = await openNodeAccess(page);
  for (const withdraw of [
    "Every drawer",
    `Drawer ${secondId}`,
    `Drawer ${firstId}`,
  ]) {
    await access
      .getByRole("button", {
        name: `Withdraw from dayframe.lab: ${withdraw}`,
        exact: true,
      })
      .click();
    await expect(
      access.getByRole("button", {
        name: `Grant dayframe.lab: ${withdraw}`,
        exact: true,
      }),
    ).toBeVisible({ timeout: 30_000 });
  }
  await access
    .getByRole("button", {
      name: `Grant dayframe.lab: Drawer ${firstId}`,
      exact: true,
    })
    .click();
  await expect(
    access.getByRole("button", {
      name: `Withdraw from dayframe.lab: Drawer ${firstId}`,
      exact: true,
    }),
  ).toBeVisible({ timeout: 30_000 });

  lab = await openDrawers(page);
  const scopedList = lab.getByRole("list", {
    name: "Drawers in this scope",
    exact: true,
  });
  await expect(scopedList.getByRole("listitem")).toHaveCount(1);
  await expect(scopedList).toContainText(firstId);
  await expect(scopedList).not.toContainText(secondId);
  await expect(scopedList.getByText("This device's own drawer.")).toHaveCount(
    0,
  );

  // Creating a new drawer without steward consent is refused as `Access denied`, not `Not granted yet`.
  await lab.getByRole("button", { name: "New drawer", exact: true }).click();
  await expect(
    lab.getByRole("alert").filter({ hasText: "Access denied" }),
  ).toBeVisible({ timeout: 30_000 });
  await expect(scopedList.getByRole("listitem")).toHaveCount(1);

  await lab
    .getByRole("button", { name: `Open ${firstId}`, exact: true })
    .click();
  const grantedNote = notes().getByRole("textbox", {
    name: "Note 1",
    exact: true,
  });
  await expect(grantedNote).toHaveValue("note in the granted drawer", {
    timeout: 30_000,
  });
  await grantedNote.fill("note in the granted drawer, edited");
  await notes()
    .getByRole("button", { name: "Save note 1", exact: true })
    .click();
  await expect(
    notes().getByRole("status").filter({ hasText: "Saved on this device" }),
  ).toBeVisible({ timeout: 30_000 });
  // Invite listing requires Admin/steward reach, so the sharing card reports `Access denied`
  // while notes in the granted drawer remain readable and writable.
  await expect(
    lab.getByRole("alert").filter({ hasText: "Access denied" }),
  ).toBeVisible({ timeout: 30_000 });
  await expect(lab.getByText("note in the ungranted drawer")).toHaveCount(0);

  // Withdraw the remaining drawer grant: Lab loses its domain handles and shows `Not granted yet`
  // rather than an empty drawer list.
  access = await openNodeAccess(page);
  await access
    .getByRole("button", {
      name: `Withdraw from dayframe.lab: Drawer ${firstId}`,
      exact: true,
    })
    .click();
  await expect(
    access.getByRole("button", {
      name: `Grant dayframe.lab: Drawer ${firstId}`,
      exact: true,
    }),
  ).toBeVisible({ timeout: 30_000 });

  lab = await openDrawers(page);
  await expect(lab.getByRole("alert")).toContainText("Not granted yet");
  await expect(
    lab.getByText("No drawers in this scope.", { exact: true }),
  ).toHaveCount(0);
  await expect(
    lab.getByRole("list", { name: "Drawers in this scope", exact: true }),
  ).toHaveCount(0);
  expect(failures).toEqual([]);
});

// Same-origin leader lock: a second tab on the same origin waits on `navigator.locks`
// (`"big-node-web"`) instead of colliding on OPFS, and boots the persisted node once the first
// tab closes.
test("a second same-origin tab waits on the big-node-web leader lock until the first tab closes", async ({
  page,
}) => {
  test.setTimeout(180_000);
  const firstFailures = watchFailures(page);
  await page.goto("/?enable=all&open=dayframe.layout");
  await grantLabEverything(page);

  const firstLab = await openDrawers(page);
  await firstLab
    .getByRole("button", { name: "New drawer", exact: true })
    .click();
  const created = firstLab
    .getByRole("list", { name: "Drawers in this scope", exact: true })
    .getByRole("listitem")
    .filter({ hasText: "Standing: Owner" })
    .filter({ hasNotText: "This device's own drawer." });
  await expect(created).toHaveCount(1, { timeout: 30_000 });
  const drawerId = ((await created.locator("h3").textContent()) ?? "").trim();
  await firstLab
    .getByRole("button", { name: `Open ${drawerId}`, exact: true })
    .click();
  await firstLab.getByRole("button", { name: "New note", exact: true }).click();
  const firstNotes = firstLab.getByRole("region", {
    name: "Notes",
    exact: true,
  });
  await firstNotes
    .getByRole("textbox", { name: "Note 1", exact: true })
    .fill("persisted behind the leader lock");
  await firstNotes
    .getByRole("button", { name: "Save note 1", exact: true })
    .click();
  await expect(
    firstNotes.getByRole("status").filter({ hasText: "Saved on this device" }),
  ).toBeVisible({ timeout: 30_000 });

  const secondTab = await page.context().newPage();
  const secondFailures = watchFailures(secondTab);
  await secondTab.goto("/?enable=all&open=dayframe.layout");

  await expect
    .poll(
      async () =>
        page.evaluate(async () => {
          const locks = await navigator.locks.query();
          return {
            held: (locks.held ?? []).filter((l) => l.name === "big-node-web")
              .length,
            pending: (locks.pending ?? []).filter(
              (l) => l.name === "big-node-web",
            ).length,
          };
        }),
      { timeout: 30_000 },
    )
    .toEqual({ held: 1, pending: 1 });
  await expect(secondTab.locator("html[data-daytxt-ready]")).toHaveCount(0);
  await expect(secondTab.locator("#opening [role=status]")).toContainText(
    "Close the other tab",
  );

  // Closing the first tab terminates its worker and releases `"big-node-web"`.
  await page.close();
  expect(firstFailures).toEqual([]);

  const secondLab = await openDrawers(secondTab);
  await secondLab
    .getByRole("button", { name: `Open ${drawerId}`, exact: true })
    .click();
  await expect(
    secondLab
      .getByRole("region", { name: "Notes", exact: true })
      .getByRole("textbox", { name: "Note 1", exact: true }),
  ).toHaveValue("persisted behind the leader lock", { timeout: 30_000 });
  expect(secondFailures).toEqual([]);
  await secondTab.close();
});

// Three isolated origins sharing only the local Iroh relay: owner, revoked peer (Bob) and online
// positive-control peer (Carol), driven solely through the sandboxed Lab guest UI.
test("three isolated browser origins create, invite, admit, sync notes, survive reload and enforce revocation against an online positive control", async ({
  browser,
  baseURL,
}) => {
  test.setTimeout(480_000);
  if (!baseURL) throw new Error("playwright baseURL is required");
  const ownerOrigin = new URL(baseURL).origin;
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
    process.env.DAYTXT_WEB_ORIGIN_2,
    fixture.relay_url,
  );
  const controlServer = await ensureExtraOrigin(
    process.env.DAYTXT_WEB_ORIGIN_3,
    fixture.relay_url,
  );

  let owner: PeerHandle | undefined;
  let peer: PeerHandle | undefined;
  let control: PeerHandle | undefined;
  try {
    owner = await openOriginPeer(browser, "owner", ownerOrigin);
    peer = await openOriginPeer(browser, "revoked-peer", peerServer.origin);
    control = await openOriginPeer(
      browser,
      "online-control",
      controlServer.origin,
    );

    const bootOne = async (actor: PeerHandle) => {
      const bootStart = performance.now();
      await actor.page.goto("/?enable=all&open=dayframe.layout");
      await grantLabEverything(actor.page);
      const lab = await openDrawers(actor.page);
      const bootMs = performance.now() - bootStart;
      const ownRow = lab
        .getByRole("list", { name: "Drawers in this scope", exact: true })
        .getByRole("listitem")
        .filter({ hasText: "This device's own drawer." });
      await expect(ownRow).toHaveCount(1);
      const ownDrawerId = (
        (await ownRow.locator("h3").textContent()) ?? ""
      ).trim();
      return { lab, ownDrawerId, bootMs };
    };

    const bootedOwner = await bootOne(owner);
    const bootedPeer = await bootOne(peer);
    const bootedControl = await bootOne(control);
    let ownerLab = bootedOwner.lab;
    let peerLab = bootedPeer.lab;
    const controlLab = bootedControl.lab;

    // Every origin holds an isolated node identity with its own default realm drawer.
    expect(
      new Set([
        bootedOwner.ownDrawerId,
        bootedPeer.ownDrawerId,
        bootedControl.ownDrawerId,
      ]).size,
    ).toBe(3);

    // 1. Owner creates a shared drawer, writes the initial note, and issues an invite link.
    await ownerLab
      .getByRole("button", { name: "New drawer", exact: true })
      .click();
    const ownerCreated = ownerLab
      .getByRole("list", { name: "Drawers in this scope", exact: true })
      .getByRole("listitem")
      .filter({ hasText: "Standing: Owner" })
      .filter({ hasNotText: "This device's own drawer." });
    await expect(ownerCreated).toHaveCount(1, { timeout: 30_000 });
    const sharedId = (
      (await ownerCreated.locator("h3").textContent()) ?? ""
    ).trim();
    expect(sharedId).toMatch(/^z/);

    await ownerLab
      .getByRole("button", { name: `Open ${sharedId}`, exact: true })
      .click();
    const notesOf = (lab: Locator) =>
      lab.getByRole("region", { name: "Notes", exact: true });
    await expect(
      notesOf(ownerLab).getByText("No notes in this drawer."),
    ).toBeVisible({ timeout: 30_000 });
    await ownerLab
      .getByRole("button", { name: "New note", exact: true })
      .click();
    const ownerNote = () =>
      notesOf(ownerLab).getByRole("textbox", { name: "Note 1", exact: true });
    await ownerNote().fill("v1 before peers join");
    await notesOf(ownerLab)
      .getByRole("button", { name: "Save note 1", exact: true })
      .click();
    await expect(
      notesOf(ownerLab)
        .getByRole("status")
        .filter({ hasText: "Saved on this device" }),
    ).toBeVisible({ timeout: 30_000 });

    await ownerLab
      .getByRole("button", { name: "Create invite link", exact: true })
      .click();
    const linkBox = ownerLab.getByRole("textbox", {
      name: "Invite link to hand over",
      exact: true,
    });
    await expect(linkBox).toHaveValue(/\S/, { timeout: 30_000 });
    const inviteLink = await linkBox.inputValue();

    // 2. Both peers preview the invite link and ask to join. Asking is not membership.
    const submitBid = async (lab: Locator, displayName: string) => {
      await lab
        .getByRole("textbox", { name: "Invite link", exact: true })
        .fill(inviteLink);
      await lab
        .getByRole("button", { name: "Check invite", exact: true })
        .click();
      await expect(
        lab
          .getByRole("status")
          .filter({ hasText: "This link is a drawer invite." }),
      ).toBeVisible({ timeout: 30_000 });
      await lab
        .getByRole("textbox", { name: "Your name", exact: true })
        .fill(displayName);
      await lab
        .getByRole("button", { name: "Ask to join", exact: true })
        .click();
      await expect(
        lab.getByRole("status").filter({ hasText: "Asked to join" }),
      ).toBeVisible({ timeout: 30_000 });
      await expect(
        lab.getByRole("button", { name: `Open ${sharedId}`, exact: true }),
      ).toHaveCount(0);
    };
    await submitBid(peerLab, "Bob");
    await submitBid(controlLab, "Carol");

    // 3. Owner refreshes until both bids arrive, then admits Bob and Carol.
    for (const invitee of ["Bob", "Carol"]) {
      const admit = ownerLab.getByRole("button", {
        name: `Admit ${invitee}`,
        exact: true,
      });
      await refreshUntilVisible(ownerLab, admit);
      await admit.click();
      await expect(
        ownerLab.getByRole("status").filter({ hasText: "Admitted" }),
      ).toBeVisible({ timeout: 30_000 });
      await expect(
        ownerLab.getByRole("button", {
          name: `Remove ${invitee}`,
          exact: true,
        }),
      ).toBeVisible({ timeout: 30_000 });
    }

    // 4. Both peers refresh until the admitted drawer arrives (without a per-drawer grant), open
    //    it, and read the initial note. Members see no owner sharing controls.
    for (const lab of [peerLab, controlLab]) {
      const openShared = lab.getByRole("button", {
        name: `Open ${sharedId}`,
        exact: true,
      });
      await refreshUntilVisible(lab, openShared);
      await openShared.click();
      await expect(
        notesOf(lab).getByRole("textbox", { name: "Note 1", exact: true }),
      ).toHaveValue("v1 before peers join", { timeout: 60_000 });
      await expect(
        lab.getByRole("heading", { name: "Share this drawer", exact: true }),
      ).toHaveCount(0);
    }

    const peerNote = () =>
      notesOf(peerLab).getByRole("textbox", { name: "Note 1", exact: true });
    const controlNote = () =>
      notesOf(controlLab).getByRole("textbox", { name: "Note 1", exact: true });

    // 5. Measure live small-edit latency and relay WebSocket bytes (Owner → Bob & Carol).
    const allActors = [owner, peer, control];
    const resetAllWs = () => {
      for (const actor of allActors) actor.resetWs();
    };
    const readAllWs = () =>
      Object.fromEntries(
        allActors.map((actor) => [actor.name, actor.readWs()]),
      );

    resetAllWs();
    await ownerNote().fill("v2 small live edit");
    const smallEditStart = performance.now();
    await notesOf(ownerLab)
      .getByRole("button", { name: "Save note 1", exact: true })
      .click();
    const [smallOwnerSavedMs, smallPeerVisibleMs, smallControlVisibleMs] =
      await Promise.all([
        (async () => {
          await expect(
            notesOf(ownerLab)
              .getByRole("status")
              .filter({ hasText: "Saved on this device" }),
          ).toBeVisible({ timeout: 30_000 });
          return performance.now() - smallEditStart;
        })(),
        (async () => {
          await expect(peerNote()).toHaveValue("v2 small live edit", {
            timeout: 60_000,
          });
          return performance.now() - smallEditStart;
        })(),
        (async () => {
          await expect(controlNote()).toHaveValue("v2 small live edit", {
            timeout: 60_000,
          });
          return performance.now() - smallEditStart;
        })(),
      ]);
    await expect(
      notesOf(peerLab)
        .getByRole("status")
        .filter({ hasText: "Changed elsewhere" }),
    ).toBeVisible();
    await expect(
      notesOf(controlLab)
        .getByRole("status")
        .filter({ hasText: "Changed elsewhere" }),
    ).toBeVisible();
    await expect(ownerLab.getByText(/synced/i)).toHaveCount(0);
    await delay(250);
    const smallEditWs = readAllWs();

    // Member → Owner & Control live edit.
    await peerNote().fill("v3 edit from bob");
    const memberEditStart = performance.now();
    await notesOf(peerLab)
      .getByRole("button", { name: "Save note 1", exact: true })
      .click();
    const [memberToOwnerMs, memberToControlMs] = await Promise.all([
      (async () => {
        await expect(ownerNote()).toHaveValue("v3 edit from bob", {
          timeout: 60_000,
        });
        return performance.now() - memberEditStart;
      })(),
      (async () => {
        await expect(controlNote()).toHaveValue("v3 edit from bob", {
          timeout: 60_000,
        });
        return performance.now() - memberEditStart;
      })(),
    ]);

    // 6. Measure a 5-edit burst (Owner → Bob & Carol).
    resetAllWs();
    const burstStart = performance.now();
    for (let i = 1; i <= 5; i++) {
      await ownerNote().fill(`v4 burst edit ${i} of 5`);
      const save = notesOf(ownerLab).getByRole("button", {
        name: "Save note 1",
        exact: true,
      });
      await save.click();
      await expect(save).toBeDisabled({ timeout: 30_000 });
    }
    await Promise.all([
      expect(peerNote()).toHaveValue("v4 burst edit 5 of 5", {
        timeout: 60_000,
      }),
      expect(controlNote()).toHaveValue("v4 burst edit 5 of 5", {
        timeout: 60_000,
      }),
    ]);
    const burst5AllVisibleMs = performance.now() - burstStart;
    await delay(250);
    const burst5Ws = readAllWs();

    // 7. Sample idle renderer CPU (5 s, zero driver input) and memory across the live session.
    const [ownerIdle, peerIdle] = await Promise.all([
      sampleRendererIdle(owner.cdp, "owner-drawer-open-idle"),
      sampleRendererIdle(peer.cdp, "member-drawer-open-idle"),
    ]);
    const [ownerMemory, peerMemory, controlMemory] = await Promise.all([
      owner.snapshotMemory(ownerLab),
      peer.snapshotMemory(peerLab),
      control.snapshotMemory(controlLab),
    ]);

    // 8. Reload survival and automatic realm redial (both Owner and Bob reload without any
    //    operator peer bridge or re-granting).
    const reloadStart = performance.now();
    await Promise.all([owner.page.reload(), peer.page.reload()]);
    [ownerLab, peerLab] = await Promise.all([
      openDrawers(owner.page),
      openDrawers(peer.page),
    ]);
    const reloadReadyMs = performance.now() - reloadStart;

    await ownerLab
      .getByRole("button", { name: `Open ${sharedId}`, exact: true })
      .click();
    await peerLab
      .getByRole("button", { name: `Open ${sharedId}`, exact: true })
      .click();
    await expect(ownerNote()).toHaveValue("v4 burst edit 5 of 5", {
      timeout: 30_000,
    });
    await expect(peerNote()).toHaveValue("v4 burst edit 5 of 5", {
      timeout: 30_000,
    });

    await ownerNote().fill("v5 synced after reload");
    const postReloadEditStart = performance.now();
    await notesOf(ownerLab)
      .getByRole("button", { name: "Save note 1", exact: true })
      .click();
    const [postReloadPeerMs, postReloadControlMs] = await Promise.all([
      (async () => {
        await expect(peerNote()).toHaveValue("v5 synced after reload", {
          timeout: 60_000,
        });
        return performance.now() - postReloadEditStart;
      })(),
      (async () => {
        await expect(controlNote()).toHaveValue("v5 synced after reload", {
          timeout: 60_000,
        });
        return performance.now() - postReloadEditStart;
      })(),
    ]);

    // 9. Revocation: Owner removes Bob, Bob sees `Access ended` (`readonly` local copy retained),
    //    Owner writes a new secret edit, Carol (online positive control) receives it, and Bob
    //    does NOT receive it.
    const removeBob = ownerLab.getByRole("button", {
      name: "Remove Bob",
      exact: true,
    });
    await expect(removeBob).toBeVisible({ timeout: 30_000 });
    await removeBob.click();
    await expect(
      ownerLab.getByRole("status").filter({ hasText: "Removed" }),
    ).toBeVisible({ timeout: 30_000 });

    const lapsedAlert = peerLab
      .getByRole("alert")
      .filter({ hasText: "Access ended" });
    await refreshUntilVisible(peerLab, lapsedAlert);
    await expect(peerNote()).not.toBeEditable();
    await expect(peerNote()).toHaveValue("v5 synced after reload");

    await ownerNote().fill("v6 post-revocation secret for carol only");
    const postRevokeStart = performance.now();
    await notesOf(ownerLab)
      .getByRole("button", { name: "Save note 1", exact: true })
      .click();
    await expect(controlNote()).toHaveValue(
      "v6 post-revocation secret for carol only",
      { timeout: 60_000 },
    );
    const postRevokeControlVisibleMs = performance.now() - postRevokeStart;

    // Give any stray relay frames time after Carol already rendered the edit, then refresh Bob.
    await delay(1_000);
    await refreshDrawersOnce(peerLab);
    await expect(lapsedAlert).toBeVisible();
    await expect(peerNote()).toHaveValue("v5 synced after reload");
    await expect(peerLab.getByText(/v6 post-revocation secret/)).toHaveCount(0);

    // Bob can dismiss the lapsed drawer from his device, and it stays gone.
    await peerLab.getByRole("button", { name: "Back", exact: true }).click();
    const dismissOnBob = peerLab.getByRole("button", {
      name: `Remove ${sharedId} from this device`,
      exact: true,
    });
    await expect(dismissOnBob).toBeVisible({ timeout: 30_000 });
    await dismissOnBob.click();
    await expect(
      peerLab
        .getByRole("status")
        .filter({ hasText: "Removed from this device" }),
    ).toBeVisible({ timeout: 30_000 });
    await expect(
      peerLab.getByRole("button", { name: `Open ${sharedId}`, exact: true }),
    ).toHaveCount(0, { timeout: 30_000 });

    await Promise.all([
      assertNoBearerLeak(owner.page),
      assertNoBearerLeak(peer.page),
      assertNoBearerLeak(control.page),
    ]);
    expect(owner.failures).toEqual([]);
    expect(peer.failures).toEqual([]);
    expect(control.failures).toEqual([]);

    if (process.env.DRAWER_BENCH_OUT) {
      const guestSizes = await servedGuestSizes(owner.page);
      const report = {
        benchmark: "daytxt-web/drawer-mvp-three-origin/v1",
        run: {
          date: new Date().toISOString(),
          chromium: browser.version(),
          platform: platform(),
          arch: arch(),
          cpu: cpus()[0]?.model ?? "unknown",
          logicalCpus: cpus().length,
          loadavg: loadavg(),
          origins: [owner.origin, peer.origin, control.origin],
        },
        measured: {
          coldBootAndGrantMs: {
            owner: Math.round(bootedOwner.bootMs),
            revokedPeer: Math.round(bootedPeer.bootMs),
            onlineControl: Math.round(bootedControl.bootMs),
          },
          latencyMs: {
            smallEditOwnerLocalSave: Math.round(smallOwnerSavedMs),
            smallEditOwnerToPeerVisible: Math.round(smallPeerVisibleMs),
            smallEditOwnerToControlVisible: Math.round(smallControlVisibleMs),
            memberEditPeerToOwnerVisible: Math.round(memberToOwnerMs),
            memberEditPeerToControlVisible: Math.round(memberToControlMs),
            burst5OwnerToBothPeersVisible: Math.round(burst5AllVisibleMs),
            reloadOwnerAndPeerReady: Math.round(reloadReadyMs),
            postReloadEditToPeerVisible: Math.round(postReloadPeerMs),
            postReloadEditToControlVisible: Math.round(postReloadControlMs),
            postRevokeEditToControlVisible: Math.round(
              postRevokeControlVisibleMs,
            ),
          },
          relayWebSocketBytes: {
            smallEdit: smallEditWs,
            burst5Edits: burst5Ws,
          },
          idle5s: {
            owner: ownerIdle,
            member: peerIdle,
          },
          memoryAndDom: {
            owner: ownerMemory,
            revokedPeerBeforeReload: peerMemory,
            onlineControl: controlMemory,
          },
          guestSizes,
        },
      };
      await writeFile(
        process.env.DRAWER_BENCH_OUT,
        `${JSON.stringify(report, null, 2)}\n`,
      );
    }
  } catch (error) {
    // The first rejected visibility assertion alone cannot tell a stalled writer
    // from one lagging member. Capture all three at failure, before teardown.
    // Never attach a DOM dump, console messages, note text or invite links.
    const observations = await Promise.allSettled(
      [owner, peer, control].map(async (actor) => {
        if (!actor) return null;
        const { page } = actor;
        const note = page.getByRole("textbox", { name: "Note 1", exact: true });
        return {
          actor: actor.name,
          traffic: actor.readWs(),
          errors: actor.failures.length,
          node: await page.locator("html").getAttribute("data-daytxt-node"),
          version: await note.evaluateAll((fields) =>
            fields.map(
              (field) =>
                /^v[1-6]\b/.exec((field as HTMLTextAreaElement).value)?.[0] ??
                "other",
            ),
          ),
          saved: await page
            .getByText("Saved on this device", { exact: true })
            .count(),
          stale: await page
            .getByText("Not following changes", { exact: true })
            .count(),
          alerts: await page.getByRole("alert").count(),
        };
      }),
    );
    console.error(
      "Drawer state at failure:",
      JSON.stringify(
        observations.map((o) =>
          o.status === "fulfilled" ? o.value : "unavailable",
        ),
      ),
    );
    throw error;
  } finally {
    await Promise.all([owner?.close(), peer?.close(), control?.close()]);
    await Promise.all([peerServer.close(), controlServer.close()]);
  }
});
