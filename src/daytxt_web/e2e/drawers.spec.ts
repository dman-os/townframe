import { expect, type Locator, type Page, test } from "@playwright/test";
import { watchFailures } from "./shell";

/// Shows the Lab's drawer experiment. The Lab on screen is the node's cartridge (the shell
/// installs its bundled package on the node), so what it lists is what the node answers it.
async function openDrawers(page: Page): Promise<Locator> {
  await page
    .getByRole("button", { name: "Show Layout", exact: true })
    .click({ timeout: 60_000 });
  const panels = page.getByRole("toolbar", { name: "Panels", exact: true });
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
  const open = lab.getByRole("button", { name: "Open Drawers", exact: true });
  if (await open.isVisible()) {
    await open.click({ timeout: 60_000 });
  }
  await expect(
    lab.getByRole("heading", { name: "Drawers", exact: true }),
  ).toBeVisible();
  return lab;
}

/// The operator's consent, in Settings: everything the Lab declares as a whole. This is the
/// shell's own panel over the operator port, never a guest's.
async function grantLabEverything(page: Page) {
  await page
    .getByRole("button", { name: "Show Settings", exact: true })
    .click({ timeout: 60_000 });
  await page.getByRole("button", { name: "Open Node access settings" }).click();
  const access = page.getByRole("region", {
    name: "Node access of dayframe.lab",
    exact: true,
  });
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
  await expect(drawers.getByText("This device's own drawer.")).toBeVisible();
  await expect(lab.getByRole("alert")).toHaveCount(0);

  await lab.getByRole("button", { name: "New drawer", exact: true }).click();
  // A success is a status, not an alert.
  await expect(
    lab.getByRole("status").filter({ hasText: "Drawer created" }),
  ).toBeVisible();
  const created = drawers
    .getByRole("listitem")
    .filter({ hasText: "Standing: Owner" })
    .filter({ hasNotText: "This device's own drawer." });
  await expect(created).toHaveCount(1);
  await created.getByRole("button", { name: /^Open / }).click();

  const notes = lab.getByRole("region", { name: "Notes", exact: true });
  await expect(notes.getByText("No notes in this drawer.")).toBeVisible();
  await lab.getByRole("button", { name: "New note", exact: true }).click();
  const note = notes.getByRole("textbox", { name: "Note 1", exact: true });
  await expect(note).toBeVisible();
  const save = notes.getByRole("button", { name: "Save note 1", exact: true });
  // Nothing to save until the text differs from what the node holds.
  await expect(save).toBeDisabled();
  await note.fill("first note of the drawer");
  await save.click();
  await expect(
    notes.getByRole("status").filter({ hasText: "Saved on this device" }),
  ).toBeVisible();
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
  await expect(link).toHaveValue(/\S/);

  // The drawer and its note are the node's, not this panel's: leaving and coming back reads
  // them again.
  await lab.getByRole("button", { name: "Back", exact: true }).click();
  await created.getByRole("button", { name: /^Open / }).click();
  await expect(
    notes.getByRole("textbox", { name: "Note 1", exact: true }),
  ).toHaveValue("first note of the drawer");

  // Neither the URL nor any DOM tree (including guest shadow roots) carries a bearer or
  // capability parameter.
  const leaked = await page.evaluate(() => {
    const bearer =
      /Bearer\s+[0-9a-f-]+|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.[0-9a-f]{8}-[0-9a-f]{4}-|capability=/i;
    const hits: string[] = [];
    if (bearer.test(location.href)) hits.push(`url: ${location.href}`);
    const walk = (root: Document | ShadowRoot | Element) => {
      if (root instanceof Element && bearer.test(root.outerHTML)) {
        hits.push(`dom: ${root.tagName}`);
        return;
      }
      for (const element of root.querySelectorAll("*")) {
        if (element.shadowRoot) walk(element.shadowRoot);
      }
    };
    walk(document);
    return hits;
  });
  expect(leaked).toEqual([]);
  expect(failures).toEqual([]);
});
