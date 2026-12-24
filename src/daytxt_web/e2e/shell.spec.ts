import { expect, test } from "@playwright/test";
import { watchFailures } from "./shell";

// The shell's navigation in a real browser (ADR 032): home lists Settings, Settings lists its
// sections, a section is the details, and back unwinds the stack on a phone-width window, where
// the details come over the list, as on a desktop one, where they sit beside it. The browser's
// own back button is the platform back gesture.
test("home, Settings and a section unwind with back at a compact and a wide width", async ({
  page,
}) => {
  const failures = watchFailures(page);

  const sample = page.getByRole("button", {
    name: "Open Sample micro settings",
  });
  const flag = page.getByRole("button", {
    name: "Disable sample configuration flag",
  });
  const home = page.getByRole("region", { name: "Home" });

  // Compact: one pane at a time.
  await page.setViewportSize({ width: 420, height: 800 });
  await page.goto("/");
  await expect(home).toBeVisible({ timeout: 60_000 });
  // The shell is the whole frame: no heading above it, and home spans the window edge to edge.
  await expect(page.getByRole("heading", { level: 1 })).toHaveCount(0);
  expect(await home.boundingBox()).toMatchObject({
    x: 0,
    y: 0,
    width: 420,
    height: 800,
  });
  await page
    .getByRole("button", { name: "Open Settings", exact: true })
    .click();
  await expect(home).toBeHidden();
  const originalRow = await sample.evaluateHandle((row) => row);
  await sample.click();
  await expect(flag).toBeVisible();
  await expect(sample).toBeHidden();
  // Chromium can hide the pane before it blurs the clicked row. Check focus
  // loss on the original node, then try to focus it again while still covered.
  await expect
    .poll(() => originalRow.evaluate((row) => row.matches(":focus")))
    .toBe(false);
  expect(await originalRow.evaluate((row) => row.isConnected)).toBe(true);
  expect(
    await originalRow.evaluate((row) => {
      row.focus();
      return row.matches(":focus");
    }),
  ).toBe(false);
  await page.getByRole("button", { name: "Back", exact: true }).click();
  await expect(flag).toBeHidden();
  await expect(sample).toBeVisible();
  expect(
    await sample.evaluate((row, before) => row === before, originalRow),
  ).toBe(true);
  await originalRow.dispose();
  // The row that was open is the list's current one only while its details are.
  await expect(sample).not.toHaveAttribute("aria-current", "true");

  // The browser's back button is the platform back: it returns to home.
  await page.goBack();
  await expect(home).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Open sidebar" }),
  ).toBeVisible();

  // The sidebar is the left drawer: dismissed by its scrim, and a destination closes it.
  await page.getByRole("button", { name: "Open sidebar" }).click();
  const drawer = page.getByRole("dialog", { name: "Sidebar" });
  await expect(drawer).toBeVisible();
  // The panel slides in from the leading edge (`animate-slide-in-leading`), so it is measured once
  // the slide has settled, not at its starting offset.
  await expect
    .poll(() => drawer.boundingBox())
    .toMatchObject({ x: 0, y: 0, height: 800 });
  // The scrim is what the drawer leaves uncovered at the right of the frame.
  await page
    .getByRole("button", { name: "Dismiss Sidebar" })
    .click({ position: { x: 390, y: 300 } });
  await expect(drawer).toBeHidden();
  await page.getByRole("button", { name: "Open sidebar" }).click();
  await drawer.getByRole("button", { name: "Show Settings" }).click();
  await expect(drawer).toBeHidden();
  await expect(sample).toBeVisible();
  await page.goBack();
  await expect(home).toBeVisible();

  // Wide: the sidebar and the list sit beside the details.
  await page.setViewportSize({ width: 1280, height: 800 });
  const sidebar = page.getByRole("navigation", { name: "Sidebar" });
  await expect(sidebar).toBeVisible();
  await page
    .getByRole("button", { name: "Open Settings", exact: true })
    .click();
  await sample.click();
  await expect(flag).toBeVisible();
  await expect(sample).toBeVisible();
  // The open row is marked in the list.
  await expect(sample).toHaveAttribute("aria-current", "true");
  await page.getByRole("button", { name: "Back", exact: true }).click();
  await expect(flag).toBeHidden();
  await expect(sample).toBeVisible();

  // The sidebar hides, the nav button then offers it back.
  await page.getByRole("button", { name: "Hide sidebar" }).click();
  await expect(sidebar).toBeHidden();
  await page.getByRole("button", { name: "Open sidebar" }).click();
  await expect(sidebar).toBeVisible();

  await page.getByRole("button", { name: "Show Home" }).click();
  await expect(home).toBeVisible();
  expect(failures).toEqual([]);
});

// A panel whose micro has no presentation (packages are admitted disabled, so the layout is one
// on a fresh install) shows a placeholder, and the micro that would place the navigation rack
// is the one that is absent. The shell supplies the button then, or a compact window is a dead
// end that only the platform back leaves. Found by the Bombadil exploration (`bombadil/shell.ts`).
test("a panel that is unavailable still offers the way back or the sidebar", async ({
  page,
}) => {
  const failures = watchFailures(page);
  const unavailable = page.getByRole("alert");

  await page.setViewportSize({ width: 420, height: 800 });
  await page.goto("/");
  await expect(page.getByRole("button", { name: "Open Layout" })).toBeVisible({
    timeout: 60_000,
  });
  await page.getByRole("button", { name: "Open Layout" }).click();
  await expect(unavailable).toContainText("Section unavailable");
  await page.getByRole("button", { name: "Back", exact: true }).click();
  await expect(page.getByRole("region", { name: "Home" })).toBeVisible();

  // Wide with the sidebar hidden is the same dead end one step later.
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.getByRole("button", { name: "Hide sidebar" }).click();
  await page.getByRole("button", { name: "Open Layout" }).click();
  await expect(unavailable).toContainText("Section unavailable");
  await page.getByRole("button", { name: "Open sidebar" }).click();
  await expect(page.getByRole("navigation", { name: "Sidebar" })).toBeVisible();
  expect(failures).toEqual([]);
});

// The drawers of the page's own node (`dayframe.cabinet`): a drawer is made, a note written into it
// on a phone-width window, and the same note is read beside its drawer's list on a wide one and
// again after a reload. What the note says is its source, never markup of the shell's.
test("a note is written in a drawer, kept, and read again beside the drawer's list", async ({
  page,
}) => {
  test.slow();
  const failures = watchFailures(page);
  const connected = page.locator("html[data-daytxt-node='connected']");
  const text = "# Written here\n\n<img src=x onerror=alert(1)>";
  const source = page.getByText("# Written here");

  await page.setViewportSize({ width: 420, height: 800 });
  await page.goto("/");
  await expect(connected).toHaveCount(1, { timeout: 120_000 });
  await page.getByRole("button", { name: "Open Cabinet", exact: true }).click();
  await page.getByRole("button", { name: "New drawer", exact: true }).click();

  // The new drawer's page opens over the list once the node has made it.
  await page
    .getByRole("button", { name: "New note", exact: true })
    .click({ timeout: 60_000 });
  const field = page.getByRole("textbox", { name: "Note text" });
  await field.fill(text);

  // Growing the window mounts the page anew beside the list; what was typed is still there.
  await page.setViewportSize({ width: 1280, height: 800 });
  await expect(field).toHaveValue(text);
  await page.setViewportSize({ width: 420, height: 800 });
  await expect(field).toHaveValue(text);

  await page.getByRole("button", { name: "Save", exact: true }).click();
  await expect(source).toHaveText(text, { timeout: 30_000 });
  await expect(page.locator("img[src='x']")).toHaveCount(0);

  // The context comes over the page. Back dismisses it, and only then leaves the page.
  await page.getByRole("button", { name: "Show context", exact: true }).click();
  const context = page.getByRole("dialog", { name: "Context" });
  await expect(context.getByText("org.example.note/main")).toBeVisible();
  await page.goBack();
  await expect(context).toBeHidden();
  await expect(source).toBeVisible();
  await page.goBack();
  await expect(source).toBeHidden();
  // The page under it is as it was: the press of Back is not also a press of what it uncovers.
  await expect(page.getByRole("tab", { name: "Notes" })).toHaveAttribute(
    "aria-selected",
    "true",
  );
  const note = page.getByRole("button", { name: /^Open note .* · main$/ });
  await expect(note).toHaveCount(1, { timeout: 30_000 });

  // The drawer and its note are the node's: a new page finds both.
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.reload();
  await expect(connected).toHaveCount(1, { timeout: 120_000 });
  await page.getByRole("button", { name: "Show Cabinet", exact: true }).click();
  await page
    .getByRole("button", { name: /^Open Drawer / })
    .click({ timeout: 30_000 });
  await note.click({ timeout: 30_000 });
  await expect(source).toHaveText(text, { timeout: 30_000 });
  // Beside the page the list is of the drawer's notes now, with the open one marked.
  await expect(note).toHaveAttribute("aria-current", "true");
  expect(failures).toEqual([]);
});
