import { expect, test } from "@playwright/test";
import { watchFailures } from "./shell";

const settings = "#/tool/org.example.dayframe.settings.open.v1";

test("Node settings stay private and a link cannot configure hosting", async ({
  page,
}) => {
  test.slow();
  const failures = watchFailures(page);
  const worker = await (await page.request.get("/node-worker.js")).text();
  expect(worker).not.toContain('searchParams.get("mother")');
  expect(worker).toContain("const defaultMother = undefined;");
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`/?mother=untrusted${settings}`);
  const row = page.getByRole("button", {
    name: "Open Node settings",
    exact: true,
  });
  await row.click({ timeout: 60_000 });
  const panel = page.getByRole("region", { name: "This node" });
  await expect(panel).toContainText("Persistent");
  await expect(panel).toContainText("No default mother");
  await expect(panel).toContainText("Iroh");
  await expect(panel).not.toContainText(
    /endpoint[a-z0-9]+~|untrusted|capability=/i,
  );
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  expect(new URL(page.url()).hash).toBe(settings);
  await page.goBack();
  await expect(panel).toHaveCount(0);
  await expect(row).toBeVisible();
  expect(failures).toEqual([]);
});

test("Node inherits the selected theme and describes an offline build", async ({
  page,
}) => {
  test.slow();
  const failures = watchFailures(page);
  await page
    .context()
    .route("**/fixture.json", (route) => route.fulfill({ json: {} }));
  await page.goto("/#/tool/org.example.dayframe.themes.open.v1");
  const shell = page.locator(".ct-shell");
  const apply = page.getByRole("button", { name: "Apply Sheets", exact: true });
  await apply.waitFor({ timeout: 60_000 });
  const canvas = () =>
    shell.evaluate((el) =>
      getComputedStyle(el).getPropertyValue("--ct-color-canvas").trim(),
    );
  const plain = await canvas();
  await apply.click();
  await expect.poll(canvas).not.toBe(plain);
  const sheets = await canvas();
  await page
    .getByRole("button", { name: "Show Settings", exact: true })
    .click();
  await page
    .getByRole("button", { name: "Open Node settings", exact: true })
    .click();
  const panel = page.getByRole("region", { name: "This node" });
  await expect(panel).toContainText("No network configured");
  await expect(panel).toHaveCSS("--ct-color-canvas", sheets);
  expect(failures).toEqual([]);
});
