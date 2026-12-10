import { expect, test } from "@playwright/test";
import { watchFailures } from "./shell";

// wcmp's wasi:http client refuses the actual request. A transport refusal is not a
// successful list of zero drawers, nor evidence about which drawer grants exist.
test("the Lab drawer browser reports the guest transport refusal and can be reopened", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?enable=all&open=dayframe.layout");
  await page
    .getByRole("button", { name: "Show Lab panel", exact: true })
    .click({ timeout: 60_000 });
  const lab = page.getByRole("region", { name: "Lab panel", exact: true });
  const open = lab.getByRole("button", {
    name: "Open Drawers",
    exact: true,
  });
  await open.click({ timeout: 60_000 });
  await expect(
    lab.getByRole("heading", { name: "Drawers", exact: true }),
  ).toBeVisible();
  const refusal = lab.getByRole("alert");
  await expect(refusal).toContainText(
    "This host cannot connect Lab to a node.",
  );
  // A second match on the same alert could pass before the refresh even started.
  const firstRefusal = await refusal.evaluateHandle((element) => element);
  await lab
    .getByRole("button", { name: "Refresh drawers", exact: true })
    .click();
  await expect
    .poll(() => firstRefusal.evaluate((element) => element.isConnected))
    .toBe(false);
  await expect(refusal).toContainText(
    "This host cannot connect Lab to a node.",
  );
  await firstRefusal.dispose();
  await expect(
    lab.getByText("No drawers in this scope.", { exact: true }),
  ).toHaveCount(0);
  await lab.getByRole("button", { name: "Back", exact: true }).click();
  await open.click();
  await expect(refusal).toContainText(
    "This host cannot connect Lab to a node.",
  );
  expect(failures).toEqual([]);
});
