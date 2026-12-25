import { expect, test } from "@playwright/test";
import { watchFailures } from "./shell";

test("a page stylesheet follows kit state and declared parts through real nested mounts", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?enable=all");
  await page
    .getByRole("button", { name: "Show Layout" })
    .click({ timeout: 60_000 });
  const show = page.getByRole("button", { name: "Show Lab panel" });
  await show.waitFor();
  // Adopt at the document ONLY: unlike <style>, this sheet is not in document.styleSheets,
  // which the interpreter copies into the shared host layer. No root receives these rules.
  const rootTag = await show.evaluate((button) => {
    let node: Element = button;
    while (node.getRootNode() instanceof ShadowRoot)
      node = (node.getRootNode() as ShadowRoot).host;
    if (!node.hasAttribute("data-ct-mount"))
      throw new Error("expected a mounted shell");
    const root = node.localName;
    const outside = new CSSStyleSheet();
    outside.replaceSync(`
      ${root}::part(button state-off) { outline-offset: 17px; }
      ${root}::part(button state-on) { outline-offset: 19px; }
      ${root}::part(view-lab-experiment) { outline-offset: 23px; }
      ${root}::part(lab-experiments), ${root}::part(view-lab-experiments) { outline-offset: 29px; }
    `);
    document.adoptedStyleSheets = [...document.adoptedStyleSheets, outside];
    return root;
  });
  // The sample's flag is a kit toggle in its own mount, inside the layout's, inside the
  // shell's. Its name may say the state too, so it is found by what it is about.
  await page.getByRole("button", { name: "Show Sample micro panel" }).click();
  const flag = page
    .getByRole("region", { name: "Sample micro panel" })
    .getByRole("button", { name: /sample configuration flag/i });
  await expect(flag).toHaveAttribute("aria-pressed", "true");
  await expect(flag).toHaveCSS("outline-offset", "19px");
  await flag.click();
  await expect(flag).toHaveAttribute("aria-pressed", "false");
  await expect(flag).toHaveCSS("outline-offset", "17px");
  await flag.click();
  await expect(flag).toHaveCSS("outline-offset", "19px");
  await show.click();
  const hide = page.getByRole("button", { name: "Hide Lab panel" });
  const experiment = page.getByRole("button", { name: "Open Large diff" });
  await expect(experiment).toHaveCSS("outline-offset", "23px");
  const list = page.getByRole("list", { name: "Experiments" });
  await expect(list).toHaveAttribute("part", "lab-experiments");
  await expect(list).not.toHaveCSS("outline-offset", "29px");
  // The layout forwards the Lab's alias without prefixing it a second time. Unmounting
  // the Lab retires that mapping; it is not a process-wide list of all installed micros.
  const layoutTag = await hide.evaluate(
    (button) => (button.getRootNode() as ShadowRoot).host.localName,
  );
  expect(layoutTag).not.toBe(rootTag);
  const layout = page.locator(layoutTag);
  await expect(layout).toHaveAttribute(
    "exportparts",
    /(?:^|,)view-lab-experiment(?:,|$)/,
  );
  await hide.click();
  await expect(experiment).toHaveCount(0);
  await expect(layout).not.toHaveAttribute(
    "exportparts",
    /(?:^|,)view-lab-experiment(?:,|$)/,
  );
  // Only the unmounted micro's names went: the sample's toggle is still reached.
  await expect(flag).toHaveCSS("outline-offset", "19px");
  expect(failures).toEqual([]);
});
