import { expect, test } from "@playwright/test";
import { watchFailures } from "./shell";

test("the Lab's virtualized diff uses a measured, privately styled binding", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?enable=all");
  await page
    .getByRole("button", { name: "Show Layout" })
    .click({ timeout: 60_000 });
  await page.getByRole("button", { name: "Show Lab panel" }).click();
  const lab = page.getByRole("region", { name: "Lab panel", exact: true });
  const open = lab.getByRole("button", { name: "Open Large diff" });
  await open.click({ timeout: 60_000 });
  const row = lab.locator("[data-line]").first();
  await expect(row).toBeVisible({ timeout: 30_000 });
  const binding = await row.evaluate((line) => {
    const root = line.getRootNode() as ShadowRoot;
    const host = root.host;
    const parent = host.getRootNode() as ShadowRoot;
    const [, theme, own] = root.adoptedStyleSheets;
    return {
      name: host.localName,
      height: host.getBoundingClientRect().height,
      shared: theme === parent.adoptedStyleSheets[1],
      private: own !== parent.adoptedStyleSheets[2] && own.cssRules.length > 0,
      inlineStyles: root.querySelectorAll("style").length,
    };
  });
  expect(binding.name).toMatch(/^ct-diffs-container-[0-9a-f]{8}$/);
  expect(binding.height).toBeGreaterThan(0);
  expect(binding).toMatchObject({
    shared: true,
    private: true,
    inlineStyles: 0,
  });
  await expect(
    page.locator("[data-dioxus-shadow], [data-dioxus-shadow-sheet]"),
  ).toHaveCount(0);
  // A first paint alone doesn't exercise delivery of the visibility and scroll
  // events that advance the guest's window through the 3,000-line fixture.
  const last = lab.locator("[data-line]").filter({ hasText: "handler_499" });
  await expect(last).toHaveCount(0);
  await lab.locator(binding.name).evaluate((host) => {
    const scroller = host.closest('[tabindex="0"]');
    if (!scroller) throw new Error("missing keyboard-accessible diff scroller");
    scroller.scrollTop = scroller.scrollHeight;
  });
  await expect(last.first()).toBeVisible();
  await lab.getByRole("button", { name: "Back", exact: true }).click();
  await expect(open).toBeVisible();
  await expect(page.locator(binding.name)).toHaveCount(0);
  expect(failures).toEqual([]);
});

test("the shell and theme lab share one live theme but not the guest draft", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?enable=all#/tool/org.example.dayframe.themelab.editor.v1");
  const editor = page.locator("#theme-css");
  await expect(editor).toBeVisible({ timeout: 60_000 });
  const shell = page.locator(".ct-shell");
  const mounts = page.locator("[data-ct-mount]");
  const tags = await mounts.evaluateAll((hosts) => {
    const theme = hosts[0]?.shadowRoot?.adoptedStyleSheets[1];
    const own = new Set<CSSStyleSheet>();
    return hosts.map((host) => {
      if (!host.shadowRoot) throw new Error(`missing root: ${host.localName}`);
      const [kit, shared, local] = host.shadowRoot.adoptedStyleSheets;
      const scope = host.getRootNode() as Document | ShadowRoot;
      const registry =
        (scope as { customElementRegistry?: CustomElementRegistry })
          .customElementRegistry ?? customElements;
      if (registry.get(host.localName) !== host.constructor)
        throw new Error(`unregistered mount: ${host.localName}`);
      if (!kit || !shared || !local || shared !== theme || own.has(local))
        throw new Error(`incorrect sheet ownership: ${host.localName}`);
      own.add(local);
      return host.localName;
    });
  });
  expect(tags.length).toBeGreaterThanOrEqual(2);
  for (const tag of tags) expect(tag).toMatch(/^ct-[a-z0-9-]+-[0-9a-f]{8}$/);
  await expect(page.locator("ct-style[data-ct-user-sheet]")).toHaveCount(1);
  await expect(page.locator("[data-dioxus-shadow]")).toHaveCount(0);

  const original = await editor.elementHandle();
  const apply = page.getByRole("button", {
    name: "Apply this theme to the app",
  });
  const preview = page.getByLabel("Preview the draft here");
  // Separate properties: inheritance from the frame is not evidence that the
  // guest adopted the theme. Disable the draft while checking the applied CSS.
  const css = (value: string) =>
    `.ct-shell { --frame-probe: ${value}; } #theme-css { --lab-probe: ${value}; }`;
  await preview.uncheck();
  await editor.fill(css("applied"));
  await apply.click();
  await expect(shell).toHaveCSS("--frame-probe", "applied");
  await expect(editor).toHaveCSS("--lab-probe", "applied");
  // The checkbox is a guest `change`, which a shadow root hides from the document: only the
  // mount's own root hears it. With the preview off the lab shows the applied theme, not the draft.
  await editor.fill(css("draft"));
  await expect(editor).toHaveCSS("--lab-probe", "applied");
  await preview.check();
  await expect(editor).toHaveCSS("--lab-probe", "draft");
  await expect(shell).toHaveCSS("--frame-probe", "applied");
  await editor.fill("");
  await apply.click();
  await expect(shell).toHaveCSS("--frame-probe", "");
  await expect(editor).toHaveCSS("--lab-probe", "");
  expect(await original.evaluate((node) => node.isConnected)).toBe(true);
  expect(failures).toEqual([]);
});
