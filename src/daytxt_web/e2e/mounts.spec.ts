import { expect, test } from "@playwright/test";
import { watchFailures } from "./shell";

test("the shell and theme lab share one live theme but not the guest draft", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?enable=all&open=dayframe.theme-lab");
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
  const apply = page.getByRole("button", { name: "Apply theme" });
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
