import { expect, test } from "@playwright/test";
import { watchFailures } from "./shell";

test("the opening page paints and the node downloads before the shell arrives", async ({
  page,
  context,
}) => {
  const failures = watchFailures(page);
  const urls: string[] = [];
  context.on("request", (request) =>
    urls.push(new URL(request.url()).pathname),
  );
  let release!: () => void;
  const blocked = new Promise<void>((resume) => {
    release = resume;
  });
  await context.route("**/daytxt_web_bg.wasm", async (route) => {
    await blocked;
    await route.continue();
  });
  await page.goto("/", { waitUntil: "commit" });
  const opening = page.locator("#opening");
  try {
    await expect(
      opening.getByRole("heading", { name: "daytxt" }),
    ).toBeVisible();
    await expect(opening.getByRole("status")).toContainText("Downloading");
    await expect.poll(() => urls).toContain("/big_node_web_bg.wasm");
    await expect
      .poll(() =>
        opening
          .locator("progress")
          .evaluate((bar: HTMLProgressElement) => bar.position),
      )
      .toBeGreaterThan(0);
  } finally {
    release();
  }
  await expect(page.locator("html")).toHaveAttribute(
    "data-daytxt-node",
    "connected",
    { timeout: 60_000 },
  );
  await expect(opening).toHaveCount(0);
  for (const name of ["daytxt_web", "big_node_web"]) {
    expect(urls.filter((url) => url === `/${name}_bg.wasm`)).toHaveLength(1);
  }
  expect(failures).toEqual([]);
});

test("a failed shell download offers a retry at the same address", async ({
  page,
}) => {
  await page.route("**/daytxt_web_bg.wasm", (route) => route.abort(), {
    times: 1,
  });
  await page.goto("/#/tool/org.example.dayframe.themes.open.v1");
  await expect(page.getByRole("alert")).toBeVisible();
  await page.getByRole("button", { name: "Try again" }).click();
  await expect(page.getByRole("article", { name: "Default" })).toBeVisible({
    timeout: 60_000,
  });
  await expect(page.locator("#opening")).toHaveCount(0);
});
