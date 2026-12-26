import { expect, test } from "@playwright/test";

// Link readers see the public app, never the invitation or a reader's current drawer.
test.use({ javaScriptEnabled: false });

test("daytxt identifies itself without booting the node", async ({
  page,
  request,
}) => {
  await page.goto("/");
  const head = page.locator("head");
  const publicHead = await head.innerHTML();
  await page.goto("/invite-unstable#private-invitation");
  expect(await head.innerHTML()).toBe(publicHead);
  await expect(page).toHaveTitle("daytxt");
  await expect(head.locator('meta[name="description"]')).toHaveAttribute(
    "content",
    /\S/,
  );
  await expect(head.locator('meta[property="og:url"]')).toHaveAttribute(
    "content",
    "https://daytxt.fabricacorp.com/",
  );
  const image = await head
    .locator('meta[property="og:image"]')
    .getAttribute("content");
  expect(new URL(image!).origin).toBe("https://daytxt.fabricacorp.com");
  const get = async (url: string) => {
    const response = await request.get(url);
    expect(response.status(), url).toBe(200);
    return response;
  };
  const link = (rel: string) =>
    head.locator(`link[rel="${rel}"]`).getAttribute("href");
  const manifest = await (await get((await link("manifest"))!)).json();
  expect(manifest).toMatchObject({
    name: "daytxt",
    start_url: "/",
    display: "standalone",
  });
  expect(manifest.icons.map((icon: { sizes: string }) => icon.sizes)).toEqual(
    expect.arrayContaining(["192x192", "512x512"]),
  );
  for (const { src, sizes } of [
    ...manifest.icons,
    { src: await link("apple-touch-icon"), sizes: "180x180" },
    { src: new URL(image!).pathname, sizes: "1200x630" },
  ]) {
    const png = await get(src);
    expect(png.headers()["content-type"]).toBe("image/png");
    const bytes = await png.body();
    expect(`${bytes.readUInt32BE(16)}x${bytes.readUInt32BE(20)}`, src).toBe(
      sizes,
    );
  }
  await get((await link("icon"))!);
});
