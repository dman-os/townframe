import { type Browser, expect, type Page, test } from "@playwright/test";

// The browser hive's storage, driven through the page's own controls and read from what it
// shows. A Rust panic surfaces as a page error, so any page or console error fails the test.
const watchFailures = (page: Page) => {
  const failures: string[] = [];
  page.on("pageerror", (error) => failures.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") failures.push(`console: ${message.text()}`);
  });
  return failures;
};

test("the browser opens in-memory SQLite databases and runs the hive's stores on them", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/");

  const memory = page.getByRole("region", { name: "In-memory databases" });
  await expect(memory).toContainText("status: ok", { timeout: 120_000 });
  await expect(memory.getByRole("listitem")).toHaveText([
    "migrated hive-a",
    "migrated hive-b",
    "part store opened",
    "committed write read back",
    "rolled back on drop",
    "databases are independent",
    "reopened name shares data",
  ]);
  expect(failures).toEqual([]);
});

test("a document the hive founds in the worker keeps its identity and its data across a reload", async ({
  page,
}) => {
  const failures = watchFailures(page);
  const hive = page.getByRole("region", { name: /^Hive/ });
  const documents = hive.getByRole("list", { name: "Documents" });
  await page.goto("/");
  await expect(hive).toContainText("worker: ready", { timeout: 120_000 });

  await hive.getByRole("button", { name: "Create document" }).click();
  await expect(hive).toContainText(/result: created: [0-9a-f]{64}/);
  const document = await hive
    .getByRole("textbox", { name: "Document" })
    .inputValue();
  await expect(documents.getByRole("listitem")).toContainText([document]);

  const value = `hello ${Date.now()}`;
  await hive.getByLabel("Key").fill("greeting");
  await hive.getByLabel("Value").fill(value);
  await hive.getByRole("button", { name: "Write" }).click();
  await expect(hive).toContainText("result: written");

  // a reload starts the hive again, in a new worker behind the Web Lock, on the same OPFS files
  await page.reload();
  await expect(hive).toContainText("worker: ready", { timeout: 120_000 });
  await expect(documents.getByRole("listitem")).toHaveText([document]);
  await hive.getByRole("textbox", { name: "Document" }).fill(document);
  await hive.getByLabel("Key").fill("greeting");
  await hive.getByRole("button", { name: "Read" }).click();
  await expect(hive).toContainText(`result: value: ${value}`);
  await hive.getByLabel("Key").fill("absent");
  await hive.getByRole("button", { name: "Read" }).click();
  await expect(hive).toContainText("result: not found");
  expect(failures).toEqual([]);
});

test("the hive founds, writes and reads several documents at once in the worker without stalling", async ({
  page,
}) => {
  const failures = watchFailures(page);
  const hive = page.getByRole("region", { name: /^Hive/ });
  await page.goto("/");
  await expect(hive).toContainText("worker: ready", { timeout: 120_000 });

  // the worker answers only if no task held a snapshot while it waited for the writer
  await hive.getByRole("button", { name: "Race" }).click();
  await expect(hive).toContainText(
    "result: race ok: 8 writes on each of 2 documents, 2 more founded",
  );
  await expect(
    hive.getByRole("list", { name: "Documents" }).getByRole("listitem"),
  ).toHaveCount(4);
  expect(failures).toEqual([]);
});

// Two hives, each in the worker of its own page (its own browser context, so its own OPFS), on
// their own relay-only iroh endpoints, connected through the relay fixture `x/big-hive-web.ts`
// runs. The network's requests have no controls, so the specs ask the worker directly
// (`window.askHive`), and what the worker hears is read from the page's list.
type Reply = { error?: string; value?: string | null; [key: string]: unknown };

const ask = (page: Page, request: Record<string, unknown>) =>
  page.evaluate(
    (request) =>
      (
        window as unknown as {
          askHive: (request: unknown) => Promise<Reply>;
        }
      ).askHive(request),
    request,
  );

const openHive = async (browser: Browser, name: string) => {
  const page = await (await browser.newContext()).newPage();
  const failures = watchFailures(page);
  await page.goto("/");
  await expect(page.getByRole("region", { name: /^Hive/ })).toContainText(
    "worker: ready",
    { timeout: 120_000 },
  );
  const identity = await ask(page, { op: "identity" });
  return {
    name,
    page,
    failures,
    endpoint: identity.endpoint as string,
    card: identity.card as string,
  };
};

test("two browser hives found, grant, sync both ways and exchange ephemeral messages through the relay", async ({
  browser,
}) => {
  test.setTimeout(300_000);
  const a = await openHive(browser, "a");
  const b = await openHive(browser, "b");
  expect(a.endpoint).toMatch(/^[0-9a-f]{64}$/);
  expect(b.endpoint).not.toEqual(a.endpoint);

  // each takes the other's contact card (out of band in production), then A dials B
  expect(await ask(a.page, { op: "introduce", card: b.card })).toMatchObject({
    value: null,
  });
  expect(await ask(b.page, { op: "introduce", card: a.card })).toMatchObject({
    value: null,
  });
  expect(await ask(a.page, { op: "dial", peer: b.endpoint })).toMatchObject({
    value: null,
  });

  const founded = await ask(a.page, { op: "create_doc" });
  const doc = founded.doc as string;
  // a refused write (the hive not holding its own just-founded document) must fail here, not
  // later as a sync that stores the document and never has content to apply
  expect(
    await ask(a.page, { op: "write", doc, key: "from_a", value: "before" }),
  ).toMatchObject({ value: null });
  expect(
    await ask(a.page, {
      op: "grant",
      doc,
      to: b.endpoint,
    }),
  ).toMatchObject({ value: null });

  // B pulls the document from A until it has applied it (until B accepted A's connection and the
  // grant's keyhive round landed, the pull is refused or only stored)
  const syncs = async (from: typeof a, peer: typeof a) =>
    (await ask(from.page, { op: "sync_doc", doc, peer: peer.endpoint }))
      .value ?? "refused";
  await expect.poll(() => syncs(b, a), { timeout: 120_000 }).toBe("Applied");
  expect(await ask(b.page, { op: "read", doc, key: "from_a" })).toMatchObject({
    value: "before",
  });

  // B writes with the Edit it was granted, and A pulls it back
  expect(
    await ask(b.page, { op: "write", doc, key: "from_b", value: "after" }),
  ).toMatchObject({ value: null });
  await expect.poll(() => syncs(a, b), { timeout: 120_000 }).toBe("Applied");
  expect(await ask(a.page, { op: "read", doc, key: "from_b" })).toMatchObject({
    value: "after",
  });

  // an ephemeral message on the document's topic goes from A to B. Delivery is fire and forget,
  // so the first one can beat B's subscription: A publishes until B has heard it.
  expect(await ask(b.page, { op: "subscribe", doc })).toMatchObject({
    value: null,
  });
  const heard = b.page.getByRole("list", { name: "Heard" });
  await expect
    .poll(
      async () => {
        await ask(a.page, { op: "publish", doc, text: "hello from a" });
        return await heard.getByRole("listitem").allTextContents();
      },
      { timeout: 120_000 },
    )
    .toContain("hello from a");

  // B reloads: its worker starts again on the same OPFS files, as the same node, which still
  // holds the document and what both wrote
  await b.page.reload();
  await expect(b.page.getByRole("region", { name: /^Hive/ })).toContainText(
    "worker: ready",
    { timeout: 120_000 },
  );
  expect(await ask(b.page, { op: "identity" })).toMatchObject({
    endpoint: b.endpoint,
  });
  await expect(
    b.page.getByRole("list", { name: "Documents" }).getByRole("listitem"),
  ).toHaveText([doc]);
  for (const [key, value] of [
    ["from_a", "before"],
    ["from_b", "after"],
  ]) {
    expect(await ask(b.page, { op: "read", doc, key })).toMatchObject({
      value,
    });
  }

  expect(a.failures).toEqual([]);
  expect(b.failures).toEqual([]);
});

// The node's seed and the keyhive store's key-encryption key are sealed by a non-extractable
// WebCrypto key (ADR 072): the secrets database holds envelopes, and the origin's OPFS files
// hold neither secret in the clear. The worker's test-only `audit_secrets` op reveals both so the
// page can look for them in the raw bytes of every OPFS file.
test("the identity survives a reload while OPFS holds neither the seed nor the key-encryption key in the clear", async ({
  page,
}) => {
  const failures = watchFailures(page);
  const hive = page.getByRole("region", { name: /^Hive/ });
  await page.goto("/");
  await expect(hive).toContainText("worker: ready", { timeout: 120_000 });
  const identity = await ask(page, { op: "identity" });
  const secrets = (await ask(page, { op: "audit_secrets" })) as unknown as {
    seed: string;
    kek: string;
  };
  expect(secrets.seed).toMatch(/^[0-9a-f]{64}$/);
  expect(secrets.kek).toMatch(/^[0-9a-f]{64}$/);

  const scan = () =>
    page.evaluate(async (secrets) => {
      const bytesOf = (hex: string) =>
        Uint8Array.from(hex.match(/../g) ?? [], (byte) => parseInt(byte, 16));
      const contains = (haystack: Uint8Array, needle: Uint8Array) => {
        outer: for (let at = 0; at + needle.length <= haystack.length; at++) {
          for (let offset = 0; offset < needle.length; offset++) {
            if (haystack[at + offset] !== needle[offset]) continue outer;
          }
          return true;
        }
        return false;
      };
      const label = new TextEncoder().encode("CREATE TABLE secret");
      const seed = bytesOf(secrets.seed);
      const kek = bytesOf(secrets.kek);
      const found = { files: 0, bytes: 0, label: 0, seed: 0, kek: 0 };
      const walk = async (directory: FileSystemDirectoryHandle) => {
        // `values()` is in the browser's API and not in the TypeScript DOM lib this package uses
        const entries = (
          directory as unknown as {
            values(): AsyncIterable<FileSystemHandle>;
          }
        ).values();
        for await (const entry of entries) {
          if (entry.kind === "directory") {
            await walk(entry as FileSystemDirectoryHandle);
            continue;
          }
          const content = new Uint8Array(
            await (
              await (entry as FileSystemFileHandle).getFile()
            ).arrayBuffer(),
          );
          found.files += 1;
          found.bytes += content.length;
          if (contains(content, label)) found.label += 1;
          if (contains(content, seed)) found.seed += 1;
          if (contains(content, kek)) found.kek += 1;
        }
      };
      await walk(await navigator.storage.getDirectory());
      return found;
    }, secrets);

  // the scan reads the pool's real bytes: it finds the secrets table's own schema text, which is
  // plain SQLite, so a seed in the clear would be found the same way
  const found = await scan();
  expect(found.files).toBeGreaterThan(0);
  expect(found.label).toBeGreaterThan(0);
  expect(found.seed).toBe(0);
  expect(found.kek).toBe(0);

  // the wrapping key is a CryptoKey the browser will not export
  const exportable = await page.evaluate(async () => {
    const open = indexedDB.open("big-hive-web-kek");
    const database = await new Promise<IDBDatabase>((resolve, reject) => {
      open.onsuccess = () => resolve(open.result);
      open.onerror = () => reject(open.error);
    });
    const request = database
      .transaction("kek", "readonly")
      .objectStore("kek")
      .getAll();
    const keys = await new Promise<CryptoKey[]>((resolve, reject) => {
      request.onsuccess = () => resolve(request.result);
      request.onerror = () => reject(request.error);
    });
    database.close();
    const exported = await Promise.all(
      keys.map((key) =>
        crypto.subtle.exportKey("raw", key).then(
          () => true,
          () => false,
        ),
      ),
    );
    return {
      keys: keys.length,
      extractable: keys.map((key) => key.extractable),
      exported,
    };
  });
  expect(exportable).toEqual({
    keys: 1,
    extractable: [false],
    exported: [false],
  });

  // a reload opens the same node: the same identity, from the unwrapped seed
  await page.reload();
  await expect(hive).toContainText("worker: ready", { timeout: 120_000 });
  expect(await ask(page, { op: "identity" })).toMatchObject({
    endpoint: identity.endpoint,
  });
  expect(await ask(page, { op: "audit_secrets" })).toMatchObject(secrets);
  expect(await scan()).toMatchObject({ seed: 0, kek: 0 });
  expect(failures).toEqual([]);
});
