import {
  type Browser,
  type BrowserContext,
  expect,
  type Page,
  test,
} from "@playwright/test";

// The node booted in a dedicated worker, read from the steps the page lists. A Rust panic surfaces
// as a worker error the page reports, and any page or console error fails the test.
const watchFailures = (page: Page) => {
  const failures: string[] = [];
  page.on("pageerror", (error) => failures.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") failures.push(`console: ${message.text()}`);
  });
  return failures;
};

const waitForStatus = async (page: Page, expected = "ok") => {
  const status = page.locator("#status");
  await expect(status).toHaveText(expected, { timeout: 5 * 60_000 });
};

test("a node boots in the worker, answers node info in process, stops, and is the same node after a reload", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/");
  const steps = page.getByRole("listitem");

  await waitForStatus(page);
  await expect(steps).toHaveText([
    "the worker holds the leader lock",
    "the node booted",
    /^node info answered in process: node [0-9a-f]{64}, no peers$/,
    "the node stopped",
  ]);
  const first = (await steps.nth(2).textContent()) ?? "";
  expect(first).not.toBe("");

  // a reload starts the worker again, behind the Web Lock, on the same OPFS files and the same key
  await page.reload();
  await waitForStatus(page);
  await expect(steps).toHaveText([
    "the worker holds the leader lock",
    "the node booted",
    first,
    "the node stopped",
  ]);
  expect(failures).toEqual([]);
});

test("an ephemeral node boots only when the page asks for one", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?ephemeral");
  await waitForStatus(page);
  await expect(page.getByRole("listitem")).toHaveText([
    "the worker holds the leader lock",
    "the node booted (ephemeral)",
    /^node info answered in process: node [0-9a-f]{64}, no peers$/,
    "the node stopped",
  ]);
  expect(failures).toEqual([]);
});

test("a page holds a client of the node over a MessagePort: docs, blobs, core micros nodule, an installed Wasm nodule and its #net fetch", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?ephemeral&port");
  await waitForStatus(page);
  await expect(page.getByRole("listitem")).toHaveText([
    "the worker holds the leader lock",
    "the node booted (ephemeral)",
    "the node serves the page's port",
    /^the page asked node info over the port: node [0-9a-f]{64}$/,
    "the page created a document in the default drawer",
    "the page read the document back",
    "the page uploaded and read back the nodule component blob",
    "the core micros nodule minted handles for the installed micro",
    "the test nodule answered echo, config and relay over the port",
    "the test nodule reached #net through the page's fetch once granted, followed a redirect, and was refused another host, plain HTTP and a forbidden header",
    "the node stopped",
  ]);
  expect(failures).toEqual([]);
});

test("a guest MessagePort refuses anonymous calls and stamps authorized calls remote", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?ephemeral&guest");
  await waitForStatus(page);

  const result = await page.evaluate(
    () =>
      (
        window as unknown as {
          lastGuestEgress: {
            anonymous: { status: number; error: string | null };
            authorized: { status: number; error: string | null };
          };
        }
      ).lastGuestEgress,
  );
  expect(result).toEqual({
    anonymous: { status: 401, error: "AuthenticationRequired" },
    authorized: { status: 403, error: "LocalOnly" },
  });
  await expect(page.getByRole("listitem")).toHaveText([
    "the worker holds the leader lock",
    "the node booted (ephemeral)",
    "the node serves the operator and guest ports",
    "the node stopped",
  ]);
  expect(failures).toEqual([]);
});

test("a relay-backed node seals its endpoint key in the WebCrypto secret store and keeps the same endpoint and ticket across a reload", async ({
  page,
}) => {
  const failures = watchFailures(page);
  await page.goto("/?relay&audit");
  const steps = page.getByRole("listitem");

  await waitForStatus(page);
  await expect(steps).toHaveText([
    "the worker holds the leader lock",
    "the node booted",
    /^node info answered in process: node [0-9a-f]{64}, endpoint [0-9a-f]{64}, ticket .+~[a-z2-7]+$/,
    "the node stopped",
  ]);
  const first = (await steps.nth(2).textContent()) ?? "";
  const match = first.match(
    /^node info answered in process: node ([0-9a-f]{64}), endpoint ([0-9a-f]{64}), ticket (.+)$/,
  );
  expect(match).not.toBeNull();
  const [, nodeId, endpointId] = match ?? ["", "", "", ""];
  expect(endpointId).not.toEqual(nodeId);

  const audit = await page.evaluate(
    () =>
      (
        window as unknown as {
          lastAudit: { identitySeed: string; endpointKey: string | null };
        }
      ).lastAudit,
  );
  expect(audit.identitySeed).toMatch(/^[0-9a-f]{64}$/);
  expect(audit.endpointKey).toMatch(/^[0-9a-f]{64}$/);
  expect(audit.endpointKey).not.toEqual(audit.identitySeed);

  const scan = await page.evaluate(async (secrets) => {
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
    const label = new TextEncoder().encode("CREATE TABLE kek_secret");
    const seed = bytesOf(secrets.identitySeed);
    const endpointKey = bytesOf(secrets.endpointKey ?? "");
    const found = { files: 0, label: 0, seed: 0, endpointKey: 0 };
    const walk = async (directory: FileSystemDirectoryHandle) => {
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
          await (await (entry as FileSystemFileHandle).getFile()).arrayBuffer(),
        );
        found.files += 1;
        if (contains(content, label)) found.label += 1;
        if (contains(content, seed)) found.seed += 1;
        if (contains(content, endpointKey)) found.endpointKey += 1;
      }
    };
    await walk(await navigator.storage.getDirectory());
    return found;
  }, audit);
  expect(scan.files).toBeGreaterThan(0);
  expect(scan.label).toBeGreaterThan(0);
  expect(scan.seed).toBe(0);
  expect(scan.endpointKey).toBe(0);

  const exportable = await page.evaluate(async () => {
    const open = indexedDB.open("big-node-web-kek");
    const database = await new Promise<IDBDatabase>((resolve, reject) => {
      open.onsuccess = () => resolve(open.result);
      open.onerror = () => reject(open.error);
    });
    const request = database
      .transaction("kek", "readonly")
      .objectStore("kek")
      .getAll();
    const keys = await new Promise<CryptoKey[]>((resolve, reject) => {
      request.onsuccess = () => resolve(request.result as CryptoKey[]);
      request.onerror = () => reject(request.error);
    });
    database.close();
    if (keys.length !== 1 || keys[0].extractable) return true;
    try {
      await crypto.subtle.exportKey("raw", keys[0]);
      return true;
    } catch {
      return false;
    }
  });
  expect(exportable).toBe(false);

  await page.reload();
  await waitForStatus(page);
  await expect(steps).toHaveText([
    "the worker holds the leader lock",
    "the node booted",
    first,
    "the node stopped",
  ]);
  expect(failures).toEqual([]);
});

type PeerNodeInfo = {
  nodeId: string;
  realms: Array<{ drawer: string; group: string; device: string }>;
  peers: {
    address: string;
    online: boolean;
    connected: string[];
  } | null;
};

// What a node that has never seen a drawer needs to find it. Every other call names a drawer by id.
type DrawerRefJson = {
  drawer: string;
  descriptor: string;
};

type PreparedAdmissionJson = {
  group: unknown;
  card: string;
  proof: string[];
};

type InviteDecision = {
  inviteDrawer: string;
  pendingBids: Array<{
    inviteRealm: string;
    offeredGroup: string;
    displayName?: string;
  }>;
};

declare global {
  interface Window {
    peerNode: PeerBridge;
  }
}

type MemberEntry = {
  proxy: string;
  role: string;
  standing: string;
  removedAt?: string;
};

type AnchorshipEntry = {
  id: number[];
  anchorship: {
    side: string;
    status: string;
    counterparty: string;
    drawer: DrawerRefJson;
    deviceCard?: string | null;
  };
};

type IssuedInviteJson = {
  inviteDrawer: string;
  inviteLink: string;
  inviteUrl?: string;
};

type OpenedInviteJson = {
  inviteDrawer: string;
  invite: {
    notice: {
      title?: string;
      summary?: string;
    };
  };
};

type SubmittedInviteBidJson = {
  inviteDrawer: string;
  inviteRealm: string;
  offeredGroup: string;
};

// An editor changes the notes a drawer lists. A note they add stays unlisted until a curator signs
// it, and a host carries only what is listed, so somebody who is to add notes joins as a curator.
type InviteRole = "memberEdit" | "curator";

type PeerBridge = {
  submitBid: (displayName: string) => Promise<void>;
  listInvites: (drawer: string) => Promise<InviteDecision[]>;
  admitBid: (drawer: string, invite: string, realm: string) => Promise<void>;
  listMembers: (
    drawer: string,
  ) => Promise<{ drawer: string; members: MemberEntry[] }>;
  requestAnchoring: (body: {
    ticket: string;
    request: number[];
    drawer: string;
    introducer?: string;
    expiresAtMs: number;
    limits: { bytes: number; objects: number; concurrent: number };
  }) => Promise<AnchorshipEntry>;
  getAnchorship: (body: {
    host: string;
    id: number[];
  }) => Promise<{ anchorship: AnchorshipEntry["anchorship"] | null }>;
  listAnchorships: () => Promise<{ anchorships: AnchorshipEntry[] }>;
  nodeInfo: () => Promise<PeerNodeInfo>;
  introduceTicket: (ticket: string) => Promise<null>;
  connectTicket: (ticket: string) => Promise<null>;
  createDrawer: () => Promise<string>;
  issueInvite: (
    drawer: string,
    role: InviteRole,
    title: string,
  ) => Promise<IssuedInviteJson>;
  openInvite: (inviteLink?: string) => Promise<OpenedInviteJson>;
  submitInviteBid: (
    inviteLink: string,
    displayName: string,
  ) => Promise<SubmittedInviteBidJson>;
  realmCard: (drawer: string) => Promise<string>;
  drawerReference: (drawer: string) => Promise<DrawerRefJson>;
  prepareAdmission: (
    drawerRef: DrawerRefJson,
  ) => Promise<PreparedAdmissionJson>;
  introduceRealm: (card: string) => Promise<null>;
  welcomeRealm: (
    drawer: string,
    ticket: string,
    prepared: PreparedAdmissionJson,
  ) => Promise<null>;
  admitMember: (drawer: string, group: unknown) => Promise<boolean>;
  holdsDrawer: (drawer: string) => Promise<boolean>;
  createNote: (
    drawer: string,
    command: string,
    text: string,
  ) => Promise<string | null>;
  readNote: (docId: string) => Promise<string | undefined>;
  stop: () => Promise<null>;
};

const openPeerContext = async (browser: Browser) => {
  const context = await browser.newContext();
  const page = await context.newPage();
  const failures = watchFailures(page);
  await page.goto("/?relay&peer");
  await waitForStatus(page, "ready");
  await waitForRelay(page);
  return { context, page, failures };
};

// A node boots without waiting for its relay, and its ticket names the relay only once connected.
const waitForRelay = (page: Page) =>
  expect
    .poll(
      async () =>
        (await page.evaluate(() => window.peerNode.nodeInfo())).peers?.online,
      { timeout: 60_000 },
    )
    .toBe(true);

// Opens the node again in `context` with every relay connection refused. Port 9 (discard) refuses
// them all: the page has its files, and the relay is gone. The browser logs each refusal as an
// error, so only page errors count as failures here.
const openWithoutRelay = async (context: BrowserContext) => {
  await context.route("**/fixture.json", (route) =>
    route.fulfill({ json: { relay_url: "http://127.0.0.1:9/" } }),
  );
  const page = await context.newPage();
  const failures: string[] = [];
  page.on("pageerror", (error) => failures.push(error.message));
  await page.goto("/?relay&peer");
  await waitForStatus(page, "ready");
  expect(
    (await page.evaluate(() => window.peerNode.nodeInfo())).peers?.online,
  ).toBe(false);
  return { page, failures };
};

// Stops the node and closes its page. The context keeps the node's OPFS files for a reopening.
const closeNode = async (page: Page) => {
  await page.evaluate(() => window.peerNode.stop());
  await waitForStatus(page);
  await page.close();
};

const writeNote = async (
  page: Page,
  drawer: string,
  command: string,
  text: string,
) => {
  const doc = await page.evaluate(
    (args) => window.peerNode.createNote(args.drawer, args.command, args.text),
    { drawer, command, text },
  );
  if (!doc) throw new Error(`cannot create the note "${text}"`);
  return doc;
};

const readNote = (page: Page, doc: string) =>
  page.evaluate((id) => window.peerNode.readNote(id), doc);

const expectNote = (page: Page, doc: string, text: string) =>
  expect.poll(() => readNote(page, doc), { timeout: 120_000 }).toBe(text);

test("a node reopens, reads and writes while its relay is unreachable", async ({
  browser,
}) => {
  const { context, page, failures } = await openPeerContext(browser);
  const drawer = await page.evaluate(() => window.peerNode.createDrawer());
  const before = await writeNote(page, drawer, "with-relay", "written online");
  await closeNode(page);

  const offline = await openWithoutRelay(context);
  expect(await readNote(offline.page, before)).toBe("written online");
  const during = await writeNote(
    offline.page,
    drawer,
    "without-relay",
    "written offline",
  );
  expect(await readNote(offline.page, during)).toBe("written offline");

  await closeNode(offline.page);
  await context.close();
  expect([...failures, ...offline.failures]).toEqual([]);
});

// Alice shares `drawer` by link, a new browser opens the link and asks to join, and Alice admits it.
// The link is all the two exchange. Resolves once the invitee holds the drawer.
const joinThroughInvite = async (
  browser: Browser,
  alice: Page,
  drawer: string,
  role: InviteRole,
) => {
  const issued = await alice.evaluate(
    (args) =>
      window.peerNode.issueInvite(args.drawer, args.role, "Field Notes"),
    { drawer, role },
  );
  const link = issued.inviteUrl;
  if (!link) throw new Error("a base URL produces an invite URL");
  expect(new URL(link).hash.startsWith("#u")).toBe(true);
  const context = await browser.newContext();
  const page = await context.newPage();
  const failures = watchFailures(page);
  await page.goto(link);
  await waitForStatus(page, "ready");
  const opened = await page.evaluate(() => window.peerNode.openInvite());
  expect(issued.inviteDrawer).toMatch(/.+/);
  expect(opened.inviteDrawer).toEqual(issued.inviteDrawer);
  expect(opened.invite.notice).toEqual({ title: "Field Notes" });
  const holds = () =>
    page.evaluate((id) => window.peerNode.holdsDrawer(id), drawer);
  expect(await holds()).toBe(false);
  await page.evaluate(() => window.peerNode.submitBid("Bob"));
  expect(new URL(page.url()).hash).toBe("");

  const review = () =>
    alice.evaluate((id) => window.peerNode.listInvites(id), drawer);
  await expect
    .poll(
      async () => (await review())[0].pendingBids.map((bid) => bid.displayName),
      { timeout: 60_000 },
    )
    .toEqual(["Bob"]);
  const [invite] = await review();
  await alice.evaluate(
    ({ drawer, invite }) =>
      window.peerNode.admitBid(
        drawer,
        invite.inviteDrawer,
        invite.pendingBids[0].inviteRealm,
      ),
    { drawer, invite },
  );
  await expect.poll(holds, { timeout: 120_000 }).toBe(true);
  return { context, page, failures };
};

test("a fragment invitation admits a browser without exchanging tickets and survives reload", async ({
  browser,
}) => {
  const alice = await openPeerContext(browser);
  const drawer = await alice.page.evaluate(() =>
    window.peerNode.createDrawer(),
  );
  const note = await writeNote(
    alice.page,
    drawer,
    "before-bid",
    "before admission",
  );
  const bob = await joinThroughInvite(
    browser,
    alice.page,
    drawer,
    "memberEdit",
  );
  await expectNote(bob.page, note, "before admission");
  const reply = await writeNote(
    bob.page,
    drawer,
    "after-admission",
    "from Bob",
  );
  await expectNote(alice.page, reply, "from Bob");
  await closeNode(alice.page);
  await alice.context.close();
  await bob.page.evaluate(() => window.peerNode.stop());
  await waitForStatus(bob.page);
  await bob.page.reload();
  await waitForStatus(bob.page, "ready");
  expect(await readNote(bob.page, note)).toBe("before admission");
  expect(await readNote(bob.page, reply)).toBe("from Bob");
  await closeNode(bob.page);
  await bob.context.close();
  expect([...alice.failures, ...bob.failures]).toEqual([]);
});

test("two browser nodes open and bid on a drawer invite over MessagePort XRPC", async ({
  browser,
}) => {
  test.setTimeout(300_000);
  const issuer = await openPeerContext(browser);
  let invitee: Awaited<ReturnType<typeof openPeerContext>> | undefined;
  try {
    invitee = await openPeerContext(browser);

    const drawer = await issuer.page.evaluate(() =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.createDrawer(),
    );
    const issued = await issuer.page.evaluate(
      (drawer) =>
        (window as unknown as { peerNode: PeerBridge }).peerNode.issueInvite(
          drawer,
          "memberEdit",
          "Browser invite",
        ),
      drawer,
    );

    const opened = await invitee.page.evaluate(
      (inviteLink) =>
        (window as unknown as { peerNode: PeerBridge }).peerNode.openInvite(
          inviteLink,
        ),
      issued.inviteLink,
    );
    expect(issued.inviteDrawer).toMatch(/.+/);
    expect(opened.inviteDrawer).toEqual(issued.inviteDrawer);
    expect(opened.invite.notice).toEqual({ title: "Browser invite" });

    const bid = await invitee.page.evaluate(
      (inviteLink) =>
        (
          window as unknown as { peerNode: PeerBridge }
        ).peerNode.submitInviteBid(inviteLink, "Browser invitee"),
      issued.inviteLink,
    );
    expect(bid.inviteDrawer).toEqual(issued.inviteDrawer);
    expect(bid.inviteRealm).toMatch(/.+/);
    expect(bid.inviteRealm).not.toEqual(drawer);
    expect(bid.inviteRealm).not.toEqual(issued.inviteDrawer);
    expect(bid.offeredGroup).toMatch(/.+/);
    expect(bid).not.toHaveProperty("bidDoc");
    const review = () =>
      issuer.page.evaluate((id) => window.peerNode.listInvites(id), drawer);
    await expect.poll(review, { timeout: 60_000 }).toMatchObject([
      {
        inviteDrawer: issued.inviteDrawer,
        pendingBids: [
          {
            inviteRealm: bid.inviteRealm,
            offeredGroup: bid.offeredGroup,
            displayName: "Browser invitee",
          },
        ],
      },
    ]);

    await issuer.page.evaluate(() =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.stop(),
    );
    await invitee.page.evaluate(() =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.stop(),
    );
    await waitForStatus(issuer.page, "ok");
    await waitForStatus(invitee.page, "ok");
    expect(issuer.failures).toEqual([]);
    expect(invitee.failures).toEqual([]);
  } finally {
    await Promise.all([invitee?.context.close(), issuer.context.close()]);
  }
});

test("two browser contexts connect through the relay, share a drawer through their realm proxies, and sync documents both ways", async ({
  browser,
}) => {
  test.setTimeout(300_000);
  const a = await openPeerContext(browser);
  const b = await openPeerContext(browser);

  const infoOf = (peer: typeof a) =>
    peer.page.evaluate(() =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.nodeInfo(),
    );

  const infoA = await infoOf(a);
  const infoB = await infoOf(b);
  expect(infoA.nodeId).toMatch(/^[0-9a-f]{64}$/);
  expect(infoB.nodeId).toMatch(/^[0-9a-f]{64}$/);
  expect(infoB.nodeId).not.toEqual(infoA.nodeId);
  expect(infoA.peers?.connected).toEqual([]);
  expect(infoB.peers?.connected).toEqual([]);
  const ticketA = infoA.peers?.address ?? "";
  const ticketB = infoB.peers?.address ?? "";
  expect(ticketA).toContain("~");
  expect(ticketB).toContain("~");

  await b.page.evaluate(
    (ticket) =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.introduceTicket(
        ticket,
      ),
    ticketA,
  );
  await a.page.evaluate(
    (ticket) =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.connectTicket(
        ticket,
      ),
    ticketB,
  );

  await expect
    .poll(async () => (await infoOf(a)).peers?.connected, { timeout: 60_000 })
    .toEqual([infoB.nodeId]);
  await expect
    .poll(async () => (await infoOf(b)).peers?.connected, { timeout: 60_000 })
    .toEqual([infoA.nodeId]);

  const drawer = await a.page.evaluate(() =>
    (window as unknown as { peerNode: PeerBridge }).peerNode.createDrawer(),
  );
  const ownerRealmCard = await a.page.evaluate(
    (drawer) =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.realmCard(
        drawer,
      ),
    drawer,
  );
  const drawerRef = await a.page.evaluate(
    (drawer) =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.drawerReference(
        drawer,
      ),
    drawer,
  );
  const prepared = await b.page.evaluate(
    (ref) =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.prepareAdmission(
        ref,
      ),
    drawerRef,
  );
  await b.page.evaluate(
    (card) =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.introduceRealm(
        card,
      ),
    ownerRealmCard,
  );
  await a.page.evaluate(
    (args) =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.welcomeRealm(
        args.drawer,
        args.ticket,
        args.prepared,
      ),
    { drawer, ticket: ticketB, prepared },
  );
  await expect
    .poll(
      () =>
        a.page.evaluate(
          (args) =>
            (
              window as unknown as { peerNode: PeerBridge }
            ).peerNode.admitMember(args.drawer, args.group),
          { drawer, group: prepared.group },
        ),
      { timeout: 60_000 },
    )
    .toBe(true);

  await expect
    .poll(
      () =>
        b.page.evaluate(
          (drawer) =>
            (
              window as unknown as { peerNode: PeerBridge }
            ).peerNode.holdsDrawer(drawer),
          drawer,
        ),
      { timeout: 120_000 },
    )
    .toBe(true);

  const docFromA = await a.page.evaluate(
    (drawer) =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.createNote(
        drawer,
        "note-from-a",
        "written in browser context a",
      ),
    drawer,
  );
  expect(docFromA).not.toBeNull();
  await expect
    .poll(
      () =>
        b.page.evaluate(
          (docId) =>
            (window as unknown as { peerNode: PeerBridge }).peerNode.readNote(
              docId,
            ),
          docFromA ?? "",
        ),
      { timeout: 120_000 },
    )
    .toBe("written in browser context a");

  let docFromB: string | null = null;
  await expect
    .poll(
      async () => {
        docFromB = await b.page.evaluate(
          (drawer) =>
            (window as unknown as { peerNode: PeerBridge }).peerNode.createNote(
              drawer,
              "note-from-b",
              "written in browser context b",
            ),
          drawer,
        );
        return docFromB !== null;
      },
      { timeout: 60_000 },
    )
    .toBe(true);
  await expect
    .poll(
      () =>
        a.page.evaluate(
          (docId) =>
            (window as unknown as { peerNode: PeerBridge }).peerNode.readNote(
              docId,
            ),
          docFromB ?? "",
        ),
      { timeout: 120_000 },
    )
    .toBe("written in browser context b");

  await a.page.evaluate(() =>
    (window as unknown as { peerNode: PeerBridge }).peerNode.stop(),
  );
  await b.page.evaluate(() =>
    (window as unknown as { peerNode: PeerBridge }).peerNode.stop(),
  );
  await waitForStatus(a.page, "ok");
  await waitForStatus(b.page, "ok");
  expect(a.failures).toEqual([]);
  expect(b.failures).toEqual([]);
  await a.context.close();
  await b.context.close();
});

// The whole path a visitor takes. Bob is invited to add notes, not only to change Alice's, so he joins
// as a curator. After the invitation the two browsers are never open together, so
// every edit that crosses between them went through a host that cannot read it.
test("two people meet through a link, edit offline and exchange edits through a ciphertext host while never online together", async ({
  browser,
}) => {
  test.setTimeout(10 * 60_000);
  const alice = await openPeerContext(browser);
  const drawer = await alice.page.evaluate(() =>
    window.peerNode.createDrawer(),
  );
  const shared = await writeNote(
    alice.page,
    drawer,
    "shared",
    "written before the invitation",
  );

  const hostTicket = await alice.page.evaluate(async () => {
    const response = await fetch("/fixture.json");
    return ((await response.json()) as { host_ticket: string }).host_ticket;
  });
  const id = Array.from({ length: 16 }, (_, i) => i + 1);
  const requested = await alice.page.evaluate(
    (args) =>
      window.peerNode.requestAnchoring({
        ticket: args.hostTicket,
        request: args.id,
        drawer: args.drawer,
        expiresAtMs: Date.now() + 20 * 60_000,
        limits: { bytes: 256 * 1024, objects: 32, concurrent: 1 },
      }),
    { hostTicket, id, drawer },
  );
  expect(requested.anchorship.status).toBe("requested");
  const host = requested.anchorship.counterparty;
  await expect
    .poll(
      async () =>
        (
          await alice.page.evaluate(
            (args) => window.peerNode.getAnchorship(args),
            { host, id },
          )
        ).anchorship?.status,
      { timeout: 120_000 },
    )
    .toBe("active");
  const listed = await alice.page.evaluate(() =>
    window.peerNode.listAnchorships(),
  );
  expect(
    listed.anchorships.map(({ anchorship }) => [
      anchorship.counterparty,
      anchorship.status,
    ]),
  ).toEqual([[host, "active"]]);

  const bob = await joinThroughInvite(browser, alice.page, drawer, "curator");
  await expectNote(bob.page, shared, "written before the invitation");
  const roster = await alice.page.evaluate(
    (id) => window.peerNode.listMembers(id),
    drawer,
  );
  expect(roster.members.map((member) => member.standing).sort()).toEqual([
    "curator",
    "owner",
    "relay",
  ]);

  const expectHosted = (page: Page, doc: string) =>
    expect
      .poll(
        () =>
          page.evaluate(async (doc) => {
            const response = await fetch(
              `/host/holds?doc=${encodeURIComponent(doc)}`,
            );
            return ((await response.json()) as { answer: string }).answer;
          }, doc),
        { timeout: 120_000 },
      )
      .toBe("yes");

  // Alice writes while Bob is closed, and leaves once the host has it.
  await closeNode(bob.page);
  const fromAlice = await writeNote(
    alice.page,
    drawer,
    "from-alice",
    "written while Bob was away",
  );
  await expectHosted(alice.page, fromAlice);
  await closeNode(alice.page);

  // Bob writes with no network at all.
  const offline = await openWithoutRelay(bob.context);
  expect(await readNote(offline.page, shared)).toBe(
    "written before the invitation",
  );
  expect(await readNote(offline.page, fromAlice)).toBeUndefined();
  const fromBob = await writeNote(
    offline.page,
    drawer,
    "from-bob",
    "written offline",
  );
  await closeNode(offline.page);
  await bob.context.unroute("**/fixture.json");

  // Back online, he gets Alice's edit from the host and the host gets his.
  const reopen = async (context: BrowserContext) => {
    const page = await context.newPage();
    const failures = watchFailures(page);
    await page.goto("/?relay&peer");
    await waitForStatus(page, "ready");
    return { page, failures };
  };
  const bobAgain = await reopen(bob.context);
  await expectNote(bobAgain.page, fromAlice, "written while Bob was away");
  await expectHosted(bobAgain.page, fromBob);
  await closeNode(bobAgain.page);

  // Alice returns after Bob has gone and finds the edit he made offline.
  const aliceAgain = await reopen(alice.context);
  await expectNote(aliceAgain.page, fromBob, "written offline");
  await closeNode(aliceAgain.page);

  await alice.context.close();
  await bob.context.close();
  expect([
    ...alice.failures,
    ...bob.failures,
    ...offline.failures,
    ...bobAgain.failures,
    ...aliceAgain.failures,
  ]).toEqual([]);
});
