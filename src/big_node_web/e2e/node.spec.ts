import { type Browser, expect, type Page, test } from "@playwright/test";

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
    connected: string[];
  } | null;
};

type DrawerRefJson = {
  drawer: string;
  [key: string]: unknown;
};

type PreparedAdmissionJson = {
  group: unknown;
  card: string;
  proof: string[];
};

type InviteDecision = {
  inviteDrawer: DrawerRefJson;
  pendingBids: Array<{ inviteRealm: DrawerRefJson; displayName?: string }>;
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
  inviteDrawer: DrawerRefJson;
  inviteDoc: string;
  inviteLink: string;
  inviteUrl?: string;
};

type OpenedInviteJson = {
  inviteDoc: string;
  invite: {
    notice: {
      title: string | null;
    };
  };
};

type SubmittedInviteBidJson = {
  inviteDrawer: DrawerRefJson;
  inviteRealm: DrawerRefJson;
  bidDoc: string;
};

type PeerBridge = {
  submitBid: (displayName: string) => Promise<void>;
  listInvites: (drawer: DrawerRefJson) => Promise<InviteDecision[]>;
  admitBid: (
    drawer: DrawerRefJson,
    invite: string,
    realm: string,
  ) => Promise<void>;
  listMembers: (
    drawer: DrawerRefJson,
  ) => Promise<{ drawer: string; members: MemberEntry[] }>;
  requestAnchoring: (body: {
    ticket: string;
    request: number[];
    reference: DrawerRefJson;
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
  createDrawer: () => Promise<DrawerRefJson>;
  issueInvite: (
    drawerRef: DrawerRefJson,
    title: string,
  ) => Promise<IssuedInviteJson>;
  openInvite: (inviteLink?: string) => Promise<OpenedInviteJson>;
  submitInviteBid: (
    inviteLink: string,
    displayName: string,
  ) => Promise<SubmittedInviteBidJson>;
  realmCard: (drawer: string) => Promise<string>;
  prepareAdmission: (
    drawerRef: DrawerRefJson,
  ) => Promise<PreparedAdmissionJson>;
  introduceRealm: (card: string) => Promise<null>;
  welcomeRealm: (
    drawer: string,
    ticket: string,
    prepared: PreparedAdmissionJson,
  ) => Promise<null>;
  admitMember: (drawerRef: DrawerRefJson, group: unknown) => Promise<boolean>;
  holdsDrawer: (drawer: string) => Promise<boolean>;
  createNote: (
    drawer: string,
    command: string,
    text: string,
  ) => Promise<string | null>;
  readNote: (docId: string) => Promise<string | null>;
  stop: () => Promise<null>;
};

const openPeerContext = async (browser: Browser) => {
  const context = await browser.newContext();
  const page = await context.newPage();
  const failures = watchFailures(page);
  await page.goto("/?relay&peer");
  await waitForStatus(page, "ready");
  return { context, page, failures };
};

test("a fragment invitation admits a browser without exchanging tickets and survives reload", async ({
  browser,
}) => {
  const alice = await openPeerContext(browser);
  const drawer = await alice.page.evaluate(() =>
    window.peerNode.createDrawer(),
  );
  const note = await alice.page.evaluate(
    (id) => window.peerNode.createNote(id, "before-bid", "before admission"),
    drawer.drawer,
  );
  if (!note) throw new Error("owner cannot create a note");
  const issued = await alice.page.evaluate(
    (ref) => window.peerNode.issueInvite(ref, "Field Notes"),
    drawer,
  );
  const link = issued.inviteUrl;
  if (!link) throw new Error("a base URL produces an invite URL");
  expect(new URL(link).hash.startsWith("#u")).toBe(true);
  const context = await browser.newContext();
  const bob = await context.newPage();
  const failures = watchFailures(bob);
  await bob.goto(link);
  await waitForStatus(bob, "ready");
  const opened = await bob.evaluate(() => window.peerNode.openInvite());
  expect(opened.inviteDoc).toEqual(issued.inviteDoc);
  expect(opened.invite.notice.title).toBe("Field Notes");
  expect(
    await bob.evaluate((id) => window.peerNode.holdsDrawer(id), drawer.drawer),
  ).toBe(false);
  await bob.evaluate(() => window.peerNode.submitBid("Bob"));
  expect(new URL(bob.url()).hash).toBe("");

  const review = () =>
    alice.page.evaluate((ref) => window.peerNode.listInvites(ref), drawer);
  await expect
    .poll(
      async () => (await review())[0].pendingBids.map((bid) => bid.displayName),
      { timeout: 60_000 },
    )
    .toEqual(["Bob"]);
  const [invite] = await review();
  await alice.page.evaluate(
    ({ drawer, invite }) =>
      window.peerNode.admitBid(
        drawer,
        invite.inviteDrawer.drawer,
        invite.pendingBids[0].inviteRealm.drawer,
      ),
    { drawer, invite },
  );
  const read = (page: Page, doc: string) =>
    page.evaluate((id) => window.peerNode.readNote(id), doc);
  await expect
    .poll(() => read(bob, note), { timeout: 120_000 })
    .toBe("before admission");
  const reply = await bob.evaluate(
    (id) => window.peerNode.createNote(id, "after-admission", "from Bob"),
    drawer.drawer,
  );
  if (!reply) throw new Error("admitted editor cannot reply");
  await expect
    .poll(() => read(alice.page, reply), { timeout: 120_000 })
    .toBe("from Bob");
  await alice.page.evaluate(() => window.peerNode.stop());
  await waitForStatus(alice.page);
  await alice.context.close();
  await bob.evaluate(() => window.peerNode.stop());
  await waitForStatus(bob);
  await bob.reload();
  await waitForStatus(bob, "ready");
  expect(await read(bob, note)).toBe("before admission");
  expect(await read(bob, reply)).toBe("from Bob");
  await bob.evaluate(() => window.peerNode.stop());
  await waitForStatus(bob);
  await context.close();
  expect([...alice.failures, ...failures]).toEqual([]);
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
      (drawerRef) =>
        (window as unknown as { peerNode: PeerBridge }).peerNode.issueInvite(
          drawerRef,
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
    expect(opened.inviteDoc).toEqual(issued.inviteDoc);
    expect(opened.invite.notice.title).toEqual("Browser invite");

    const bid = await invitee.page.evaluate(
      (inviteLink) =>
        (
          window as unknown as { peerNode: PeerBridge }
        ).peerNode.submitInviteBid(inviteLink, "Browser invitee"),
      issued.inviteLink,
    );
    expect(bid.inviteDrawer).toEqual(issued.inviteDrawer);
    expect(bid.inviteRealm.drawer).not.toEqual(drawer.drawer);
    expect(bid.inviteRealm.drawer).not.toEqual(issued.inviteDrawer.drawer);
    expect(bid.bidDoc).not.toBe("");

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

  const drawerRef = await a.page.evaluate(() =>
    (window as unknown as { peerNode: PeerBridge }).peerNode.createDrawer(),
  );
  const ownerRealmCard = await a.page.evaluate(
    (drawer) =>
      (window as unknown as { peerNode: PeerBridge }).peerNode.realmCard(
        drawer,
      ),
    drawerRef.drawer,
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
    { drawer: drawerRef.drawer, ticket: ticketB, prepared },
  );
  await expect
    .poll(
      () =>
        a.page.evaluate(
          (args) =>
            (
              window as unknown as { peerNode: PeerBridge }
            ).peerNode.admitMember(args.drawerRef, args.group),
          { drawerRef, group: prepared.group },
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
          drawerRef.drawer,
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
    drawerRef.drawer,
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
          drawerRef.drawer,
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

test("a reader browser recovers an unseen edit from a ciphertext host after the writer browser closes", async ({
  browser,
}) => {
  test.setTimeout(360_000);
  const alice = await openPeerContext(browser);
  const bob = await openPeerContext(browser);

  const fixture = (await alice.page.evaluate(async () => {
    const response = await fetch("/fixture.json");
    return await response.json();
  })) as { relay_url: string; host_ticket: string; host_node_id: string };
  expect(fixture.host_ticket).toContain("~");

  const infoA = await alice.page.evaluate(() => window.peerNode.nodeInfo());
  const infoB = await bob.page.evaluate(() => window.peerNode.nodeInfo());
  const ticketA = infoA.peers?.address ?? "";
  const ticketB = infoB.peers?.address ?? "";

  await bob.page.evaluate(
    (ticket) => window.peerNode.introduceTicket(ticket),
    ticketA,
  );
  await alice.page.evaluate(
    (ticket) => window.peerNode.connectTicket(ticket),
    ticketB,
  );

  const drawerRef = await alice.page.evaluate(() =>
    window.peerNode.createDrawer(),
  );
  const note1 = await alice.page.evaluate(
    (drawer) =>
      window.peerNode.createNote(drawer, "before-offline", "before offline"),
    drawerRef.drawer,
  );
  if (!note1) throw new Error("owner cannot create note before offline");

  // Request ciphertext hosting on the separate native host via the node XRPC surface.
  const requestId = Array.from({ length: 16 }, (_, i) => i + 1);
  const requested = await alice.page.evaluate(
    (args) =>
      window.peerNode.requestAnchoring({
        ticket: args.hostTicket,
        request: args.requestId,
        reference: args.drawerRef,
        expiresAtMs: Date.now() + 600_000,
        limits: { bytes: 256 * 1024, objects: 32, concurrent: 1 },
      }),
    { hostTicket: fixture.host_ticket, requestId, drawerRef },
  );
  expect(requested.anchorship.status).toBe("requested");
  const hostKey = requested.anchorship.counterparty;

  await expect
    .poll(
      async () => {
        const res = await alice.page.evaluate(
          (args) =>
            window.peerNode.getAnchorship({ host: args.hostKey, id: args.id }),
          { hostKey, id: requestId },
        );
        return res.anchorship?.status;
      },
      { timeout: 120_000 },
    )
    .toBe("active");

  const listed = await alice.page.evaluate(() =>
    window.peerNode.listAnchorships(),
  );
  expect(
    listed.anchorships.some(
      (entry) =>
        entry.anchorship.counterparty === hostKey &&
        entry.anchorship.status === "active",
    ),
  ).toBe(true);

  // Admit Bob and confirm both roster visibility and initial sync.
  const ownerRealmCard = await alice.page.evaluate(
    (drawer) => window.peerNode.realmCard(drawer),
    drawerRef.drawer,
  );
  const prepared = await bob.page.evaluate(
    (ref) => window.peerNode.prepareAdmission(ref),
    drawerRef,
  );
  await bob.page.evaluate(
    (card) => window.peerNode.introduceRealm(card),
    ownerRealmCard,
  );
  await alice.page.evaluate(
    (args) =>
      window.peerNode.welcomeRealm(args.drawer, args.ticket, args.prepared),
    { drawer: drawerRef.drawer, ticket: ticketB, prepared },
  );
  await expect
    .poll(
      () =>
        alice.page.evaluate(
          (args) => window.peerNode.admitMember(args.drawerRef, args.group),
          { drawerRef, group: prepared.group },
        ),
      { timeout: 60_000 },
    )
    .toBe(true);

  await expect
    .poll(
      () =>
        bob.page.evaluate(
          (drawer) => window.peerNode.holdsDrawer(drawer),
          drawerRef.drawer,
        ),
      { timeout: 120_000 },
    )
    .toBe(true);
  await expect
    .poll(
      () =>
        bob.page.evaluate((docId) => window.peerNode.readNote(docId), note1),
      {
        timeout: 120_000,
      },
    )
    .toBe("before offline");

  const roster = await alice.page.evaluate(
    (ref) => window.peerNode.listMembers(ref),
    drawerRef,
  );
  expect(roster.members.map((m) => m.standing).sort()).toEqual([
    "memberEdit",
    "owner",
    "relay",
  ]);

  // Stop Bob's worker and close its page while retaining Bob's OPFS browser context.
  await bob.page.evaluate(() => window.peerNode.stop());
  await waitForStatus(bob.page, "ok");
  await bob.page.close();

  // Alice writes a new note while Bob is completely offline.
  const note2 = await alice.page.evaluate(
    (drawer) =>
      window.peerNode.createNote(
        drawer,
        "while-reader-offline",
        "written while reader was offline",
      ),
    drawerRef.drawer,
  );
  if (!note2) throw new Error("owner cannot create note while reader offline");

  // Confirm the blind ciphertext host holds note2 before Alice closes.
  await expect
    .poll(
      async () => {
        const res = await alice.page.evaluate(async (docId) => {
          const response = await fetch(
            `/host/holds?doc=${encodeURIComponent(docId)}`,
          );
          return ((await response.json()) as { answer: string }).answer;
        }, note2);
        return res;
      },
      { timeout: 120_000 },
    )
    .toBe("yes");

  // Close Alice completely before Bob reopens.
  await alice.page.evaluate(() => window.peerNode.stop());
  await waitForStatus(alice.page, "ok");
  await alice.context.close();

  // Reopen Bob from OPFS storage with Alice gone; Bob recovers note2 from the host.
  const reopened = await bob.context.newPage();
  const bobReopenFailures = watchFailures(reopened);
  await reopened.goto("/?relay&peer");
  await waitForStatus(reopened, "ready");
  expect(
    await reopened.evaluate((docId) => window.peerNode.readNote(docId), note1),
  ).toBe("before offline");
  await expect
    .poll(
      () =>
        reopened.evaluate((docId) => window.peerNode.readNote(docId), note2),
      { timeout: 120_000 },
    )
    .toBe("written while reader was offline");

  await reopened.evaluate(() => window.peerNode.stop());
  await waitForStatus(reopened, "ok");
  await bob.context.close();
  expect([...alice.failures, ...bob.failures, ...bobReopenFailures]).toEqual(
    [],
  );
});
