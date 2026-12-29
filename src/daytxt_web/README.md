# Web

Web composition root for daytxt (ADR browser-guest-engine §7). Shared design tokens and
components live in [`../clay_dioxus_kit`](../clay_dioxus_kit/README.md); the engine-neutral composition runtime lives in
`../daytxt_core`. This shell selects the `wcmp` browser engine and fetches each
package's guest (the counter, the layout) as an asset during activation.

```sh
node x/daytxt-web.ts                # build, then serve on HOST:PORT
node x/daytxt-web.ts --build        # build only
pnpm -C src/daytxt_web run e2e      # headless-Chromium counter and layout round trips
```

`x/daytxt-web.ts` prepares every package's `<name>.component.wasm`, builds the
wasm32 host with isolated feature unification, runs `wasm-bindgen`, copies the
guest next to the host module, and serves the site. Bundle size is printed after
the build (raw + gzip) for the ADR §7 budget.

## Optional default mother node

An Iroh relay carries traffic. A mother node accepts an agreement to store encrypted drawer data without read access. **Connected** is a live node session, **Active** means the mother accepted hosting, and neither confirms delivery of an edit.

Claytxt can opt a site into hosting by setting `DAYTXT_DEFAULT_MOTHER_TICKET` to the mother's **public node ticket** (the endpoint plus its contact card) before a full `x/daytxt-web.ts` or `x/daytxt-release.ts build`. Direct `x/daytxt-site.ts` packagers pass `--default-mother-ticket "$DAYTXT_DEFAULT_MOTHER_TICKET"`. The worker ships this value publicly. Do not put a grant, invite, operator token or secret here. Changing the value requires a full rebuild; `--ui` and `--serve-only` do not change it. Neither links nor invitations can override it.

For Thursday use the mother-beta ticket for node `80e644c4aec10bcb2286a9565de3232dc0d32001211c95b1cd2a44fd36885eb6`. Use `RELAY_URL=https://euc1-1.relay.n0.iroh.link./` for development, or `DAYTXT_RELAY_HOST=euc1-1.relay.n0.iroh.link.` at release serving time. Iroh prints its relays with a final dot; the web node dials the undotted spelling anyway (the development server and the release server strip the dot), because Firefox drops a dotted policy source and will not match a dotted dial against an undotted one, while the undotted host reaches the same relay. Native nodes keep Iroh's dotted spelling untouched. Allow only HTTPS and WSS to this relay in addition to the site's existing sources. The development server otherwise starts a **local** relay. Without a ticket, the worker uses only the supplied relay, or stays offline when the site also omits `relay_url`.

The configured browser connects on startup and requests 30 days of hosting for eligible owned drawers, including existing ones at startup (16 MiB, 4,000 objects, 4 concurrent). The default drawer and private configuration are excluded. Settings → Node shows this device's default mother and matching requests. People separates mother nodes from members. Drawer Details shows the shared hosting identities; owners can also see requests from this device. An empty local list says nothing about requests elsewhere. The mother also keeps invitations and the profile a join request presents, for 30 days, so a link can be opened and asked on while the owner is offline. Someone still has to admit each request. If the mother does not answer, no link is made. Drawers it does not keep, such as the default one, can be invited to, but the owner must be online for the new member to get the contents.

## Local hosting check

Run in a test checkout in the development shell. The second run **rebuilds the development site** with a short-lived local ticket. Use an unused loopback port, run only this test, and rebuild normally afterwards. Do not pack the test build for release.

```sh
pnpm -C src/daytxt_web exec playwright test e2e/node.spec.ts e2e/people.spec.ts --workers=1
cargo build --locked -p big_node --example cipher_host_fixture
DAYTXT_TEST_MOTHER=1 DAYTXT_WEB_URL=http://127.0.0.1:4518 \
  pnpm -C src/daytxt_web exec playwright test e2e/people.spec.ts --grep 'a mother delivers' --workers=1
```

The proof uses independent browser profiles, no invitation tracing and no live beta. It closes the second browser page, saves a new note, asks the native fixture over stdin to check for nonempty encrypted history with no local readers, closes the owner, and only then reopens the second page. The final check stops the mother while Node settings stays open.
