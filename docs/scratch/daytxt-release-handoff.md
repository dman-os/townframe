# Daytxt rehearsal cut — 20 December 2026

> **How to deploy the site now:** [`src/infra/daytxt_web/README.md`](../../src/infra/daytxt_web/README.md).
> `x/daytxt-release.ts` builds and packs a release and `x/daytxt-deploy.ts` puts it on the cluster, with
> the headers, the relay setting and the file checks below built in. What is still only here: this
> cut's evidence, the checks to make by hand in a browser, and the state of the native relay node.

Status: Rehearsal handoff; static `daytxt-web` is buildable and hostable, native `relay` is not yet ready for hosting.
Owner: Claytxt lane (release build and handoff); Deployment agents own hosting, Nodules owns native relay admission.
Updated: 2026-12-21
Scope: Release artifacts, web headers/checks and the persistent native `relay` node for the Thursday 2026-12-24 technical demo.

**For deployment agents, not an audience release.** Source baseline:
`integration/intxt-forge-mvp` at `5a30c5f0658c3e99d476e00a0e8675797f66de83`, plus this lane's
pending release-blocker fixes in the build worktree (DWARF stripping, upgrade reconciliation and
native transport-relay configuration noted below). Two deployables: `daytxt-web` (static files)
and `relay` (one persistent native Daytxt node in relay mode). `relay` is **not** the Iroh
transport relay: browser and native nodes reach each other through an upstream hosted Iroh relay
configured per client. Do not build, package or deploy our own `iroh-relay`. There is no
application server, development fixture or persistent document replica in `daytxt-web`. Use a
stable HTTPS origin because browser storage belongs to that origin; keep rehearsal separate from
Thursday's public link until upgrade and rollback are proven. An existing browser can keep old
cartridges even after the site is replaced.

## Inputs

The unpacked release site is `release/site/` in the build worktree (26 files, 116,372,815 bytes),
and the deterministic archive is `release/daytxt-web-5a30c5f06.tar.gz` (30,975,873 bytes) with
`release/SHA256SUMS` beside it. Verify `sha256sum -c SHA256SUMS` from `release/` before unpacking;
check against these pins:

```text
f32284f84044f65aad3f54b4ce067ac27c13e09a1e1267774a181c40f0ad42cf  daytxt-web-5a30c5f06.tar.gz
17717b67a57b798c4433e2cd8be3d5e9987af4fe7bbd2f8042ef8146bd4e0a97  site/services/forges_nodule.wasm
```

The archive unpacks byte-for-byte to the 26-file site. `target/daytxt_web/site/` is the plain
`x/daytxt-web.ts --build` output and omits Forges when `BIG_NDK_TS_RUNTIME` is unset; the release
site was assembled with `x/daytxt-site.ts` using the cached production Forges service pair from
`/mnt/n1p3/mbx-cache/targets/v1/75fde79d1f45bd4f3270dfe07925de409ba6021bcabcc950c53f09afee79b237/daytxt_web/site/services/`.
Release storage must receive a copy (or the archive) before the worktree is retired; `release/`
is untracked.

Verify the host, worker, intended five micros, `services/index.json` and matching Forges
recipe/component. Reject test guests (`supplier`, `cards`, `trapper`); `counter` is one of the five
production micros. The Forges recipe is `forges` version `1.0.0`, handler digest
`z4rCkE45DPyPz2pFNnkrqKZoQtLVWzdosQhMkPXf8pjsz` and size 6,704,642 bytes. The five micros are:

```text
dayframe.counter   v1  1,584,966 bytes  fd37d1efd1d2f3387d27837b6ddcc49a19ab1cd64da5a2df1a0e7d41f370605c
dayframe.intxt     v1  2,059,557 bytes  caa3ebe1041558dd862108f8bb63420bebe466eea53c44343401a71bab8c2b13
dayframe.lab       v1  4,851,436 bytes  093d4082815f01c273de5710eeb41fa8d59babd236247e82058e210da40ba01b
dayframe.layout    v1  1,759,124 bytes  00eb33b13fbff361550da957243a740238dd204e102054836b60409527f54913
dayframe.theme-lab v1  2,412,852 bytes  1c8604e6d2805b1de3688860375f96f9fb1f9bbeb17d1d79c16c9a1c4725c104
```

All nine shipped Wasm files (host, node worker, core nodule, five micros and Forges) have no
`.debug_` sections; the `name`, `producers` and component metadata sections are preserved. Do not
serve the handoff directory, build worktree or relay binary/config as web assets.

### Rehearsal evidence (2026-12-20)

- `src/daytxt_web/e2e/intxt.spec.ts` passed on the static release site in phone-mode Chromium with
  controlled GitHub responses (24.1 s): denied → Intxt read grants → separate Forges network grant,
  open changes, change detail, empty repository and unavailable forge, no credential in requests.
- The returning-browser A→B→A proof passed on one origin with `no-store` (47.1 s). B added a Wasm
  custom section to Intxt and Lab (bumping `package_version` 1→2), and to Forges (bumping the
  service recipe `1.0.0`→`1.0.1` with matching handler digest/size). The returning profile fetched
  all three components on B and again on rollback to A, preserving enablement and the Intxt, Lab
  and Forges grants, with no package-install errors. The temporary proof spec was removed.
- `cargo nextest` passed `big_node`'s relay auto-mirroring test (relay selects the main inventory
  by itself, holds verified ciphertext and never the plaintext digest), `day_cli` blackbox
  `node_cases`/`in_process_cases` (including `peers relay` validation/dedup and help snapshots),
  plus the earlier `clay_node` upgrade/enablement/grants, `big_cabinet` relay-invite admission and
  cabinet conformance tests. Clippy on the affected native packages, `guardrails lint`,
  `guardrails api --all --check` and `guardrails doctor` passed; the only clippy output is
  pre-existing warnings in `day_cli`'s `record.rs` and `big_cabinet`'s unused `atproto-dasl`.
- The browser-sync rehearsal below still used the local upstream `iroh-relay` harness, not the
  hosted relay ingress or the persistent native Relay node.

## `daytxt-web`

Extract the site into an empty web root. `index.html` is at its root. Serve at `/` with HTTPS, JS
module MIME types, `application/json`, `text/css` and `application/wasm`. Return 404 on missing
assets, not an HTML fallback. Enable gzip or Brotli **including Wasm**, send `Vary:
Accept-Encoding`, and revalidate mutable URLs with content-based validators. The archive normalizes
timestamps; size and mtime alone are not safe validators. Do not mark fixed names immutable.

`fixture.json` is `{}` in the archive. That boots Intxt without peer transport. To enable peers,
serve the following override **after** verifying the upstream Iroh relay. Replace
`relay.example.org` here and in both CSP origins with the real host (include any non-default port).
Do not append `/relay`. This file is fetched by `node-worker.js`; setting an environment variable on
a static server does not change it. Record the override alongside the release digest. Never inject
an invitation or token.

```json
{"relay_url":"https://relay.example.org"}
```

The upstream Iroh transport relay must be healthy before the browser node can report ready. In the
local rehearsal with `iroh-relay` 1.5.0, forwarding only WSS `/relay` without HTTPS `/ping` left the
node unready for 120 s even though manual WebSocket probes negotiated `iroh-relay-v2`. Preserve
`Access-Control-Allow-Origin: *` on `/ping` for cross-origin browser probes. This is transport
only: it stores no deck and grants no membership.

Send the following headers on the document **and worker**. Omit the two relay sources for a
standalone site. The development server's HTTP/WS allowances are not a production TLS policy.

```text
Content-Security-Policy: default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; connect-src 'self' https://relay.example.org wss://relay.example.org https://api.github.com; img-src 'self' blob: data:; font-src 'self'; style-src 'self'; style-src-elem 'self'; style-src-attr 'unsafe-inline'; form-action 'none'; base-uri 'none'; object-src 'none'; frame-src 'none'; frame-ancestors 'none'; worker-src 'self' blob:; manifest-src 'self'
X-Content-Type-Options: nosniff
Referrer-Policy: no-referrer
```

### Release checks on `daytxt-web`

1. Check a fresh phone browser profile on the bare link without development flags. It must reach
   Lab and Intxt after explicit enablement and separate caller/network consent, and reopen after
   reload. Never pre-grant network or drawer permissions just to enable a micro. A fresh `/`
   currently starts with Layout disabled by design (`shell.spec.ts`); enabling Layout, Intxt and Lab
   manually leaves them enabled without granting access, but wait for each lifecycle save to
   finish before reloading (a label is not a persistence receipt). `?enable=all` seeds first
   admission only.
2. Confirm a forge read with separate consent for `api.github.com:443`; budget for a shared venue
   IP's anonymous GitHub quota.
3. Verify the delivered `fixture.json`, worker CSP, Wasm MIME and compressed responses. In a fresh
   profile check for `html[data-daytxt-node=connected][data-daytxt-ready]` and actual WSS upgrades.
4. Keep returns/upgrades evidence separate: a returning browser checks the installed cartridge
   version against the bundled package or service recipe and upgrades when it differs, preserving
   enablement and config grants. Any cut that changes a bundled component's bytes **must bump its
   `package_version` in the package sidecar or the service recipe `version`**; the version label
   is what triggers fetching and installing the new bytes. The operator upgrade path has a native
   regression test and the local browser A→B→A proof passed (see Rehearsal evidence); repeat the
   rollback check on the hosted origin with real profiles before reusing an audience origin.
   Never clear browser data to roll back: it holds identity and drawers.

## `relay`

At this cut the persistent native node is **not ready for hosting**. What exists:

- `day_node::PeerSettings.relays: Vec<String>` serializes as `peers.relays` in `node.json` and
  parses into `PeersConfig.relays` for the Iroh endpoint (`RelayMode::custom`), with validation at
  settings load. `day peers relay <url>` adds/deduplicates a validated transport relay URL without
  rewriting a serving node; `day peers ls` lists `bootstrap` and `relays`. This is client transport
  configuration only. `day node init --help` and the Relay standing below are the parts of this
  that are user-facing; the rest of relay operation is Nodules' lane (see below).
- `Relay` is an `InviteGrantRole`/`KnownInviteGrantRole` (`"relay"`) mapping to the drawer's Relays
  role at Read, matching `add_relay`. Drawer standing now exposes `Standing::Relay`, drawer access
  maps it to `DrawerAccess::Relay`, and the blob follower selects a relay drawer's main inventory
  once so a relay mirrors the drawer's ciphertext; native tests cover member admission, the
  standing/role mapping and membership-driven mirroring (including a relay verifying stored
  ciphertext without holding the plaintext digest).

Also missing before anyone can call `relay` hosted (Nodules' lane, deferred):

- Headless persistent node identity/keyring: `day_node` stores the identity seed in the platform
  keyring via `SecretStore::boot()`. A headless server needs a configured secret store; none has
  been proven on Mothership or in a pod. Do not generate a throwaway key per restart.
- Native invitation/admission CLI and mechanics (Nodules owns these): there is no `day` command yet
  to admit a relay to a drawer or accept a relay invite; the service methods and tests exist. A
  node initialized with `day node init --relay` still needs an invitation or owner action before it
  mirrors any drawer.
- Restart/redial and blob mirroring through a real ingress, and cross-network native ↔ browser
  document sharing through the upstream hosted transport relay, are **not** proven here. Nodules
  owns the relay side; the native ↔ browser document share is exercised by the Slides work.

**Deferred to Nodules (2026-12-21).** Relay hosting is Nodules' lane until their relay work
lands; Claytxt does not configure, deploy or rehearse the relay node. A relay does not dial anyone:
it has no bootstrap peers and does not add transport relays for dialing, so `day peers relay` is
for user nodes that reach peers through the hosted transport relay, not for the relay node. What
this lane already showed natively: a node admitted in a drawer's Relays role selects the drawer's
main inventory by itself and fetches and verifies the drawer's ciphertext (`big_node`'s relay
mirroring test). Still Nodules' to deliver before anyone hosts a relay: headless persistent identity
(the identity seed lives in the platform keyring), the invitation/admission CLI for relay
membership, and restart/ingress behaviour.

Intended shape once that lands: one supervised native process in relay mode on persistent storage,
not the Iroh transport relay. Keep the node directory, `node.json` (0600), `node.sqlite`, `repo/`
and `blobs/` on persistent storage and preserve the identity across restarts. User nodes add the
relay's endpoint ticket with `day peers add <ticket>` and reach it through the hosted transport
relay with `day peers relay https://relay.example.org`. Inspect standing with `day drawers ls`; a
relay drawer reports `relay`.

## Before promotion

1. Establish real browser transport through the hosted Iroh relay with `/healthz` and `/ping`
   through ingress (the latter with the site Origin header), inspect delivered `fixture.json`,
   worker CSP, Wasm MIME and compressed responses, and in a fresh phone profile check
   `html[data-daytxt-node=connected][data-daytxt-ready]` plus actual WSS upgrades.
2. At a fresh `/`, open Settings → Micro lifecycle. Enable `dayframe.layout`, `dayframe.intxt` and
   `dayframe.lab`, waiting for each save/Disable control before reloading. Open Layout → Intxt.
   Confirm denial; grant Intxt's reads, confirm networking is still denied, then separately grant
   Forges `api.github.com:443` under Node access. Check a public list and a change's commit/file
   counts. No preset grants.
3. Check Lab → Drawers with independent devices or profiles. A second tab on the same origin waits
   for the first node's lock. Exercise consent, invitation, admission, edit, reload and revocation.
   Do not log invite links or capture traces. The local test used editable peers, not read-only
   audience invitations. Native ↔ browser and a physical phone remain separate gates.
4. Rehearse restart and rollback. Switch the entire site, config and headers together, retaining the
   previous verified set. If relay failure prevents startup, serving `{}` again and reloading is a
   standalone fallback, **not** a sync test. Recheck fresh and returning profiles. Reverting files
   does not revert installed node cartridges, so version bumps and rollback need explicit
   preservation of drawers, grants and disablement before reusing an audience origin.
