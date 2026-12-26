# Web node settings and default mother handoff

Status: Approved, 2026-12-24. Owner: node lane. Target shell: `demo/claytxt-thursday` at `8f1643be0`.

## What the reader needs to know

After creating a drawer, I can tell whether my browser can reach the default mother node and whether that mother has accepted hosting for the drawer. These are independent facts. An active agreement is not evidence that a particular edit has arrived. An Iroh relay transports traffic; it does not host the drawer.

## Approaches

The node lane supplies node behavior, browser wiring, the inspector and targeted tests. Intxt owns its application and addresses. Claytxt owns the final integration and public build. Taking over the Intxt panel here would duplicate that lane's work.

Use a locked, in-process **Node** section beside **Node access** in Settings, following `src/daytxt_web/access.rs`. A separate top-level tool would add a competing navigation destination for a settings page. A guest would need access to operator-only data it must not receive. Use the existing Settings place, not a new route or a change to history. No new package to install.

## Reader experience

Example, with illustrative values:

```text
Settings / Node
  This device       a893…f210 · Persistent
  Default mother    80e6…5eb6 · Connected
                    Connect on startup · Automatic hosting on
  Transport         Iroh relay · euc1-1.relay.n0.iroh.link
  Drawer hosting    1 active · 1 requested
    b218…d101       Active
    d002…81bc       Requested
  Connections       Node · Outgoing · 80e6…5eb6
                    Drawer b218…d101 · Incoming · 3c77…8511
```

Use the shell's kit, theme tokens and labelled sections, compact on a phone. Report no network configured, no default mother, disconnected, no agreements, loading and unavailable separately. A failed read must not look like an empty list or a fresh connected state. Don't infer transport reachability from a configured URL, or a mother connection from a drawer session. No edits to settings in this slice.

## Drawer hosting

People lists current mother nodes separately from members. The drawer's live hosting role means encrypted storage without read access, not an accepted agreement. This drawer shows those shared identities. For an owned, non-default drawer, also show this device's matching requests, their state, expiry and limits. A mother detail matches the hosting proxy, not the transport or node key. A missing local request is not evidence that the drawer is unhosted. Leave direct invitations unchanged.

## Data boundaries

- Add the Settings section to the node-backed web catalog in `src/daytxt_web/shell.rs`. Use the operator port's typed `GetNodeInfo` and `ListAnchorships` calls. Refresh while mounted, one read cycle at a time; cancel on close. Do not add a background worker to every page.
- Match the configured mother by node ID and node-scoped session. Show requester agreements for that mother and current, visible, non-default drawers only. Match drawer sessions by local drawer, not by assuming the remote drawer device has the mother's node ID. Distinguish requested, active, ended and unknown states. Keep configured relays separate from session state.
- Only render the projected fields above. No raw ticket, invite, note, grant, unrelated realm, raw RPC dump or unfiltered error payload in the UI, history, logs or guest collections. Opening Settings must not create a drawer, request hosting or issue an invitation. Check the lazy configuration path behind `Store::records()` for this invariant.
- Keep ciphertext possession and denied-read proof on the mother CLI. No proof RPC, receipts or presence.

## Integration contract

Deliver an isolated patch series compatible with the pinned Claytxt tree, not a merge into the node stack. Preserve the node changes through `b680c9072`, including load fixes, CLI/status and browser support. Adapt boot dialing to `DialTarget::Node` (deduplicate by local and remote identity), move the peer settings into `day_node`, retain both hive tests and regenerate the API snapshot. Keep the node stack and unrelated worktree files intact.

The static site builder `x/daytxt-site.ts` should accept an opt-in public mother ticket at build time and embed it as the fourth argument to the node worker's `boot`. No ticket from query strings, invitations or a remote discovery service. Preserve the relay-only and offline configurations when omitted. For the demo use `mother-beta` and the matching euc1-1 Iroh relay. Document the exact packaging input and relay host for Claytxt, including the HTTPS/WSS allowlist; do not widen CSP. Development and automated tests must not contact the live beta by default.

## Evidence for Claytxt

1. Check the adapted native and browser node targets and peer tests, including disabled/default/self/host behavior and no duplicate requests on restart.
2. Exercise Settings in the web shell with no mother, with the test mother connected, then after creating a drawer and after disconnecting. Check scoped rows, updates without a reload, small-screen layout, theme inheritance and absence of sensitive fields.
3. Use separate browser profiles, not two tabs sharing the worker lock. Use existing Drawers and People & Sharing, admit the reader, disconnect the owner after a write reaches the test mother, then demonstrate a previously offline reader receives that write. Keep invitation traces off. Distinguish this controlled test from any live beta smoke test.
4. Hand off commit IDs, packaging instructions, test results and remaining gaps. No final integration, public deployment, or change to `intxt-relay.service`.
