# Drawer MVP design

## Intent

Prove that a real sandboxed `micro_lab` guest can manage shared Keyline drawers: create or join a drawer, invite another node, exchange encrypted notes, survive reload, and revoke a member. The guest uses cartridge permbinds, operator grants, live `micros.handles` / `awaitHandles`, and `dispatch.local`; it never receives an operator bridge or a raw capability.

The node changes sit at the bottom of `stack/claytxt-120-drawer-mvp`, based on `3e1e0e153` (`origin/stack/node-150-drawer-invites`, PR #538), so the nodules lane can take them over independently of the claytxt UI work.

## Goals

- Fix the browser invite path and exercise ADR 077 over XRPC rather than the test-only worker bridge.
- Add an explicitly unstable, whole-cartridge drawer-steward permission for the MVP.
- Generalize persistent peer dialing to realm/individual sessions and retain successful invite/admission targets across restart.
- Keep operator and guest-egress `MessagePort` origins distinct under ADR 052.
- Port claytxt onto Keyline drawers, `big_nodule_exec`, `wcmp_wasi`, and `big_node_web`.
- Build the `Lab → Drawers` guest UI and prove sharing, synchronization, reload, and revocation in isolated browser origins.

## Non-goals and anti-goals

- No final cartridge role taxonomy, bid-as-promise model, or per-drawer role improvements in this cut.
- No general programmable dialing policy, relay federation, offline inbox, or owner-offline member mesh.
- No pegboard, scrub-strip polish, `intxt_core` / `micro_review`, or ADR 059 Layers 4–7.
- No fabricated capabilities, operator-side guest calls, mock synchronization, or claims that a local write is synced.
- No global event bus. Record any concrete transient interaction that needs a Web Events-style API in the ledger instead.

## Approaches

### Drawer authority

1. **Split cartridge roles now** into owner, member manager, curator, and member. This is the coherent final direction, but changes the grant and permbind vocabulary broadly and would delay the MVP.
2. **A separate unstable drawer-steward superpower** (selected). A cartridge whose routine declares the permbind and whose operator granted it can create, join, invite, manage members, and read/write every drawer the node stands in. Existing per-drawer `#drawers` behavior remains unchanged.
3. **Invite management as an orthogonal global permission without document access** was rejected: the MVP needs the same Lab cartridge to manage notes as well as membership, and splitting that consent now adds machinery without proving another usage class.

The steward power remains capped by the node's actual Keyline standing. Dispatch method admission remains separately controlled by existing `#method` declarations and grants. The steward grant is the whole Lab micro, not one experiment.

Deferred to the ledger: role-based cartridge drawer access; whether a bid is a drawer promise auto-granted at the invite role; the current `Admin` ceiling; and the interaction between per-drawer grants and steward withdrawal.

### Reload and dialing

1. **Persist only node tickets** was rejected because the node identity individual has no drawer standing and cannot synchronize drawer content.
2. **Generalize the existing dial list to node and realm targets** (selected). A realm target contains the local individual, remote endpoint address, and remote contact card. Boot and disconnect redial use `(local, remote)` identity, with the existing backoff. Successful invite and admission dials record targets in node-local durable storage. Revocation removes the corresponding target.
3. **Program dialing from drawer datums** is deferred. It can later provide member-to-member and owner-offline synchronization, but needs write-visibility, relay-visibility, policy, and retention decisions.

The MVP therefore has an owner-centred persistent star. Browser nodes retain their Iroh endpoint key, so recorded addresses remain meaningful across reload.

### Browser composition

The operator shell keeps the existing `Origin::Page` port. A second guest-only port enters dispatch as `Origin::Remote` with anonymous requests refused; the guest always authenticates with its workload-bound capability through `big_nodule_exec::egress`. `clay_rt_wcmp` uses `wcmp_wasi::http`, restricted to `dispatch.local`, and strips any guest-supplied `authorization` header.

## Implementation parts

1. Finish and commit the pending manifestV2 and bounded guest-stdio work on `stack/claytxt-115-drawer-prep`.
2. Land focused node commits for browser invites, guest-origin ports, drawer steward, and generalized realm dialing.
3. Record and reload realm dial targets at the invite/admission boundary, with focused restart and revocation tests.
4. Cherry-pick the claytxt prep stack onto the node base; port `day_node`, `clay_node`, `clay_rt_wcmp`, `daytxt_web`, Cargo/Nix pins, and all three lockfiles.
5. Inject the current drawers/docs capabilities into guest drawer and document calls in `MicroEgress`; keep raw handles out of the guest.
6. Implement Lab drawer creation, invite issue/open/bid/admit, notes, member revocation, and truthful pending/denied/empty states.
7. Run native e2e and three-isolated-origin browser acceptance (owner, revoked peer, online positive-control peer), then record latency, bytes, CPU, and memory on the laptop.

## Acceptance

- An ungranted cartridge and a cartridge that did not declare the steward permbind are both denied.
- A steward-granted Lab can use a newly created or invite-joined drawer without a later per-drawer grant.
- Realm sessions redial after reload without operator peer-bridge calls.
- The peer sees a new note edit during a live session; after revocation and a subsequent edit it does not, while the online positive-control peer still does.
- Reload preserves local state and reconnects realm synchronization.
- The UI distinguishes missing authority, denial, empty content, local persistence, and observed peer synchronization. No bearer appears in the DOM, URL, or trace.
