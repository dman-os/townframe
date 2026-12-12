# Drawers on Keyline: an explainer

Status: research input for the drawer redesign (nodules lane, 2026-12-01). Nothing here is decided.
Owner: the nodules lane.
Updated: 2026-12-03
Scope: Keyline's authority graph and the drawer design derived from it; input to ADR 073.
Sources: upstream keyhive `design/keyline/README.md` and `patterns.md` (read from our fork's clone at
`~/scratch/keyline-keyhive`), `docs/wiki/drawer.md` ("Arch"), ADRs 066/067, the operator's notes of
2026-12-01. Diagrams use the rain notation from Keyhive lab notes 07/08
([downpour](https://github.com/inkandswitch/downpour)); paste any block into
<https://inkandswitch.github.io/rain/> to see it drawn.

## 1. The five facts that decide everything

1. **Every node is just an Ed25519 key.** Individuals, groups, documents and "roles" look identical;
   nothing in a certificate says what kind of thing a key is.
2. **A delegation is `issuer` → `audience`, about a `subject`, at a power** (`relay < read < edit <
   admin`). Its subject scopes which routes it can take part in.
3. **Liveness is late-bound.** A delegation is live only while its issuer still has standing over its
   subject. Remove someone and everything they issued dies, with no revocation naming it. Re-add the
   same key and it all comes back.
4. **Admin reach only grows.** Everything a key ever held Admin over stays in its "reach" forever, and
   an ex-admin can still sign revocations over that reach (never grants). The fix is to *rotate the
   role*: mint a fresh role node and move the roster to it.
5. **A replica of `S` holds `closure(S)`:** every key that ever had standing over `S`, plus every
   certificate about those keys. Closures only grow. This is the privacy boundary.

## 2. Role nodes

A **role** is a key you mint, grant authority *to* (a *supply*), and grant authority *over* (its
*memberships*). Its own key signs its creation edges once and is then thrown away; the role never
signs again. Members reach whatever the role reaches.

```rain
title A role
principals: Doc, Owners, Dan, Members, Alice, Bob
(Doc)-[edit(Doc)]->(Owners)            : root edge, Doc rooted at Edit
(Owners)-[admin(Owners)]->(Dan)        : root role: Dan runs Owners
(Members)-[admin(Members)]->(Dan)      : creation: Dan runs Members (key then discarded)
(Dan)-[edit(Doc)]->(Members)           : supply: Members gets Edit over Doc
alice: (Dan)-[admin(Members)]->(Alice) : membership: Alice joins Members
(Dan)-[admin(Members)]->(Bob)          : membership: Bob joins Members
(Bob)=[[edit]]=>(Doc)                  : Bob edits through Members
```

**How many roles can a drawer have?** As many as it wants: a role is one key plus its creation edges,
and nothing in Keyline counts them. What costs something is *closure size* (every role on a route to a
document is in that document's closure, with its whole roster) and *rotation* (each rotation re-issues
the role's supplies and its roster: O(roster)).

**What roles buy us**, mapped to the drawers wiki's "agent-groups drawer" (which is exactly this):

| Role | Holds | Purpose |
|---|---|---|
| Collection | Edit over each document in the drawer (supplies) | "the documents in this drawer" |
| Readers | Read membership in Collection | read the drawer |
| Writers | Edit membership in Collection | write the drawer |
| Roster admins | Admin over Readers and Writers (not over Collection) | add and remove people |
| Relay | Relay membership in Collection | a sponsoring relay serves it |

Admin over a *role* lets you manage who is in it; it never puts the documents in your admin reach as
long as the role holds at most Edit over them. That is the property that makes rotation work.

## 3. Flatness (what "flat" means)

A role is **flat** when its Admin memberships name only individuals, and **nested** when one of them
names another role. Nested means every admin of the upstream role, ever, holds Admin over the child
forever (admin reach only grows), even after rotation upstream. Flat means the parent controls the
child only wholesale: it can cut the supply and re-supply a successor, but it never enters the child's
roster.

For drawers: a parent drawer's roster admins should NOT be Admin members of a child drawer's roles.
Parent → child goes through an *Edit-level* (transit) membership: parent members reach the child's
documents, nobody gets permanent Admin reach inside the child. Keyline's own argument is that flat
roles also keep closures small, because a closure follows Admin edges upward.

## 4. The steward (the operator's realm key)

One permanent key owns many documents; the people (here: devices) who run them change.

```rain
title A user's steward and devices
principals: Doc, Steward, Officers, Laptop, Phone
(Doc)-[edit(Doc)]->(Steward)                 : each doc is rooted at Edit in the steward
(Officers)-[admin(Officers)]->(Laptop)       : creation: Laptop runs Officers
(Steward)-[edit(Steward)]->(Officers)        : the steward supplies Officers (transit, Edit)
phone: (Laptop)-[admin(Officers)]->(Phone)   : Laptop adds Phone
(Phone)=[[edit]]=>(Doc)                      : Phone edits the doc
(Laptop)-<revoke>-x[phone]                   : Phone is lost; Laptop removes it
```

- Documents rooted at **Edit** in the steward: nobody ever holds Admin over a document, so no third
  party can revoke its root edge and brick it.
- The steward key is the only thing that cannot rotate. It lives in the realm keyring (cold, shared,
  local-first) and is used only to (re)supply the Officers role, i.e. to admit devices. That is the
  operator's "context key signs device additions".
- Rotating devices is one revocation by the steward and a fresh `Officers′`: O(devices).
- **Per user:** each user has their own steward(s) for their own devices. A layer above (day_node,
  DID-level) correlates stewards to DIDs. That correlation must stay off the graph (section 7).

## 5. Documents in several drawers, and who signs the supply

A document joins a drawer by a **supply**: `Edit(Doc)` to the drawer's Collection role. Somebody has
to sign that supply, and fact 3 says it lives exactly as long as its signer's standing over the doc.

```rain
title One document, two drawers
principals: Doc, Steward, Officers, Laptop, Work, Family
(Doc)-[edit(Doc)]->(Steward)               : Laptop's user creates the doc
(Officers)-[admin(Officers)]->(Laptop)     : Laptop is the user's device
(Steward)-[edit(Steward)]->(Officers)      : devices act for the steward
w: (Laptop)-[edit(Doc)]->(Work)            : Laptop adds the doc to the Work drawer
f: (Laptop)-[edit(Doc)]->(Family)          : and to the Family drawer
```

Here both supplies are signed by Laptop. If Laptop leaves Officers, both supplies die and the
document silently leaves both drawers until a surviving device re-issues them (a fresh certificate
with `citation`; revival by re-adding Laptop's key is the hazard Keyline warns about). Options, for
the design discussion:

1. **Devices sign supplies; removal re-issues them.** Cost: O(supplies the removed device signed),
   paid by a surviving device. Cheap keys, more bookkeeping, and a window where the document is out of
   its drawers.
2. **The steward signs supplies.** Supplies then survive any device change. Cost: the steward key is
   used for every add-to-drawer, so it can't stay cold (it's in the shared keyring, unlocked on any of
   the user's devices). This contradicts "the realm key only signs device additions".
3. **A per-user long-lived "supplier" key in the keyring**, distinct from the steward: signs supplies
   only, rotated rarely. Middle ground; one more key per realm.

This is the operator's question "is the document-to-drawer grant going through a steward or a user
control key, so grants by removed admins can be rotated". Keyline's answer is structural: whoever
signs is whose standing the grant rides on; only a key that outlives devices makes grants that outlive
devices.

**Adding a document you don't own:** you can only supply up to what you hold. A supply signed by a
member of drawer A, into drawer B, rides that member's standing in A (the wiki's "if it loses access to
the drawer it first derived authority from, the delegations it signed are lost with it"). Same
mechanics, same options.

## 6. Removing an admin, and rotation

```rain
title Removing a roster admin durably
principals: Doc, Collection, Admins, Dan, Bob, Admins2
(Doc)-[edit(Doc)]->(Collection)          : the drawer holds the doc
(Admins)-[admin(Admins)]->(Dan)          : Dan runs the roster
bob: (Dan)-[admin(Admins)]->(Bob)        : Bob becomes a roster admin
(Dan)-<revoke>-x[bob]                    : Bob is removed; he can still sign revocations over his reach
(Admins2)-[admin(Admins2)]->(Dan)        : so mint Admins′ and re-roster the survivors
```

Removing Bob from a role is not durable against griefing until the role is rotated (fact 4). Rotation
re-issues the role's supplies and roster, O(roster). It escapes Bob only if the role held at most Edit
over everything it was supplied into: another reason documents are rooted and supplied at Edit.

## 7. Privacy: what a drawer's relays learn

A relay serving drawer D holds `closure(D)`: every key that ever had standing over D (its roles, their
members' per-realm device keys, the steward) and every certificate about them. So:

- **Unlinkability rule:** no key unique to one person may have standing over two realms. Per-realm
  stewards and per-realm device keys satisfy it.
- **Sponsorship:** each drawer grants the home relay Relay directly (the relay's key is shared by
  thousands of users, so it links nothing). The "drawer of drawers" becomes encrypted content at the
  home relay, never an authority edge into the drawers.
- **DIDs, trust vendors, reputation** are claims presented off-graph (over the connection or in a
  request ticket), never graph nodes with standing.

## 8. Questions for the redesign

1. Who signs supplies: devices, the steward, or a supplier key (section 5)?
2. Is every drawer an agent-groups drawer (roles always), retiring single-document and self-group
   drawers? Keyline's patterns argue for "memberships as the only shape".
3. Realms: one steward per drawer, or per realm owning several drawers (child drawers sharing a realm)?
   Is that an application policy, as the operator suggested?
4. How does the cabinet's roster (an Automerge datum list today) relate to Keyline memberships? Is the
   roster derived from the graph (the operator recalls a Keyline-native roster discussed with the
   authors)?
5. Parent → child drawers as Edit transit memberships (flat), never Admin.
