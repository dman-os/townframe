# intxt, the first application

One panel that opens on the sessions shared with intxt, with View source over the accepted
public records, and can also browse the open changes of a repository on a forge. The Sessions
view is a read-only reader for the Thursday session review
([the MVP ledger](../../docs/scratch/intxt-mvp-ledger.md)). **Pull requests** in the panel's bar
opens the forge browser and **Sessions** returns. The browser is not mounted, and reads nothing
from the forge, until it is first opened; after that both views stay mounted and keep their
place. A list of one intxt stays a list: nothing opens by itself.

Browsing changes is delivery step 1 of
[`docs/scratch/intxt-forge-mvp.md`](../../docs/scratch/intxt-forge-mvp.md): browse, without any
intxt existing first. Looking at a change records nothing: no intxt, no Cabinet copy, no link
back to the forge.

## How it reaches a forge

intxt holds no network access and no forge token. Each read is its own call to `dispatch.local`,
which the host binds to the handles the operator's grants give it:

```text
intxt guest ─ dispatch.local ─ forges service (nodule, QuickJS) ─ #net ─ api.github.com
```

The two procedures are `org.example.forges.listPullRequests` and
`org.example.forges.getPullRequest`, typed in [`protocol.rs`](protocol.rs) against the Lexicons
the service publishes ([`src/forges_nodule/src/lexicons.ts`](../forges_nodule/src/lexicons.ts)).

## Setup, and the operator bridge

The web shell installs two things on this device's node at boot, and grants neither:

- the bundled intxt package, as a cartridge declaring one `#method` permbind per forge read
  (`micro_intxt_manifest::node_access()`);
- the bundled `forges` service, through its recipe and component (`services/index.json`).

The operator consents in **Settings → Node access**, which is the only bridge. Browsing pull
requests needs intxt's two forge reads and "Grant forges everything it declares" (the service's
network permbind), and no drawer. Reading shared sessions needs neither (see below). "Grant
dayframe.intxt everything it declares" grants the forge and Cabinet reads together, but no
drawer: a drawer is always granted by name. intxt needs no steward grant.

## Reading shared sessions

The Sessions view calls three Cabinet reads on the node (`listDrawers`, `readDatums`,
`listDatums`) and reads the public intxt records (`title`, `body`, `agentSession`,
`promptTurn`, `sessionEntry`, `gitCommitEntry`, `gitCommit`, and published patch blobs) only
inside the intxt drawers the operator grants it by name. The shell also installs intxt's record
schemas on a fresh browser node so it can decode shared records and patch blobs. On a reader
device, grant the three reads and the specific drawer in **Settings → Node access**; no operator
handle or `doc_cap` reaches the guest. The reader writes nothing, shows missing records as gaps
rather than empty success, labels links written by the agent as authored text, and offers View
source for the exact accepted records it read. A private capture drawer is never copied whole:
the publisher explicitly selects a public excerpt and patch, audits the serialized records, and
shares only that projection document into the intxt drawer.

A turn is drawn in the order it was recorded, messages and tool calls together:

- **A stated intent** (a message of kind `intent`) is a heading that closes over the steps after it,
  up to the next one. It is the agent's own claim and is labelled so. A turn without any is a plain
  list.
- **A tool call** shows the tool's name, its title, how long it took, what it was called with field
  by field, its output and the changes the tool reported.
- **What is absent says why.** *Withheld by the author* lists what the author left out when
  publishing; *The agent's tool reported no …* is what the recording never had. The two are never
  shown alike, and neither is a gap, which is a record this reader could not read.

## What the panel says when a read does not answer

| State | What is shown |
|---|---|
| a Cabinet read or the drawer is not granted | *Not granted yet*: open Settings, then Node access, and grant the three intxt reads and the one drawer joined |
| the granted drawers hold no intxt yet | *No shared intxts here yet*: check the same grants, and refresh in case it is still arriving |
| intxt's own forge read is not granted | *Not granted yet*: grant it in Settings, under Node access |
| the forge service holds no network grant | *Forge access not granted* |
| the forge would not serve an anonymous read | *Access denied* |
| the forge cannot be reached, or the node does not answer | *Forge unavailable* / *Node unavailable* |
| the repository has no open change | *No open changes in owner/name.* |

Only these strings reach the panel: a transport or domain error can carry an untrusted reply
body, so neither its `Display` nor its `Debug` form is shown.

## Evidence

[`src/daytxt_web/e2e/intxt.spec.ts`](../daytxt_web/e2e/intxt.spec.ts) opens the panel on a phone
viewport (390×844, touch) in the real webnode shell, with GitHub served by a fixture, and walks
each state in order:

1. **Sessions, nothing granted.** The panel opens on the shared sessions: *Not granted yet*, with
   the three intxt reads and the drawer to grant and no mention of the forge. The forge browser is
   not in the page, and no request left for the forge.
2. **Pull requests, nothing granted.** The forge browser's first listing is refused before anything
   reaches the forge: its own *Not granted yet*, and still no request.
3. **intxt granted, the forge service not.** *Forge access not granted*, and still no request: the
   two are different things to grant, and the panel says which is missing.
4. **Granted.** The open changes of `dman-os/townframe` arrive, and opening #563 shows its branches
   at their revisions, `3 commits · 3 files` and its body. The forge was read for the listing, the
   change, its commits and its files, and then the head again by the repository's own id.
5. **Empty.** A repository with no open change answers *No open changes in dman-os/empty.*
6. **Unavailable.** A forge that cannot be reached answers *Forge unavailable*, and nothing is shown
   as if it were empty.

No request carried an `authorization`, `cookie` or `x-nodule-capability` header, and the page
raised no errors.

The site is built with `BIG_NDK_TS_RUNTIME` set, which is what bundles the forge service into it
(see [the kit's runtime README](../big_ndk_ts/runtime/README.md)). A site built without it ships no
service at all, so intxt has nothing there to call: **Pull requests** answers *Node unavailable*, and
the walk stops at step 3.
