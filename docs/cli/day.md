# Command-Line Help for `day`

This document contains the help content for the `day` command-line program.

**Command Overview:**

* [`day`↴](#day)
* [`day node`↴](#day-node)
* [`day node init`↴](#day-node-init)
* [`day node pin-credentials`↴](#day-node-pin-credentials)
* [`day node start`↴](#day-node-start)
* [`day node stop`↴](#day-node-stop)
* [`day node status`↴](#day-node-status)
* [`day carts`↴](#day-carts)
* [`day carts dev-takeover`↴](#day-carts-dev-takeover)
* [`day peers`↴](#day-peers)
* [`day peers add`↴](#day-peers-add)
* [`day peers ls`↴](#day-peers-ls)
* [`day drawers`↴](#day-drawers)
* [`day drawers ls`↴](#day-drawers-ls)
* [`day drawers members`↴](#day-drawers-members)
* [`day invite`↴](#day-invite)
* [`day invite issue`↴](#day-invite-issue)
* [`day invite open`↴](#day-invite-open)
* [`day invite submit`↴](#day-invite-submit)
* [`day invite ls`↴](#day-invite-ls)
* [`day invite admit`↴](#day-invite-admit)
* [`day invite reject`↴](#day-invite-reject)
* [`day invite close`↴](#day-invite-close)
* [`day grants`↴](#day-grants)
* [`day grants pending`↴](#day-grants-pending)
* [`day grants accept`↴](#day-grants-accept)
* [`day grants decline`↴](#day-grants-decline)
* [`day grants list`↴](#day-grants-list)
* [`day grants revoke`↴](#day-grants-revoke)
* [`day dump`↴](#day-dump)
* [`day dump node`↴](#day-dump-node)
* [`day dump drawer`↴](#day-dump-drawer)
* [`day dump doc`↴](#day-dump-doc)
* [`day dump grants`↴](#day-dump-grants)
* [`day dump carts`↴](#day-dump-carts)
* [`day exec`↴](#day-exec)
* [`day completions`↴](#day-completions)

## `day`

**Usage:** `day [OPTIONS] <COMMAND>`

Exit codes:
- 0: success
- 1: failure, the command could not do what was asked (the error is on stderr)
- 2: usage error, the arguments were not understood
- 3: no server running (`day node status`, which still reports what it found)

Output goes to stdout and diagnostics to stderr. Only `day node start` logs as it serves;
the other commands show warnings, and RUST_LOG overrides the level. Colour is used on a
terminal unless NO_COLOR is set.

###### **Subcommands:**

* `node` — Set up, run, stop and inspect the node
* `carts` — Installed cartridges
* `peers` — Manage the peers the node's server dials at start
* `drawers` — The drawers this node holds a realm in
* `invite` — Issue, preview and manage drawer invites and bids
* `grants` — What cartridges may reach, and the requests they make for more
* `dump` — Raw debug view of what the node holds, as JSON
* `exec` — Execute an operation through the node's dispatch router and print the JSON answer
* `completions` — Generate shell completions

###### **Options:**

* `--node <DIR>` — The node's directory



## `day node`

Set up, run, stop and inspect the node

**Usage:** `day node <COMMAND>`

###### **Subcommands:**

* `init` — Set up a new node directory with a fresh identity
* `pin-credentials` — Verify and pin a legacy node's existing Linux credential backend
* `start` — Serve the node on its socket in the foreground until SIGTERM or Ctrl-C
* `stop` — Stop the background server and return once it has exited
* `status` — Show the node's id, how it was reached, and what it runs (exit status 3 when no server is serving it)



## `day node init`

Set up a new node directory with a fresh identity

**Usage:** `day node init [OPTIONS] [DIR]`

###### **Arguments:**

* `<DIR>` — The directory to create the node in (default: the --node directory)

###### **Options:**

* `--relay` — Run the node as a relay: it accepts any peer and mirrors the drawers it is made a member of
* `--json` — Print JSON instead of text



## `day node pin-credentials`

Verify and pin a legacy node's existing Linux credential backend

**Usage:** `day node pin-credentials <BACKEND>`

###### **Arguments:**

* `<BACKEND>` — Backend holding this node's identity: secret-service or systemd-creds



## `day node start`

Serve the node on its socket in the foreground until SIGTERM or Ctrl-C

With `--bg` the node is served by a background server instead, and the command returns once it is serving; a server that is already running is left alone.

**Usage:** `day node start [OPTIONS]`

###### **Options:**

* `--bg` — Serve from a background server and return once it is serving



## `day node stop`

Stop the background server and return once it has exited

**Usage:** `day node stop`



## `day node status`

Show the node's id, how it was reached, and what it runs (exit status 3 when no server is serving it)

**Usage:** `day node status [OPTIONS]`

###### **Options:**

* `--json` — Print JSON instead of text



## `day carts`

Installed cartridges

**Usage:** `day carts <COMMAND>`

**Command Alias:** `cart`

###### **Subcommands:**

* `dev-takeover` — Dev hook: run an installed dev build AS another installed cartridge, to test it against real data



## `day carts dev-takeover`

Dev hook: run an installed dev build AS another installed cartridge, to test it against real data

The dev build takes over the slot: it runs under the original's actor with its data, its drawer grants in full and the method grants it asks for that the original's own code asked for too. Nothing else does this: routing a method to another provider (`org.example.daybook.nodules.setMethodRoute`) leaves each provider its own data and grants. The node refuses unless its node.json sets `dev.allow_slot_takeover`, and the dev build must not be enabled on its own.

**Usage:** `day carts dev-takeover [OPTIONS] <SLOT>`

###### **Arguments:**

* `<SLOT>` — The cartridge whose slot is taken over, as `<did>/<name>`

###### **Options:**

* `--by <BY>` — The installed cartridge that runs as the slot
* `--clear` — End the takeover: the slot runs its own install again



## `day peers`

Manage the peers the node's server dials at start

**Usage:** `day peers <COMMAND>`

**Command Alias:** `peer`

###### **Subcommands:**

* `add` — Add a peer to the server's bootstrap list: it is dialed as soon as the server starts
* `ls` — List the bootstrap peers and, when a server is serving, who it is connected to



## `day peers add`

Add a peer to the server's bootstrap list: it is dialed as soon as the server starts

**Usage:** `day peers add <TICKET>`

###### **Arguments:**

* `<TICKET>` — The peer's endpoint ticket, as `day node status` prints it under `address`



## `day peers ls`

List the bootstrap peers and, when a server is serving, who it is connected to

**Usage:** `day peers ls [OPTIONS]`

###### **Options:**

* `--json` — Print JSON instead of text



## `day drawers`

The drawers this node holds a realm in

**Usage:** `day drawers <COMMAND>`

**Command Alias:** `drawer`

###### **Subcommands:**

* `ls` — List the drawers this node holds a realm in
* `members` — Show a drawer's roles



## `day drawers ls`

List the drawers this node holds a realm in

One drawer per line: its id, how this node stands in it (`owner`, `member read`, `member edit`, or `lapsed` once it lost standing), and `default` for the node's default drawer. A drawer whose admission has not arrived yet is not listed.

**Usage:** `day drawers ls [OPTIONS]`

###### **Options:**

* `--json` — Print JSON instead of text



## `day drawers members`

Show a drawer's roles

One role per line, read from the drawer's descriptor: the role's name and the key of the keyhive group that plays it. Who is in a role is the graph's to say; a member is admitted by the group of their realm.

**Usage:** `day drawers members <DRAWER>`

###### **Arguments:**

* `<DRAWER>` — The drawer's id, as `day drawers ls` prints it



## `day invite`

Issue, preview and manage drawer invites and bids

Use `day invite issue DRAWER --output private.link` and share the file privately. Preview with `day invite open < private.link` before submitting a bid. Never put a bearer link on the command line. Both nodes need a running `day node start` with a `peers` section in node.json for direct delivery. An empty object (`"peers": {}`) enables the endpoint without configuring bootstrap peers. There is no offline delivery.

**Usage:** `day invite <COMMAND>`

###### **Subcommands:**

* `issue` — Issue a drawer invite and write the bearer link to a new private file
* `open` — Preview the invite without bidding: `day invite open < private.link`
* `submit` — Bid for access: `day invite submit < private.link`
* `ls` — List invites, pending bid ids and decisions for a drawer
* `admit` — Admit a pending bid at the invite's role, or override it with --role
* `reject` — Reject a pending bid by the ids from `day invite ls`
* `close` — Close an invite without revoking existing admissions



## `day invite issue`

Issue a drawer invite and write the bearer link to a new private file

Use a trusted directory and share the file privately. Only the invite id goes to stdout. Anyone with the file can preview the notice and bid, not join automatically. Keep the issuing node serving with peers enabled so invitees can reach it.

**Usage:** `day invite issue [OPTIONS] --output <FILE> <DRAWER>`

###### **Arguments:**

* `<DRAWER>` — The target drawer id from `day drawers ls`

###### **Options:**

* `--output <FILE>` — New file for the link (mode 0600; no overwrite or stdout)
* `--role <ROLE>` — Standing granted on admission

  Default value: `read`

  Possible values: `read`, `edit`, `curator`, `member-manager`

* `--title <TITLE>` — Title visible to every link holder
* `--summary <SUMMARY>` — Additional detail visible to every link holder
* `--expires-at <EXPIRES_AT>` — Expiration time, e.g. 2030-01-01T00:00:00Z



## `day invite open`

Preview the invite without bidding: `day invite open < private.link`

Reads one bare link or fragment URL from non-terminal stdin. Never paste it into a command line. The issuer must be reachable for the initial sync.

**Usage:** `day invite open`



## `day invite submit`

Bid for access: `day invite submit < private.link`

Reads one bare link or fragment URL from non-terminal stdin. Each submission makes a fresh bid, not a grant. Keep this node reachable for admission delivery.

**Usage:** `day invite submit [OPTIONS]`

###### **Options:**

* `--display-name <DISPLAY_NAME>` — Unverified name to show the managers reviewing this bid



## `day invite ls`

List invites, pending bid ids and decisions for a drawer

Use the issuing node: other managers may not have synced the bids. Display names are unverified; check the bid id with the invitee before admitting them.

**Usage:** `day invite ls <DRAWER>`

###### **Arguments:**

* `<DRAWER>`



## `day invite admit`

Admit a pending bid at the invite's role, or override it with --role

Use the drawer, invite and bid ids from `day drawers ls` and `day invite ls`. The grant commits locally. Delivery is best effort and requires a reachable invitee.

**Usage:** `day invite admit [OPTIONS] <DRAWER> <INVITE> <BID>`

###### **Arguments:**

* `<DRAWER>`
* `<INVITE>`
* `<BID>`

###### **Options:**

* `--role <ROLE>`

  Possible values: `read`, `edit`, `curator`, `member-manager`




## `day invite reject`

Reject a pending bid by the ids from `day invite ls`

**Usage:** `day invite reject <DRAWER> <INVITE> <BID>`

###### **Arguments:**

* `<DRAWER>`
* `<INVITE>`
* `<BID>`



## `day invite close`

Close an invite without revoking existing admissions

**Usage:** `day invite close <DRAWER> <INVITE>`

###### **Arguments:**

* `<DRAWER>`
* `<INVITE>`



## `day grants`

What cartridges may reach, and the requests they make for more

**Usage:** `day grants <COMMAND>`

**Command Alias:** `grant`

###### **Subcommands:**

* `pending` — List the requests waiting for an answer
* `accept` — Say yes to a request
* `decline` — Say no to a request
* `list` — List what cartridges may do, all of them or one cartridge's
* `revoke` — Take back one answer



## `day grants pending`

List the requests waiting for an answer

One per line: its id, the cartridge, what it asks and when. Requests live in the running node's memory, so this needs the node running (`day node start`).

**Usage:** `day grants pending [OPTIONS]`

###### **Options:**

* `--json` — Print JSON instead of text



## `day grants accept`

Say yes to a request

Without `--once` the answer is kept, follows you to your other devices, and can be taken back with `day grants revoke`.

**Usage:** `day grants accept [OPTIONS] <REQUEST>`

###### **Arguments:**

* `<REQUEST>` — The request's id, as `day grants pending` prints it

###### **Options:**

* `--once` — Only this time: until the node is next started, and written nowhere
* `--drawer <DRAWER>` — For a request about a drawer that names none: the drawer to allow



## `day grants decline`

Say no to a request

The cartridge is not asked about the same thing again until the node is next started.

**Usage:** `day grants decline <REQUEST>`

###### **Arguments:**

* `<REQUEST>` — The request's id, as `day grants pending` prints it



## `day grants list`

List what cartridges may do, all of them or one cartridge's

**Usage:** `day grants list [OPTIONS] [CARTRIDGE]`

###### **Arguments:**

* `<CARTRIDGE>` — Only this cartridge's answers, as `<did>/<name>`

###### **Options:**

* `--json` — Print JSON instead of text



## `day grants revoke`

Take back one answer

Takes effect on the cartridge's next action.

**Usage:** `day grants revoke <CARTRIDGE> <GRANT>`

###### **Arguments:**

* `<CARTRIDGE>` — The cartridge, as `<did>/<name>`
* `<GRANT>` — The answer to take back, as `day grants list` prints it: `drawer:<id>`, `cartridge:<id>`, `net:<host[:port]>`, `method:<nsid>` or `authority:<prefix>`



## `day dump`

Raw debug view of what the node holds, as JSON

**Usage:** `day dump <COMMAND>`

###### **Subcommands:**

* `node` — Everything: node info, installed cartridges and their grants, and every drawer the node holds a realm in with its documents and their datums
* `drawer` — One drawer: its descriptor, members, documents and their datums
* `doc` — One document's datums, or one datum by key
* `grants` — What cartridges may do: every grant of every cartridge
* `carts` — Installed cartridges and their nodules



## `day dump node`

Everything: node info, installed cartridges and their grants, and every drawer the node holds a realm in with its documents and their datums

**Usage:** `day dump node`



## `day dump drawer`

One drawer: its descriptor, members, documents and their datums

**Usage:** `day dump drawer <DRAWER>`

###### **Arguments:**

* `<DRAWER>` — The drawer's id



## `day dump doc`

One document's datums, or one datum by key

**Usage:** `day dump doc <DOC> [KEY]`

###### **Arguments:**

* `<DOC>` — The document's id
* `<KEY>` — A datum key, such as `note/main`



## `day dump grants`

What cartridges may do: every grant of every cartridge

**Usage:** `day dump grants`



## `day dump carts`

Installed cartridges and their nodules

**Usage:** `day dump carts`



## `day exec`

Execute an operation through the node's dispatch router and print the JSON answer

**Usage:** `day exec [OPTIONS] <NSID> [INPUT]`

**Command Alias:** `x`

###### **Arguments:**

* `<NSID>` — The operation's NSID, such as org.example.daybook.nodules.listNodules
* `<INPUT>` — The operation's input as JSON (default: {})

###### **Options:**

* `--get` — Call a query: send the input, an object of primitives, as the query string of a GET instead of the JSON body of a POST
* `--body <FILE>` — Stream this file as the raw request body of an operation whose input is bytes, such as org.example.daybook.blobs.put; the input is then its parameters, as a query string
* `--range <RANGE>` — An HTTP Range, such as bytes=0-99, for an operation that answers part of its bytes
* `--output <FILE>` — Write an answer that is bytes, such as org.example.daybook.blobs.read, to this file



## `day completions`

Generate shell completions

**Usage:** `day completions <SHELL>`

###### **Arguments:**

* `<SHELL>`

  Possible values: `bash`, `elvish`, `fish`, `powershell`, `zsh`




