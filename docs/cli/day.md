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
* [`day peers relay`↴](#day-peers-relay)
* [`day peers ls`↴](#day-peers-ls)
* [`day drawers`↴](#day-drawers)
* [`day drawers ls`↴](#day-drawers-ls)
* [`day drawers describe`↴](#day-drawers-describe)
* [`day invite`↴](#day-invite)
* [`day invite issue`↴](#day-invite-issue)
* [`day invite open`↴](#day-invite-open)
* [`day invite submit`↴](#day-invite-submit)
* [`day invite ls`↴](#day-invite-ls)
* [`day invite fetch-profile`↴](#day-invite-fetch-profile)
* [`day invite admit`↴](#day-invite-admit)
* [`day invite reject`↴](#day-invite-reject)
* [`day invite close`↴](#day-invite-close)
* [`day profile`↴](#day-profile)
* [`day profile show`↴](#day-profile-show)
* [`day profile set`↴](#day-profile-set)
* [`day grants`↴](#day-grants)
* [`day grants pending`↴](#day-grants-pending)
* [`day grants accept`↴](#day-grants-accept)
* [`day grants decline`↴](#day-grants-decline)
* [`day grants list`↴](#day-grants-list)
* [`day grants revoke`↴](#day-grants-revoke)
* [`day intxt`↴](#day-intxt)
* [`day intxt install`↴](#day-intxt-install)
* [`day intxt new`↴](#day-intxt-new)
* [`day intxt ls`↴](#day-intxt-ls)
* [`day intxt show`↴](#day-intxt-show)
* [`day intxt associate`↴](#day-intxt-associate)
* [`day intxt associate-session`↴](#day-intxt-associate-session)
* [`day intxt unfollow`↴](#day-intxt-unfollow)
* [`day intxt capture`↴](#day-intxt-capture)
* [`day intxt capture enable`↴](#day-intxt-capture-enable)
* [`day intxt capture disable`↴](#day-intxt-capture-disable)
* [`day intxt capture status`↴](#day-intxt-capture-status)
* [`day intxt capture recent`↴](#day-intxt-capture-recent)
* [`day intxt capture sessions`↴](#day-intxt-capture-sessions)
* [`day intxt capture turns`↴](#day-intxt-capture-turns)
* [`day intxt capture git-commit`↴](#day-intxt-capture-git-commit)
* [`day intxt capture git-rewrite`↴](#day-intxt-capture-git-rewrite)
* [`day intxt record`↴](#day-intxt-record)
* [`day intxt record acp`↴](#day-intxt-record-acp)
* [`day intxt record intents`↴](#day-intxt-record-intents)
* [`day intxt record pause`↴](#day-intxt-record-pause)
* [`day intxt record resume`↴](#day-intxt-record-resume)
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
* `profile` — The profile this node joins drawers with
* `grants` — What cartridges may reach, and the requests they make for more
* `intxt` — Make intxts on this node and find them again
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

* `--relay` — Run the node as a relay: it accepts any peer and mirrors the drawers it is granted Relay access to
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
* `relay` — Add an upstream Iroh transport relay URL: this node reaches peers through it
* `ls` — List the bootstrap peers and relays and, when a server is serving, who it is connected to



## `day peers add`

Add a peer to the server's bootstrap list: it is dialed as soon as the server starts

**Usage:** `day peers add <TICKET>`

###### **Arguments:**

* `<TICKET>` — The peer's endpoint ticket, as `day node status` prints it under `address`



## `day peers relay`

Add an upstream Iroh transport relay URL: this node reaches peers through it

**Usage:** `day peers relay <URL>`

###### **Arguments:**

* `<URL>` — The relay's HTTPS URL, for example `https://relay.example.org`



## `day peers ls`

List the bootstrap peers and relays and, when a server is serving, who it is connected to

**Usage:** `day peers ls [OPTIONS]`

###### **Options:**

* `--json` — Print JSON instead of text



## `day drawers`

The drawers this node holds a realm in

**Usage:** `day drawers <COMMAND>`

**Command Alias:** `drawer`

###### **Subcommands:**

* `ls` — List the drawers this node holds a realm in
* `describe` — Show a drawer's metadata as JSON



## `day drawers ls`

List the drawers this node holds a realm in

One drawer per line: its id, how this node stands in it (`owner`, `member read`, `member edit`, `relay`, or `lapsed` once it lost standing), `default` for the node's default drawer or `this node's own` for the one with its own documents, and its title if it has one. A drawer whose admission has not arrived yet is not listed.

**Usage:** `day drawers ls [OPTIONS]`

###### **Options:**

* `--json` — Print JSON instead of text



## `day drawers describe`

Show a drawer's metadata as JSON

Includes accepted document kinds, default status, managed links and blob inventories.

**Usage:** `day drawers describe <DRAWER>`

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
* `fetch-profile` — Fetch the profile a pending bid presents, so that `day invite ls` can name and verify it
* `admit` — Admit a pending bid at the invite's role, or override it with --role
* `reject` — Reject a pending bid by the ids from `day invite ls`
* `close` — Close an invite without revoking existing admissions



## `day invite issue`

Issue a drawer invite and write the bearer link to a new private file

Use a trusted directory and share the file privately. Only the invite id goes to stdout. Anyone with the file can preview the notice and bid, not join automatically. The node's default mother keeps the invite, for 30 days unless `--expires-at` says otherwise, and issuing fails if it does not answer. Without one, keep the issuing node serving with peers enabled so invitees can reach it.

**Usage:** `day invite issue [OPTIONS] --output <FILE> <DRAWER>`

###### **Arguments:**

* `<DRAWER>` — The target drawer id from `day drawers ls`

###### **Options:**

* `--output <FILE>` — New file for the link (mode 0600; no overwrite or stdout)
* `--role <ROLE>` — Standing granted on admission

  Default value: `read`

  Possible values: `read`, `edit`, `curator`, `member-manager`

* `--title <TITLE>` — Title visible to every link holder
* `--summary <SUMMARY>` — Summary visible to every link holder, with or without a title
* `--expires-at <EXPIRES_AT>` — Expiration time, e.g. 2030-01-01T00:00:00Z



## `day invite open`

Preview the invite without bidding: `day invite open < private.link`

Reads one bare link or fragment URL from non-terminal stdin. Never paste it into a command line. The issuer, or the mother node that keeps the invite, must be reachable for the initial sync.

**Usage:** `day invite open`



## `day invite submit`

Bid for access: `day invite submit < private.link`

Reads one bare link or fragment URL from non-terminal stdin. Each submission makes a fresh bid, not a grant. Keep this node reachable for admission delivery.

**Usage:** `day invite submit [OPTIONS]`

###### **Options:**

* `--display-name <DISPLAY_NAME>` — Unverified name to show the managers reviewing this bid
* `--profile` — Present this node's own profile (see `day profile`) in place of a stated name



## `day invite ls`

List invites, pending bid ids and decisions for a drawer

Use the issuing node: other managers may not have synced the bids. Display names are unverified unless marked so; check the bid id with the invitee before admitting them.

**Usage:** `day invite ls <DRAWER>`

###### **Arguments:**

* `<DRAWER>`



## `day invite fetch-profile`

Fetch the profile a pending bid presents, so that `day invite ls` can name and verify it

Waits up to a minute for the node that serves the profile.

**Usage:** `day invite fetch-profile <DRAWER> <BID>`

###### **Arguments:**

* `<DRAWER>`
* `<BID>`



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



## `day profile`

The profile this node joins drawers with

It has its own key, which signs for each drawer it is presented to. A manager that has fetched it sees whether the key is really the bidder's.

**Usage:** `day profile <COMMAND>`

###### **Subcommands:**

* `show` — Print this node's profile
* `set` — Change this node's profile, making it the first time



## `day profile show`

Print this node's profile

**Usage:** `day profile show`



## `day profile set`

Change this node's profile, making it the first time

An option that is left out stays as it is, and an empty one is removed. Drawers that were already joined with the profile keep showing the name their managers fetched.

**Usage:** `day profile set <--name <NAME>|--description <DESCRIPTION>>`

###### **Options:**

* `--name <NAME>` — The name shown to the managers of the drawers this node asks to join
* `--description <DESCRIPTION>`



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



## `day intxt`

Make intxts on this node and find them again

**Usage:** `day intxt <COMMAND>`

###### **Subcommands:**

* `install` — Install intxt's records on this node and enable them
* `new` — Create an intxt
* `ls` — List the intxts this node holds
* `show` — Show an intxt's title, description and entries
* `associate` — Associate a recorded Git range with an intxt
* `associate-session` — Publish selected turns of a captured agent session into an intxt
* `unfollow` — Stop future updates to one association without withdrawing previously shared revisions
* `capture` — Enable capture, list private activity, or record Git observations
* `record` — Record an agent session, or pause and resume recording



## `day intxt install`

Install intxt's records on this node and enable them

The node refuses to store a record whose schema no enabled cartridge brings. This publishes intxt's records as a cartridge under the node's own publisher, installs it and enables it. Running it again changes nothing.

**Usage:** `day intxt install`



## `day intxt new`

Create an intxt

Makes a drawer for the intxt and, in it, the index that holds its title, description and the order of its entries. Prints the new intxt's id.

The command makes one attempt. If the node's answer is lost on the way, it says so and stops: running it again would make a second drawer, because the node cannot yet tell a repeat from a new request. `day intxt ls` shows whether the intxt was made.

**Usage:** `day intxt new [OPTIONS] <TITLE>`

Example:
  day intxt new "Datum refs move to dtxt"

###### **Arguments:**

* `<TITLE>` — The intxt's title

###### **Options:**

* `--description <DESCRIPTION>` — The intxt's description, in Markdown



## `day intxt ls`

List the intxts this node holds

One intxt per line: its id and its title. A drawer whose index is marked as an intxt's but cannot be read (a record is missing, or two documents claim to be the index) is listed with the reason in place of the title. Drawers that are not intxts are not listed.

**Usage:** `day intxt ls [OPTIONS]`

###### **Options:**

* `--json` — Print JSON instead of text



## `day intxt show`

Show an intxt's title, description and entries

**Usage:** `day intxt show <INTXT>`

###### **Arguments:**

* `<INTXT>` — The intxt's id, or a prefix of it that names one intxt



## `day intxt associate`

Associate a recorded Git range with an intxt

Shares only the Git object IDs, the repository label and the optional result you give it. Fixed unless `--follow` is given. Readers need independent access to the Git objects.

**Usage:** `day intxt associate [OPTIONS] --repo <REPO> <INTXT> <SELECTOR>`

###### **Arguments:**

* `<INTXT>` — The intxt's id, or a prefix that names one intxt
* `<SELECTOR>` — The exact worktree-id:sequence from `day intxt capture recent`

###### **Options:**

* `--repo <REPO>` — A repository label you intend to share; no remote URL is inferred
* `--base <BASE>` — Full ancestor commit ID; defaults to the parent of a normal one-parent commit
* `--result <RESULT>` — Your result text about this exact revision, also shared
* `--follow <REF>` — Share all future direct commits on this full refs/heads/<name> in the selected worktree



## `day intxt associate-session`

Publish selected turns of a captured agent session into an intxt

Reads one private session document, keeps only the named turns and explicitly selected tool outputs/diffs, remaps local identifiers and paths, and optionally publishes one commit range with its patch and metadata. The private capture is never shared.

**Usage:** `day intxt associate-session [OPTIONS] --turn <TURNS> <INTXT> <SESSION>`

###### **Arguments:**

* `<INTXT>` — The intxt's id, or a prefix that names one intxt
* `<SESSION>` — The private session document id from `day intxt capture sessions`

###### **Options:**

* `--turn <TURNS>` — Turn id from `day intxt capture turns`; repeatable and explicit
* `--input <INPUTS>` — Publish what one tool call was called with, such as its command, named `<turn-id>:<tool-id>`

   Inputs, outputs and diffs that are not named are left out. The published call says they were withheld, so a reader can tell them from ones the agent's tool never reported.
* `--output <OUTPUTS>` — Keep one tool call's output, named `<turn-id>:<tool-id>`
* `--diff <DIFFS>` — Keep one tool call's harness-reported diffs, named `<turn-id>:<tool-id>`
* `--public-session-id <PUBLIC_SESSION_ID>` — Public session id; defaults to a digest of the private one
* `--public-cwd <PUBLIC_CWD>` — Public working-directory label used for paths in the excerpt

  Default value: `repository`
* `--title <TITLE>` — Optional public title for the session
* `--checkout <CHECKOUT>` — Checkout holding the commit to publish; required with `--tip`
* `--repo <REPO>` — Public repository label for the commit range
* `--tip <TIP>` — Full commit object ID to publish with its patch and metadata
* `--base <BASE>` — Full ancestor commit ID; defaults to the tip's parent
* `--author-name <AUTHOR_NAME>` — Replace the commit author and committer name in published metadata
* `--author-email <AUTHOR_EMAIL>` — Replace the commit author and committer email in published metadata



## `day intxt unfollow`

Stop future updates to one association without withdrawing previously shared revisions

**Usage:** `day intxt unfollow <INTXT> <ENTRY>`

###### **Arguments:**

* `<INTXT>` — The intxt's id, or a prefix that names one intxt
* `<ENTRY>` — The exact entry reference printed by `associate`



## `day intxt capture`

Enable capture, list private activity, or record Git observations

Nothing is written into a clone until `capture enable` is run for one of its worktrees. `recent` reads across recorded worktrees; the consent commands act on the current worktree.

**Usage:** `day intxt capture [OPTIONS] <COMMAND>`

###### **Subcommands:**

* `enable` — Enable capture in this worktree
* `disable` — Disable capture in this worktree
* `status` — Say whether capture is enabled here and what it holds
* `recent` — List recent private capture on this node, without observing the current checkout
* `sessions` — List recorded agent session documents and their headers
* `turns` — List the turns of one recorded agent session document
* `git-commit` — Record an observation after a Git commit (called by the managed post-commit hook)
* `git-rewrite` — Record the commits git's `post-rewrite` hook reports as replaced (stdin: `<old> <new>` per line) in this worktree's capture

###### **Options:**

* `-v`, `--verbose` — Say more on stderr



## `day intxt capture enable`

Enable capture in this worktree

The command that writes into a clone for the first time: it gives the worktree its ids, takes a baseline and installs capture's `post-commit` and `post-rewrite` hooks. Enabling again does not move the cursor. A hook that is not capture's is left alone.

**Usage:** `day intxt capture enable`



## `day intxt capture disable`

Disable capture in this worktree

Removes the marker and, for the last enabled worktree of a clone, capture's hooks. Recorded work stays. Enabling again starts from a new local baseline.

**Usage:** `day intxt capture disable`



## `day intxt capture status`

Say whether capture is enabled here and what it holds

**Usage:** `day intxt capture status`



## `day intxt capture recent`

List recent private capture on this node, without observing the current checkout

**Usage:** `day intxt capture recent [OPTIONS]`

###### **Options:**

* `--limit <LIMIT>` — Maximum operation rows and maximum session headers (sessions are not ordered by time)

  Default value: `20`
* `--json` — Print an array of typed summaries for scripts and agents



## `day intxt capture sessions`

List recorded agent session documents and their headers

Prints each private document id, harness, harness session id and title. The document id names the session for `day intxt capture turns` and `day intxt associate-session`.

**Usage:** `day intxt capture sessions [OPTIONS]`

###### **Options:**

* `--json` — Print JSON instead of text



## `day intxt capture turns`

List the turns of one recorded agent session document

Reads the private session's turn records, printing their ids and a summary. The turn ids are the explicit `--turn` selections of `day intxt associate-session`.

**Usage:** `day intxt capture turns [OPTIONS] <SESSION>`

###### **Arguments:**

* `<SESSION>` — The private session document id from `day intxt capture sessions`

###### **Options:**

* `--json` — Print the complete private turn values as JSON



## `day intxt capture git-commit`

Record an observation after a Git commit (called by the managed post-commit hook)

**Usage:** `day intxt capture git-commit`



## `day intxt capture git-rewrite`

Record the commits git's `post-rewrite` hook reports as replaced (stdin: `<old> <new>` per line) in this worktree's capture

The command of the `post-rewrite` hook capture installs; git runs it with `amend` or `rebase`. A failure is one line on stderr and status 1; git ignores it, since `post-rewrite` cannot block. A worktree that is not enabled records nothing and succeeds.

**Usage:** `day intxt capture git-rewrite <KIND>`

Example (what the hook runs):
  day intxt capture git-rewrite amend

###### **Arguments:**

* `<KIND>` — What was rewritten, git's argument to the hook

  Possible values: `amend`, `rebase`




## `day intxt record`

Record an agent session, or pause and resume recording

**Usage:** `day intxt record <COMMAND>`

###### **Subcommands:**

* `acp` — Record an ACP agent session through a transparent stdio proxy
* `intents` — Print the text that asks an agent to say why it does what it does
* `pause` — Pause recording: every capture invocation and ACP proxy runs unrecorded
* `resume` — Resume recording



## `day intxt record acp`

Record an ACP agent session through a transparent stdio proxy

Launch this in place of the agent: it spawns the agent after `--`, forwards stdin and stdout byte for byte, and records what passes. The session is never affected by recording: a recording failure is one line on stderr and the session goes on unrecorded. Only worktrees enabled with `day intxt capture enable` are observed.

**Usage:** `day intxt record acp [OPTIONS] <AGENT>...`

Example:
  day intxt record acp -- agy acp

###### **Arguments:**

* `<AGENT>` — The agent command and its arguments

###### **Options:**

* `--thinking` — Record `agent_thought_chunk`s as `agentThought` messages (off by default)



## `day intxt record intents`

Print the text that asks an agent to say why it does what it does

For the instructions file the agent reads, such as AGENTS.md. The agent then writes intent lines among its messages, and a recording keeps each as the heading of what follows it. An agent that was not asked is recorded all the same, without them.

**Usage:** `day intxt record intents`

Example:
  day intxt record intents >> AGENTS.md



## `day intxt record pause`

Pause recording: every capture invocation and ACP proxy runs unrecorded

**Usage:** `day intxt record pause`



## `day intxt record resume`

Resume recording

**Usage:** `day intxt record resume`



## `day dump`

Raw debug view of what the node holds, as JSON

**Usage:** `day dump <COMMAND>`

###### **Subcommands:**

* `node` — Everything: node info, installed cartridges and their grants, and every drawer the node holds a realm in with its documents and their datums
* `drawer` — One drawer: its metadata, standing, documents and their datums
* `doc` — One document's datums, or one datum by key
* `grants` — What cartridges may do: every grant of every cartridge
* `carts` — Installed cartridges and their nodules



## `day dump node`

Everything: node info, installed cartridges and their grants, and every drawer the node holds a realm in with its documents and their datums

**Usage:** `day dump node`



## `day dump drawer`

One drawer: its metadata, standing, documents and their datums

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




