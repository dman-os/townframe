# `intxt capture` records commits and rewrites only after consent

Enable takes a baseline of the worktree, installs the hooks, and leaves earlier operations alone.
A normal commit is the first recorded operation. An amend produces one move as well as the
rewrite link. Pause defers recording until the next observation after resume. Disable retains
past capture but re-enabling starts a new baseline, excluding the disabled interval.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ day intxt install
intxt's records are installed and enabled ([..]/intxt)

$ sh -c 'git init -q repo && cd repo && git config user.email a@b.c && git config user.name A && echo one > f && git add f && git commit -qm one'

$ day intxt capture recent --json
[]

$ sh -c 'test ! -e "$DAY_NODE/intxt/capture.json" && test ! -e repo/.git/intxt/enabled'

$ sh -c 'cd repo && "$DAY" intxt capture status'
capture is not enabled here; `day intxt capture enable` turns it on

$ sh -c 'cd repo && "$DAY" intxt capture enable'
capture enabled in [..]/repo
post-rewrite installed
post-commit installed

$ sh -c 'cd repo && "$DAY" intxt capture enable'
capture enabled in [..]/repo
post-rewrite installed
post-commit installed

$ sh -c 'cd repo && "$DAY" intxt capture status'
capture enabled in [..]/repo
worktree  [..]
ops       0
intxt     (none)
hook      post-rewrite installed
hook      post-commit installed

$ sh -c 'git -C repo worktree add -q -b sibling ../sibling && git -C sibling commit -q --allow-empty -m private-sibling'

$ day intxt capture recent --json
[]

$ sh -c 'test ! -e "$DAY_NODE/intxt/capture.json"'

$ sh -c 'cd repo && echo two >> f && git add f && git commit -qm after-enable'

$ day intxt capture recent --limit 1
[..]  [..]:0  commit  [..]/repo[..]

$ sh -c 'git -C repo commit -q --amend -m one-amended'

$ sh -c 'cd repo && "$DAY" intxt capture status | grep "^ops"'
ops       2

$ sh -c '"$DAY" drawers ls | grep -c owner'
3

$ day intxt capture recent --limit 1
[..]  [..]:1  amend  [..]/repo[..]

$ sh -c 'drawer=$("$DAY" drawers ls | grep -v -e default -e "This node" | cut -d" " -f1); "$DAY" dump drawer "$drawer" | grep -c "work.worktreeOp/"'
2

$ sh -c 'drawer=$("$DAY" drawers ls | grep -v -e default -e "This node" | cut -d" " -f1); "$DAY" dump drawer "$drawer" | grep -c "work.rewrite/"'
1

$ day intxt record pause
recording paused: every capture invocation now does nothing (marker [..]/intxt/paused); `day intxt record resume` turns it on

$ sh -c 'cd repo && git commit -q --amend -m paused'

$ sh -c 'cd repo && "$DAY" intxt capture status | grep "^ops"'
ops       2

$ day intxt record resume
recording resumed (removed [..]/intxt/paused)

$ sh -c 'cd repo && git commit -q --amend -m resumed'

$ sh -c 'cd repo && "$DAY" intxt capture status | grep "^ops"'
ops       4

$ sh -c 'cd repo && "$DAY" intxt capture disable'
capture disabled; the worktree's ids and state are kept

$ sh -c 'cd repo && git commit -q --amend -m unrecorded'

$ sh -c 'cd repo && "$DAY" intxt capture status'
capture is not enabled here; `day intxt capture enable` turns it on

$ sh -c 'cd repo && "$DAY" intxt capture enable && "$DAY" intxt capture status | grep -E "^worktree|^ops"'
capture enabled in [..]/repo
post-rewrite installed
post-commit installed
worktree  [..]
ops       4

$ sh -c 'cd repo && git commit -q --allow-empty -m after-reenable'

$ sh -c 'cd repo && "$DAY" intxt capture status | grep "^ops"'
ops       5

$ day node stop
server stopped (pid [..])

```