# `intxt capture` records a worktree's rewrites, only once enabled

Nothing is written into a clone until `day intxt capture enable` runs for one of its worktrees:
enable gives the worktree its ids and installs capture's `post-rewrite` hook, and from then on a
`git commit --amend` records through the hook. The first observation of a worktree is its baseline
(where HEAD is, no moves), so the first amend after enable establishes it and the next one is the
first recorded op. `day intxt record pause` makes every invocation do nothing without losing the
moves: the next observation after `resume` records what happened while paused. Disabling removes
the marker and the hook but keeps the ids and state, so enabling again continues the same worktree.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ day intxt install
intxt's records are installed and enabled ([..]/intxt)

$ sh -c 'git init -q repo && cd repo && git config user.email a@b.c && git config user.name A && echo one > f && git add f && git commit -qm one'

$ sh -c 'cd repo && "$DAY" intxt capture status'
capture is not enabled here; `day intxt capture enable` turns it on

$ sh -c 'cd repo && "$DAY" intxt capture enable'
capture enabled in [..]/repo
post-rewrite installed

$ sh -c 'cd repo && "$DAY" intxt capture enable'
capture enabled in [..]/repo
post-rewrite installed

$ sh -c 'cd repo && "$DAY" intxt capture status'
capture enabled in [..]/repo
worktree  [..]
ops       0
intxt     (none)
hook      post-rewrite installed

$ sh -c 'cd repo && git commit -q --amend -m one-amended'

$ sh -c 'cd repo && "$DAY" intxt capture status | grep "^ops"'
ops       0

$ sh -c 'cd repo && git commit -q --amend -m one-amended-again'

$ sh -c 'cd repo && "$DAY" intxt capture status | grep "^ops"'
ops       1

$ sh -c '"$DAY" drawers ls | grep -c owner'
2

$ sh -c 'drawer=$("$DAY" drawers ls | grep -v default | cut -d" " -f1); "$DAY" dump drawer "$drawer" | grep -c "work.worktreeOp/"'
1

$ day intxt record pause
recording paused: every capture invocation now does nothing (marker [..]/intxt/paused); `day intxt record resume` turns it on

$ sh -c 'cd repo && git commit -q --amend -m paused'

$ sh -c 'cd repo && "$DAY" intxt capture status | grep "^ops"'
ops       1

$ day intxt record resume
recording resumed (removed [..]/intxt/paused)

$ sh -c 'cd repo && git commit -q --amend -m resumed'

$ sh -c 'cd repo && "$DAY" intxt capture status | grep "^ops"'
ops       3

$ sh -c 'cd repo && "$DAY" intxt capture disable'
capture disabled; the worktree's ids and state are kept

$ sh -c 'cd repo && git commit -q --amend -m unrecorded'

$ sh -c 'cd repo && "$DAY" intxt capture status'
capture is not enabled here; `day intxt capture enable` turns it on

$ sh -c 'cd repo && "$DAY" intxt capture enable && "$DAY" intxt capture status | grep -E "^worktree|^ops"'
capture enabled in [..]/repo
post-rewrite installed
worktree  [..]
ops       3

$ day node stop
server stopped (pid [..])

```