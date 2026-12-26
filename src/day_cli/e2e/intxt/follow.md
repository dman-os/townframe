# Follow one observed branch, not the checkout or its private history

The two destinations advance independently. Restoring the pre-write local binding file before
restarting the node simulates an interruption after a public write but before its checkpoint.
Subsequent steps force a same-tip reset, renewed consent, an expired HEAD reflog and a merge.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ day intxt install
intxt's records are installed and enabled ([..]/intxt)

$ sh -ec 'git init -q -b main work; git -C work config user.email a@b.c; git -C work config user.name A; git -C work commit -qm baseline --allow-empty; (cd work && "$DAY" intxt capture enable >/dev/null); git -C work commit -qm selected --allow-empty; git -C work rev-parse HEAD > initially; "$DAY" intxt capture recent --limit 1 | awk "{print \$2}" > selector; test -s selector; "$DAY" intxt new first > one; "$DAY" intxt new second > two'

$ sh -ec 'if "$DAY" intxt associate "$(cat one)" "$(cat selector)" --repo example/review --follow main >/dev/null 2>&1; then exit 1; fi; "$DAY" intxt associate "$(cat one)" "$(cat selector)" --repo example/review --result tested --follow refs/heads/main > entry 2> scope; grep -F "regardless of subject" scope >/dev/null; "$DAY" intxt associate "$(cat two)" "$(cat selector)" --repo example/review --follow refs/heads/main > second 2> scope; "$DAY" intxt show "$(cat one)" | grep "^result " > citation'

$ sh -ec 'git -C work switch -qc other; echo private > work/untracked; git -C work commit -qm elsewhere --allow-empty; "$DAY" intxt show "$(cat one)" | grep "^git " | grep -F "..$(cat initially)"; git -C work switch -q main; cp "$DAY_NODE/intxt/follow.json" checkpoint; git -C work commit -qm successor --allow-empty; git -C work rev-parse HEAD > advanced; for holder in one two; do "$DAY" intxt show "$(cat "$holder")" | grep "^git " | grep -F "..$(cat advanced)"; done; "$DAY" intxt show "$(cat one)" | grep "^result " | cmp citation -'
[..]example/review[..]
[..]example/review[..]
[..]example/review[..]

$ sh -ec 'cp checkpoint "$DAY_NODE/intxt/follow.json"'

$ day node stop
server stopped (pid [..])

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ sh -ec '(cd work && "$DAY" intxt capture git-commit); "$DAY" intxt unfollow "$(cat two)" "$(cat second)" >/dev/null; git -C work commit -qm next --allow-empty; git -C work rev-parse HEAD > latest; "$DAY" intxt show "$(cat one)" | grep "^git " | grep -F "..$(cat latest)" | grep -F "$(cat entry)"; "$DAY" intxt show "$(cat two)" | grep "^git " | grep -F "..$(cat advanced)"'
[..]example/review[..]
[..]example/review[..]

$ sh -ec 'git -C work switch -q other; git -C work branch -f main "$(cat initially)"; git -C work branch -f main "$(cat latest)"; git -C work switch -q main; git -C work commit -qm do-not-publish --allow-empty 2> notice; grep -F "select again" notice >/dev/null; "$DAY" intxt show "$(cat one)" | grep "^git " | grep -F "..$(cat latest)"'
[..]example/review[..]

$ sh -ec '"$DAY" intxt capture recent --limit 1 | awk "{print \$2}" > current; git -C work rev-parse HEAD > consent-tip; "$DAY" intxt associate "$(cat one)" "$(cat current)" --repo example/review --follow refs/heads/main > consent-entry 2> scope; (cd work && "$DAY" intxt capture disable && "$DAY" intxt capture enable) >/dev/null; test "$(git -C work rev-parse HEAD)" = "$(cat consent-tip)"; git -C work commit -qm after-consent --allow-empty 2> notice; grep -F "capture consent or reflog continuity changed" notice >/dev/null; "$DAY" intxt show "$(cat one)" | grep -F "$(cat consent-entry)" | grep -F "..$(cat consent-tip)"'
[..]example/review[..]

$ sh -ec '"$DAY" intxt capture recent --limit 1 | awk "{print \$2}" > current; git -C work rev-parse HEAD > gap-tip; "$DAY" intxt associate "$(cat one)" "$(cat current)" --repo example/review --follow refs/heads/main > gap-entry 2> scope; git -C work reflog expire --expire=all HEAD; (cd work && "$DAY" intxt capture git-commit) 2> notice; grep -F "capture consent or reflog continuity changed" notice >/dev/null; git -C work commit -qm after-gap --allow-empty; "$DAY" intxt show "$(cat one)" | grep -F "$(cat gap-entry)" | grep -F "..$(cat gap-tip)"'
[..]example/review[..]

$ sh -ec '"$DAY" intxt capture recent --limit 1 | awk "{print \$2}" > current; git -C work rev-parse HEAD > merge-tip; "$DAY" intxt associate "$(cat one)" "$(cat current)" --repo example/review --follow refs/heads/main > merge-entry 2> scope; git -C work merge --no-ff --no-edit -q other; (cd work && "$DAY" intxt capture git-commit) 2> notice; grep -F "select again" notice >/dev/null; "$DAY" intxt show "$(cat one)" | grep -F "$(cat merge-entry)" | grep -F "..$(cat merge-tip)"'
[..]example/review[..]

$ day node stop
server stopped (pid [..])

```
