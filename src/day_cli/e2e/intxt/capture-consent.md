# `intxt capture` writes nothing into a clone before enable, and leaves foreign hooks alone

An amend before `enable` records nothing: no capture drawer is made and the node holds only its
default drawer. A `post-rewrite` hook that is not capture's is never touched: enable reports it and
installs nothing, so rewrites are not seen exactly (a session's observation still records the moves
it finds). An independent `post-commit` hook is treated the same way.

The text that asks an agent for intent lines goes into a repository, so it needs no node.

```console
$ sh -c '"$DAY" intxt record intents | grep -c "^Intent: "'
1

$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ day intxt install
intxt's records are installed and enabled ([..]/intxt)

$ sh -c 'git init -q repo && cd repo && git config user.email a@b.c && git config user.name A && echo one > f && git add f && git commit -qm one'

$ sh -c 'cd repo && git commit -q --amend -m pre-enable'

$ sh -c 'test -f "$DAY_NODE/intxt/capture.json" && echo made || echo none'
none

$ sh -c '"$DAY" drawers ls | grep -c owner'
1

$ sh -c 'cd repo && printf "#!/bin/sh\necho foreign\n" > .git/hooks/post-rewrite && cp .git/hooks/post-rewrite .git/hooks/post-commit && chmod +x .git/hooks/post-rewrite .git/hooks/post-commit'

$ sh -c 'cd repo && "$DAY" intxt capture enable'
capture enabled in [..]/repo
hook not installed: foreign post-rewrite
hook not installed: foreign post-commit

$ sh -c 'cd repo && cmp .git/hooks/post-commit .git/hooks/post-rewrite && cat .git/hooks/post-rewrite'
#!/bin/sh
echo foreign

$ sh -c 'cd repo && "$DAY" intxt capture status | grep "^hook"'
hook      hook not installed: foreign post-rewrite
hook      hook not installed: foreign post-commit

$ day node stop
server stopped (pid [..])

```