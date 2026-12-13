# `intxt capture` writes nothing into a clone before enable, and leaves foreign hooks alone

An amend before `enable` records nothing: no capture drawer is made and the node holds only its
default drawer. A `post-rewrite` hook that is not capture's is never touched: enable reports it and
installs nothing, so rewrites are not seen exactly (a session's observation still records the moves
it finds).

```console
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

$ sh -c 'cd repo && printf "#!/bin/sh\necho foreign\n" > .git/hooks/post-rewrite && chmod +x .git/hooks/post-rewrite'

$ sh -c 'cd repo && "$DAY" intxt capture enable'
capture enabled in [..]/repo
hook not installed: foreign post-rewrite

$ sh -c 'cd repo && cat .git/hooks/post-rewrite'
#!/bin/sh
echo foreign

$ sh -c 'cd repo && "$DAY" intxt capture status | grep "^hook"'
hook      hook not installed: foreign post-rewrite

$ day node stop
server stopped (pid [..])

```