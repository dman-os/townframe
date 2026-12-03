# `drawers ls` lists the drawers this node holds a realm in

A node holds a realm proxy in each drawer it founded or was admitted to (ADR 073 section 7), and
its default drawer is made at boot. `day drawers ls` asks the node's drawer service through the
operator's own credential, so a user can find drawer ids without being handed a capability first.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ day drawers ls
[..]  owner  default

$ sh -c '"$DAY" drawers ls --json | grep -c "\"realmDefault\": true"'
1

$ day node stop
server stopped (pid [..])

```
