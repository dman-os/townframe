# `drawers ls` lists the drawers this node holds a realm in

A node holds a realm proxy in each drawer it founded or was admitted to (ADR 073 section 7), and
two are made at boot: its default drawer, and the drawer of its own documents. `day drawers ls` asks the node's drawer service through the
operator's own credential, so a user can find drawer ids without being handed a capability first.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ sh -c '"$DAY" drawers ls | cut -d" " -f3- | sort'
owner  default  Main drawer
owner  this node's own  This node

$ sh -c '"$DAY" drawers ls --json | grep -c "\"realmDefault\": true"'
1

$ day node stop
server stopped (pid [..])

```
