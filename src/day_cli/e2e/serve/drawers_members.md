# `drawers members` shows a drawer's roles

A drawer's roles are the nodes of its descriptor: Owners, MemberManagers, Members, Curators and
the rest. `day drawers members` reads them from the descriptor doc. An id that is not a drawer is
refused before the node is asked, and a drawer this node holds no realm in is named as such.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ sh -c 'drawer=$("$DAY" drawers ls | cut -d" " -f1); "$DAY" drawers members "$drawer" | grep -c "^Owners "'
1

$ day drawers members nonsense
? 1
Error: `nonsense` is not a drawer id[..]
...

$ day drawers members z11111111111111111111111111111111
? 1
Error: this node holds no realm in z11111111111111111111111111111111[..]
...

$ day node stop
server stopped (pid [..])

```
