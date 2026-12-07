# `drawers add-member` and `revoke-member` name what is wrong

A drawer the node's individual does not know is refused by the command with the drawer's id. Arguments
that are not ids are refused before the node is asked.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ sh -c '"$DAY" drawers add-member z11111111111111111111111111111111 z11111111111111111111111111111112 --level read 2>&1 | grep -o "does not know the drawer z11111111111111111111111111111111"'
does not know the drawer z11111111111111111111111111111111

$ day drawers add-member nonsense z11111111111111111111111111111112 --level read
? 1
Error: `nonsense` is not a drawer id[..]
...

$ day drawers add-member z11111111111111111111111111111111 nonsense --level read
? 1
Error: `nonsense` is not a principal key[..]
...

$ day drawers revoke-member nonsense z11111111111111111111111111111112
? 1
Error: `nonsense` is not a drawer id[..]
...

$ day node stop
server stopped (pid [..])

```
