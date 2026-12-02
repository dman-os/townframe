# `drawers` shows and changes the node's individual's drawers

The node has no node-local drawers and no known-drawers list: a drawer is something the node's
individual stands in, and `default` is the realm's drawer for loose documents, created on first
use. `ls` shows the default drawer and any drawer named to it (a handle names the drawers it may
see, and the operator has no all-drawers handle), `get` shows one drawer, `create` founds another,
`add-doc` puts a document into one, and `dismiss` stops showing a drawer the individual lost
standing in. Ids that are not ids are refused before the node is asked.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ sh -c 'default=$("$DAY" drawers default); [ "$("$DAY" drawers ls | grep -c "  default  ")" = 1 ] && echo "${default%%/*}" > "$DAY_NODE/default-id" && echo default'
default

$ sh -c 'created=$("$DAY" drawers create); echo "${created%%/*}" > "$DAY_NODE/drawer-id"; drawer=$(cat "$DAY_NODE/drawer-id"); "$DAY" drawers get "$drawer" | head -1 | grep -o "owner  0 docs"'
owner  0 docs

$ sh -c 'drawer=$(cat "$DAY_NODE/drawer-id"); "$DAY" drawers add-doc "$drawer" | grep -o "Owned  listed"'
Owned  listed

$ sh -c 'drawer=$(cat "$DAY_NODE/drawer-id"); "$DAY" drawers ls "$drawer" --json | grep -c "\"standing\": \"owner\""'
2

$ sh -c 'drawer=$(cat "$DAY_NODE/drawer-id"); [ "$("$DAY" drawers dismiss "$drawer")" = "dismissed $drawer" ] && echo dismissed'
dismissed

$ day drawers get nonsense
? 1
Error: `nonsense` is not a drawer id[..]
...

$ day drawers create --accepts nonsense-kind
? 1
Error: [..]

$ day drawers add-doc z11111111111111111111111111111111 --doc nonsense
? 1
Error: `nonsense` is not a document id[..]
...

$ day node stop
server stopped (pid [..])

```
