# `drawers describe` shows a drawer's metadata

The default drawer accepts owned documents. Its metadata includes whether managers can cut links,
not the keys used to manage them. An invalid or unknown drawer id is refused.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ sh -c 'drawer=$("$DAY" drawers ls | grep "  default" | cut -d" " -f1); "$DAY" drawers describe "$drawer" | grep -E "owned|managedLinks|roles|managerMeta"'
    "owned",
  "managedLinks": false,

$ day drawers describe nonsense
? 1
Error: `nonsense` is not a drawer id[..]
...

$ day drawers describe z11111111111111111111111111111111
? 1
Error: this node holds no realm in z11111111111111111111111111111111[..]
...

$ day node stop
server stopped (pid [..])

```
