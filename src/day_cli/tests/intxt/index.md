# `intxt` makes an intxt on this node and finds it again

An intxt is a drawer with an index document the drawer owns: its title, its description and the
order of its entries. The node stores a record only if an enabled cartridge brings its schema, so
`day intxt install` comes first, and `day intxt new` refuses before it makes anything when it has
not run. Nothing about the intxt is written to the drawer's descriptor, which relays can read;
`day intxt ls` finds the intxts among the node's drawers by reading for the index's marker.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ day intxt new "Port the sync"
? 1
Error: intxt's records are not installed on this node; run `day intxt install`

$ sh -c '"$DAY" drawers ls | cut -d" " -f3- | sort'
owner  default  Main drawer
owner  this node's own  This node

$ day intxt install
intxt's records are installed and enabled ([..]/intxt)

$ day intxt install
intxt's records are installed and enabled ([..]/intxt)

$ day intxt ls

$ sh -c '"$DAY" intxt new "Port the sync" --description "Notes *in markdown*" | grep -c .'
1

$ day intxt ls
[..]  Port the sync

$ sh -c '"$DAY" drawers ls | grep -c owner'
3

$ sh -c '"$DAY" intxt show "$("$DAY" intxt ls | cut -d" " -f1)"'
Port the sync

Notes *in markdown*

id     [..]
index  [..]
no entries

$ sh -c '"$DAY" intxt ls --json | grep -c "\"title\": \"Port the sync\""'
1

$ day intxt show nothing-like-an-id
? 1
Error: no intxt on this node has an id starting with `nothing-like-an-id`; see `day intxt ls`

$ day node stop
server stopped (pid [..])

```
