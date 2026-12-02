# `dump` prints the raw data the node holds

`day dump` is a debug view: every subcommand reads through existing node methods as the operator
and prints pretty JSON. A drawer is itself a document, so `dump doc <descriptor>` shows its
descriptor datum, and `dump drawer` shows its view and the datums of the documents it lists and of
its descriptor. `dump node` adds the node's info and its default drawer (the operator has no
all-drawers handle) next to the grants and installs.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ sh -c 'created=$("$DAY" drawers create); echo "${created%%/*}" > "$DAY_NODE/drawer-id"; echo "${created##*/}" > "$DAY_NODE/descriptor-id"'

$ sh -c 'drawer=$(cat "$DAY_NODE/drawer-id"); "$DAY" dump drawer "$drawer" | grep -c "^  \"drawerId\": \"$drawer\""'
1

$ sh -c '"$DAY" dump node | grep -c "^  \"defaultDrawer\": {"'
1

$ sh -c '"$DAY" dump node | grep -o "^  \"\(info\|grants\|carts\)\": " | tr -d " " | sort'
"carts":
"grants":
"info":

$ sh -c '"$DAY" dump carts | grep -c "^ *\"cartridgeId\": \"did:key:[^\"]*/core\",$"'
2

$ day dump grants
{
  "grants": [
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.authority.attenuateCapability",
      "thisBoot": true,
      "value": {}
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.authority.openActor",
      "thisBoot": true,
      "value": {}
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.authority.resolveAuthority",
      "thisBoot": true,
      "value": {}
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.authority.retractCapability",
      "thisBoot": true,
      "value": {}
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.blobs.mintCapability",
      "thisBoot": true,
      "value": {}
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.cartridges.awaitCartridgeGrants",
      "thisBoot": true,
      "value": {
        "privileged": true
      }
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.cartridges.listCartridgeGrants",
      "thisBoot": true,
      "value": {
        "privileged": true
      }
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.cartridges.listCartridgeInstalls",
      "thisBoot": true,
      "value": {
        "privileged": true
      }
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.cartridges.resolveCartridgePin",
      "thisBoot": true,
      "value": {
        "privileged": true
      }
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.dispatch.mintCapability",
      "thisBoot": true,
      "value": {}
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.docs.mintDocCapability",
      "thisBoot": true,
      "value": {}
    },
    {
      "cartridgeId": "did:key:[..]/core",
      "grant": "method:org.example.daybook.drawers.mintDrawerCapability",
      "thisBoot": true,
      "value": {}
    }
  ]
}

$ day dump doc nonsense
? 1
Error: `nonsense` is not a document or drawer id[..]

$ day node stop
server stopped (pid [..])

```
