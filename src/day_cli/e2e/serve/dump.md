# `dump` prints the raw data the node holds

`day dump` is a debug view: every subcommand reads through existing node methods as the operator
and prints pretty JSON. `dump drawer` shows a drawer's descriptor, view and the datums of its
documents; `dump doc` shows one document's datums; `dump node` lists the node's own facts,
cartridges, grants and every drawer it holds a realm in.

```console
$ day node init
initialized node [..] at [..]/node

$ day node start --bg
node serving in the background (pid [..]) on [..]/run/day/[..].sock

$ sh -c 'cap=$("$DAY" exec org.example.daybook.drawers.mintHostCapability "{\"scope\":{\"drawers\":{},\"create\":true},\"rights\":[\"use\"]}" | sed -n "s/.*\"capabilityId\": \"\(.*\)\".*/\1/p"); ref=$("$DAY" exec org.example.daybook.drawers.createDrawer "{\"capability\":\"$cap\"}"); drawer=$(printf "%s\n" "$ref" | sed -n "s/.*\"drawer\": \"\(.*\)\".*/\1/p"); desc=$(printf "%s\n" "$ref" | sed -n "s/.*\"descriptor\": \"\(.*\)\".*/\1/p"); wcap=$("$DAY" exec org.example.daybook.drawers.mintHostCapability "{\"scope\":{\"drawers\":{\"$drawer\":\"Write\"},\"create\":false},\"rights\":[\"use\"]}" | sed -n "s/.*\"capabilityId\": \"\(.*\)\".*/\1/p"); doc=$("$DAY" exec org.example.daybook.drawers.putDoc "{\"capability\":\"$wcap\",\"drawer\":{\"drawer\":\"$drawer\",\"descriptor\":\"$desc\"}}" | sed -n "s/.*\"doc\": \"\(.*\)\".*/\1/p"); printf "%s" "$drawer" > "$DAY_NODE/drawer-id"; printf "%s" "$doc" > "$DAY_NODE/doc-id"'

$ sh -c 'drawer=$(cat "$DAY_NODE/drawer-id"); "$DAY" dump drawer "$drawer" | grep -c "^  \"drawerId\": \"$drawer\""'
1

$ sh -c 'drawer=$(cat "$DAY_NODE/drawer-id"); "$DAY" dump drawer "$drawer" | grep -c "\"role\": \"owners\""'
1

$ sh -c 'doc=$(cat "$DAY_NODE/doc-id"); "$DAY" dump doc "$doc" | grep -c "^  \"datums\":"'
1

$ sh -c 'drawer=$(cat "$DAY_NODE/drawer-id"); "$DAY" dump node | grep -c "^      \"drawerId\": \"$drawer\""'
1

$ sh -c '"$DAY" dump node | grep -c "\"realmDefault\": true"'
2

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
      "grant": "method:org.example.daybook.drawers.mintHostCapability",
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
