# Publish Lab with its node access

`emit_manifest` writes the standalone Clay sidecar. The paired-file importer treats the manifest as a micro description; it does not turn sidecar fields into registry permission requests.

**`author_cartridge` is a host tool.** It reads the unsigned `Cartridge` from `StageCartridgeVersion` on stdin, checks it against the public publisher DID supplied as its argument, and writes the complete `PublishCartridgeVersion` input (including `envelope`) to stdout. It neither contacts a node nor signs. Use the publishing node's actual stage response: a structural check is not proof of provenance.

Build from the repository root in `nix develop`:

```bash
cargo build --locked --config 'resolver.feature-unification="selected"' \
  -p micro_lab --target wasm32-wasip3 --profile wasm-release
cargo build --locked -p day_cli --bin day
cargo build --locked --config 'resolver.feature-unification="selected"' \
  -p micro_lab_manifest --features authoring --example author_cartridge
```

The envelope's `permbinds` and `micro.uses` come from `micro_lab_manifest::node_access()` (feature `authoring`): the unstable drawer steward, a per-drawer read and write set, the `org.example.note` datum, and one `#method` permbind per drawers and docs method the drawer experiment calls. The browser shell installs its bundled Lab with the same declaration. Build or run `emit_manifest` without the feature for ordinary sidecar packaging.

### Current result: manifestV2 publishes; the legacy link form is rejected

On a fresh private node the upload returned 62,574,870 bytes, and the authored request retained the exact `components` map from [the real stage response](examples/fixtures/lab-staged.json). Do not reuse the fixture for publication. The current `org.example.clay.micro.manifestV2` description passes Cabinet's ATProto data-model validation and `publishCartridgeVersion`; its row link is the typed object `{"$type":"org.example.clay.micro.manifestV2#link","index":0}`.

The earlier manifest used `{"$link":0}` at JSON Pointer `/envelope/micro/description/contributions/0/value/content/$link`. [Cabinet's data-model validator](../big_cabinet_core/datum/value.rs) reserves `$link` for a CID string and rejects that integer with HTTP 400 (`Storage`). ManifestV2 keeps the runtime CBOR tag `43000` while using `$type` plus `index` in JSON, so the published description no longer conflicts with ATProto. The resolve command and comparisons below remain the publication acceptance checks. No installation or grant is part of this walkthrough.

### Rehearse on an isolated node (Linux, Bash)

A fresh `DAY_NODE` alone still uses the user's platform keyring. This walkthrough sets up a private home, short socket directory, session bus and keyring. It checks for the private Secret Service **before** initializing a node. If unavailable, stop rather than falling back to your usual keyring. Requires `jq`, `dbus-daemon`, `gnome-keyring-daemon` and `gdbus`. If your distribution wraps the keyring daemon in a privileged launcher that cannot run in your sandbox, set `LAB_KEYRING_DAEMON` to the installed unprivileged daemon executable. Published labels are immutable; do not use an existing Lab `1.0.0` for this exercise.

```bash
(
set -euo pipefail
umask 077
work=$(mktemp -d /tmp/lab.XXXXXX)
export work
mkdir -m 700 "$work"/{home,r,data,config,cache}
export HOME="$work/home" XDG_RUNTIME_DIR="$work/r" XDG_DATA_HOME="$work/data"
export XDG_CONFIG_HOME="$work/config" XDG_CACHE_HOME="$work/cache" DAY_NODE="$work/node"
unset DBUS_STARTER_BUS_TYPE DBUS_STARTER_ADDRESS GNOME_KEYRING_CONTROL DISPLAY WAYLAND_DISPLAY
export DBUS_SESSION_BUS_ADDRESS="unix:path=$XDG_RUNTIME_DIR/bus"
bus=$(dbus-daemon --config-file=/usr/share/dbus-1/session.conf \
  --address="$DBUS_SESSION_BUS_ADDRESS" --fork --print-pid=1)
trap 'kill "$bus"' EXIT
(
head -c 32 /dev/urandom | base64 | "${LAB_KEYRING_DAEMON:-gnome-keyring-daemon}" \
  --unlock --components=secrets >/dev/null
gdbus call --session -d org.freedesktop.DBus -o /org/freedesktop/DBus \
  -m org.freedesktop.DBus.GetNameOwner org.freedesktop.secrets >/dev/null
gdbus call --session -d org.freedesktop.secrets -o /org/freedesktop/secrets/aliases/default \
  -m org.freedesktop.DBus.Properties.Get org.freedesktop.Secret.Collection Locked | grep -Fq '<false>'

wasm=target/wasm32-wasip3/wasm-release/micro_lab.wasm
day=target/debug/day
author=target/debug/examples/author_cartridge
"$day" node init --json | jq -e --arg node "$DAY_NODE" '.created and .path == $node'
"$day" node start --bg
trap '"$day" node stop' EXIT
c=org.example.daybook.cartridges
b=org.example.daybook.blobs
publisher=$("$day" exec "$c.getPublisher" --get | jq -er .publisher)
id="$publisher/dayframe.lab"

# Upload actual component bytes. The put-only resource handle is bound to the
# operator on this live node, not to Lab. No Authorization bearer or signing key.
put=$("$day" exec "$b.mintCapability" '{"scope":{"put":true},"rights":["use"]}' \
  | jq -ce '{capability: .capabilityId | strings}')
"$day" exec "$b.put" "$put" --body "$wasm" > "$work/blob.json"
unset put
jq -e --argjson size "$(wc -c < "$wasm")" '.lengthOctets == $size' "$work/blob.json"

# Stage the returned digest and size. The required input bytes.ref is the same
# provisional reference micro_pair uses. The registry replaces it; NEVER use
# this reference as a pin in a publish request.
stage=$(jq -ce --arg id "$id" '{id:$id, version:"1.0.0", lexicons:{}, sidecars:{},
  components:{component:{"$type":"org.example.daybook.cartridge.wasm",
    bytes:{ref:"dtxt:datum:self/staged/component"}, digest:.blobId, size:.lengthOctets,
    mediaType:"application/wasm"}}}' "$work/blob.json")
"$day" exec "$c.stageCartridgeVersion" "$stage" > "$work/staged.json"
"$author" "$publisher" < "$work/staged.json" > "$work/publish.json"
jq -e --slurpfile staged "$work/staged.json" '.envelope.components == $staged[0].components' \
  "$work/publish.json"
jq '.envelope | {id, version, components, permbinds, uses:.micro.uses}' "$work/publish.json"

# The registry signs only in its own publisher namespace. Resolve and compare
# both the signed envelope and the resolved component with the original inputs.
"$day" exec "$c.publishCartridgeVersion" "$(cat "$work/publish.json")"
"$day" exec "$c.resolveCartridgeVersion" --get "$(jq -c '{id,version}' "$work/staged.json")" \
  > "$work/resolved.json"
jq -e --slurpfile request "$work/publish.json" --slurpfile blob "$work/blob.json" '
  .cartridge.signature != null and
  (.cartridge | del(.signature)) == $request[0].envelope and
  .components.component.digest == $blob[0].blobId and
  .components.component.size == $blob[0].lengthOctets' "$work/resolved.json"
)
printf 'Isolated node and publication records: %s\n' "$work"
)
```

`--body` streams bytes. `MAX_PUT_OCTETS` is 4 GiB; Clay's cartridge loader allows components through 64 MiB. The 16 MiB JSON limit is not an upload limit. `blobs.importFile` takes file descriptors, not a JSON path.

Resolution proves publication, **not authority**. Every declared permbind is optional so the other experiments do not need them. Installation, enablement and the operator's steward, method and per-drawer grants remain separate actions. Remove the private rehearsal directory when done.
