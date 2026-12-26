# `status --json`

A fresh node's one nodule is its own core cartridge's (ADR 053); its actor, heads and revision
differ per node. Its requests are all resolved, including the three for the nodules service's
reads, whose provider registers after the nodule service has booted.

```console
$ day node init
initialized node [..] at [..]/node

$ day node status --json
? 3
{
  "defaultMother": null,
  "mode": "inProcess",
  "nodeId": "[..]",
  "nodules": [
    {
...
      "cartridgeId": "did:key:[..]/core",
      "enabled": true,
...
      "readiness": "ready",
      "requests": {
        "org.example.daybook.authority.attenuateCapability": {
          "contract": "org.example.daybook.authority.attenuateCapability",
          "locked": {
            "contract": "org.example.daybook.authority.attenuateCapability",
            "provider": "builtin:authority"
          }
        },
        "org.example.daybook.authority.openActor": {
          "contract": "org.example.daybook.authority.openActor",
          "locked": {
            "contract": "org.example.daybook.authority.openActor",
            "provider": "builtin:authority"
          }
        },
        "org.example.daybook.authority.resolveAuthority": {
          "contract": "org.example.daybook.authority.resolveAuthority",
          "locked": {
            "contract": "org.example.daybook.authority.resolveAuthority",
            "provider": "builtin:authority"
          }
        },
        "org.example.daybook.authority.retractCapability": {
          "contract": "org.example.daybook.authority.retractCapability",
          "locked": {
            "contract": "org.example.daybook.authority.retractCapability",
            "provider": "builtin:authority"
          }
        },
        "org.example.daybook.blobs.mintCapability": {
          "contract": "org.example.daybook.blobs.mintCapability",
          "locked": {
            "contract": "org.example.daybook.blobs.mintCapability",
            "provider": "builtin:blobs"
          }
        },
        "org.example.daybook.cartridges.awaitCartridgeGrants": {
          "contract": "org.example.daybook.cartridges.awaitCartridgeGrants",
          "locked": {
            "contract": "org.example.daybook.cartridges.awaitCartridgeGrants",
            "provider": "builtin:nodules"
          }
        },
        "org.example.daybook.cartridges.listCartridgeGrants": {
          "contract": "org.example.daybook.cartridges.listCartridgeGrants",
          "locked": {
            "contract": "org.example.daybook.cartridges.listCartridgeGrants",
            "provider": "builtin:nodules"
          }
        },
        "org.example.daybook.cartridges.listCartridgeInstalls": {
          "contract": "org.example.daybook.cartridges.listCartridgeInstalls",
          "locked": {
            "contract": "org.example.daybook.cartridges.listCartridgeInstalls",
            "provider": "builtin:nodules"
          }
        },
        "org.example.daybook.cartridges.resolveCartridgePin": {
          "contract": "org.example.daybook.cartridges.resolveCartridgePin",
          "locked": {
            "contract": "org.example.daybook.cartridges.resolveCartridgePin",
            "provider": "builtin:cartridges"
          }
        },
        "org.example.daybook.dispatch.mintCapability": {
          "contract": "org.example.daybook.dispatch.mintCapability",
          "locked": {
            "contract": "org.example.daybook.dispatch.mintCapability",
            "provider": "builtin:dispatch"
          }
        },
        "org.example.daybook.docs.mintDocCapability": {
          "contract": "org.example.daybook.docs.mintDocCapability",
          "locked": {
            "contract": "org.example.daybook.docs.mintDocCapability",
            "provider": "builtin:docs"
          }
        },
        "org.example.daybook.drawers.mintHostCapability": {
          "contract": "org.example.daybook.drawers.mintHostCapability",
          "locked": {
            "contract": "org.example.daybook.drawers.mintHostCapability",
            "provider": "builtin:drawers"
          }
        },
        "org.example.daybook.micros.minted#read": {
          "contract": "org.example.daybook.micros.minted",
          "locked": {
            "contract": "org.example.daybook.micros.minted",
            "provider": "did:key:[..]/core",
            "version": "0.3.2"
          }
        },
        "org.example.daybook.micros.minted#write": {
          "contract": "org.example.daybook.micros.minted",
          "locked": {
            "contract": "org.example.daybook.micros.minted",
            "provider": "did:key:[..]/core",
            "version": "0.3.2"
          }
        }
      },
...
      "version": "0.3.2"
    }
  ],
  "path": "[..]/node",
  "peers": null,
  "relay": false,
  "services": null,
  "socket": {
    "path": "[..]/run/day/[..].sock",
    "state": "absent"
  }
}

```
