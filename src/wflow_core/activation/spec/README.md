# ActivationMachine: Quint/TLC Model

`activation.qnt` models one key's lifecycle in [`ActivationMachine`](../../activation.rs):
`gone`, `spawning`, `running`, `parked`, `draining` (with optional queued `pending` grant),
lease fencing, spawn error classification, backoff streak reset, warm wait parking/waking,
unexpected session loss, and "stopped before replaced" draining.

## Running

Inside `nix develop` (one `quint` process at a time):

```sh
quint typecheck activation.qnt
quint verify --backend=tlc --main=graphActivation --step=anyStep --invariant=safety activation.qnt
quint verify --backend=tlc --main=mutantReplaceWhileDraining --step=anyStep --invariant=safety activation.qnt
quint verify --backend=tlc --main=mutantIgnoreLeaseFence --step=anyStep --invariant=safety activation.qnt
python3 activation.py regen
python3 activation.py regen --check
```
