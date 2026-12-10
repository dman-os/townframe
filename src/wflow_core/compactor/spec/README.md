# CompactorMachine: Quint/TLC Model

`compactor.qnt` models [`CompactorMachine`](../../compactor.rs): snapshot upload -> monotonic
pointer commit -> snapshot GC + bounded log trimming, concurrent appends, shutdown flush, and
non-spinning exponential backoff on failures.

## Running

Inside `nix develop` (one `quint` process at a time):

```sh
quint typecheck compactor.qnt
quint verify --backend=tlc --main=graphCompactor --step=anyStep --invariant=safety compactor.qnt
quint verify --backend=tlc --main=mutantTrimThroughFrontier --step=anyStep --invariant=safety compactor.qnt
quint verify --backend=tlc --main=mutantAdvanceOnUpload --step=anyStep --invariant=safety compactor.qnt
python3 compactor.py regen
python3 compactor.py regen --check
```
