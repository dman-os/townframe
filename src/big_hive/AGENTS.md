# Traps in `src/big_hive`

## The big_sync ↔ keyhive race: read before diagnosing a sync flake

> [!WARNING]
>
> Waves of `our own policy denied a pull; retrying` are NOT a bug in the task lifecycle. Do not "fix" them by parking, cancelling or gating the retries.

A peer's replay can name a document before our keyhive has pulled the grant that lets us read it. The pull is then denied
by our own policy, the fetch fails, its item holds the part's cursor, and the driver's backoff tries again. Once the
grant lands, the retry succeeds. That is how sync races keyhive on purpose. The head of [`sync.rs`](sync.rs) has the
whole sequence.

The retries are the symptom. If they never end, the keyhive side is what failed, so look there first. Each refusal
(`Refusal` in `sync/backend.rs`) says where:

| Refusal | What is behind |
|---|---|
| `LocalPolicy` | Our Keyline. `local_state` in the log line gives the standing of the provider and of us, and how many delegations we ever received. None received: the keyhive round never brought the grant |
| `Unknown` | The peer refused, a round completed, and we still hold no delegation. Its keyhive didn't send one, or ours didn't admit it |
| `Entitled` | The peer. We hold the grant, and it refused all the same |
| `RemoteNotFound` | The peer's tree. Its part names a document that its tree doesn't have yet |
| `Unreconciled` | The round itself failed. Look for `no keyhive round: …` just before (`facade/net.rs`) |

A revoked grant is settled and not retried, so it never shows up here.

`INSTR` lines are off under any plain level. Name the target to see them: `RUST_LOG_TEST=info,instr=info`.

For a hang that only shows under load, follow the `stress-sync-investigation` skill.
