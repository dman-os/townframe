# Crate review guide: `intxt_capture`

Status: active (review companion for `stack/fp-44-intxt-capture-observer`)
Owner: nodules / PR marshal
Updated: 2026-12-25
Scope: structure, trust boundaries, and key files of `src/intxt_capture/` (~5.8k code + ~3.7k tests).

## 1. What the crate does (and does not do)

- **Pure local observation:** turns agent harness activity and Git worktree changes into `intxt_core::work` datums.
- **No node writes:** writing datums to Cabinet/node is the caller's job (`intxt_nodule` / `day_cli`, in `stack/fp-43` and `stack/fp-45`).
- **Local state boundary:** writes only its own local state file, and only inside worktrees the operator explicitly opted into (`host::enable`).

## 2. Module map (where to look)

| Module | Lines | Responsibility |
|---|---:|---|
| `host.rs`, `host/follow.rs` | ~1.5k | Opt-in consent (`host::enable`), state file persistence, worktree inventory, following one captured Git branch |
| `acp.rs` | ~1.2k | Agent Client Protocol (JSON-RPC) stream observer: turns, tool calls, tool inputs, intent lines |
| `transcript.rs`, `hook.rs`, `intent.rs`, `turn.rs` | ~1.4k | Claude Code hook JSON & JSONL transcript importer + intent line extraction |
| `git.rs`, `git_hooks.rs`, `snapshot.rs`, `observe.rs`, `identity.rs` | ~1.4k | Git index/reflog/commit observation, hook installation, worktree snapshots |
| `*/tests.rs`, `fixtures/` | ~3.7k | Replay tests over `.trace` (ACP) and `.jsonl` (transcript) fixtures + Git hook tests |

## 3. What to scrutinize in review

1. **Consent & state persistence (`host.rs`, `git_hooks.rs`):** verify nothing touches a worktree or installs hooks before `host::enable`, and check the state file versioning/error path (`Error::State`).
2. **Protocol parsing (`acp.rs`, `transcript.rs`, `intent.rs`):** check how unknown ACP events, malformed JSONL lines, and tool inputs are handled (redaction/size bounds vs strict errors).
3. **Known gaps already declared in `lib.rs` (no need to re-flag unless priority changed):**
   - State stores the full index listing (heavy on huge repos).
   - No native `jj` observation (`JjObservation` / `JjOperation`); `jj` exports appear as plain Git ref moves.
   - Only `refs/heads/*` branches are observed (no tags).
4. **Cross-reference note:** `lib.rs` cites November's ADRs 039/040 on `stack/intxt-58-transcript-gaps`; this line reuses those ADR numbers for other decisions. Flag if those docs should be reconciled post-flashpoint.
