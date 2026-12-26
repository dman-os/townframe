---
name: delegating-to-subagents
description: Launch, resume, brief and verify subagents, and wait on long background runs without stalling. Covers pi's background and resume behaviour, the prompt contract for a bounded fork, and how the manager checks liveness and reviews a report. Use once the operator has agreed to subagents, when a resume fails, or when waiting on work that runs in the background.
---

# Delegating to subagents

Ask before ever using subagents.

## Launching and resuming in pi

- Launch with `run_in_background: true`. A background subagent returns a resumable agent id immediately. A **foreground**
  one returns only its result and is then cleaned up, so `resume` answers `"Agent not found … may have been cleaned up"`.
- **Reuse one agent across tasks** with `resume: <id>`. Each fresh agent reads the codebase again, and that costs.
- Start a fresh one only when `resume` says that the old one was cleaned up. First recover its findings from
  `~/.pi/agent/sessions/<proj>/<session>/tasks/<id>.jsonl` and fold them into the new prompt.
- pi truncates output at 50 KB or 2000 lines, which is too generous. Set your own limits.

## What to hand over

**Bounded, reviewable** work: one item per fork, not a workstream. Forks have died mid-work, timed out because they ran
the full suite, and decided product questions they had no authority to decide. So the prompt:

- names the single item, and the files to touch;
- says what to verify: `cargo clippy -p <crate>` and the narrowest affected test;
- **forbids** full-suite runs, which time out and buy nothing;
- asks for product and design questions to be reported, not answered;
- asks for the exact commands that were run.

## Taking the work back

Never take a report on trust. Read the diff, then rerun the targeted test and Clippy yourself. A fork that reports a
timeout may still have finished the implementation.

## Waiting

- End a turn on background work only when the harness will report that it completed, such as a background shell command
  whose exit starts the agent again. Without that, keep the turn alive: poll, or run it in the foreground. A run that
  dies otherwise leaves an agent that looks busy and does nothing.
- Never detach locally (`setsid`, `nohup`, a trailing `&`). The harness then tracks only the launcher, which exits at
  once. Use its own background mode. Detach only for a remote run that the turn polls.
- Don't relay "still running". When a subagent says it is waiting, look for live cargo or nextest processes and recently
  touched files. If nothing moves, stop it and continue from the working tree.
- Don't idle. When you start a long run, say how long it should take, and do other work in the meantime.
