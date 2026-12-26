# Docs

<!-- IF YOU'RE AN LLM, DO NOT EDIT ANY FILES IN ./DEVDOC/ or ./wiki/ EVEN IF ASKED TO -->

| Directory | What it holds | Who writes it |
|---|---|---|
| [`adrs`](adrs) | Technical decisions: what was chosen, what was turned down, and why | Anyone; the operator accepts |
| [`fdrs`](fdrs) | Functional decisions: how a feature should behave for the person using it | Anyone; the operator accepts |
| [`scratch`](scratch) | Working notes, ledgers and research. Nothing here is a decision | The lane that owns the note |
| [`design-language`](design-language) | The claytxt design language | The claytxt lane |
| [`cli`](cli) | Generated command reference | Generated |
| [`superpowers`](superpowers) | Implementation plans and specs written for agents | The lane that runs the plan |
| `wiki`, `DEVDOC` | The operator's own notes | People only |

## Where a rule or a fact goes

One fact lives in one place, as close as possible to where the work happens. Everything else links to it.

| File | What it's for | Limit |
|---|---|---|
| `README.md`, in any directory | What this is, how to run it, where to start reading | |
| Root [`AGENTS.md`](../AGENTS.md) | The operator's working rules, how to build and check, and the index of everything below | 120 lines |
| Root [`CONTRIBUTING.md`](../CONTRIBUTING.md) | Getting started and the code style, for people | 120 lines |
| `AGENTS.md` in a directory | Only the traps and rules you can't see from the code. Most directories need none | 40 lines |
| A skill, `.agents/skills/<name>/SKILL.md` | A procedure with steps | |
| A decision record | Why, once it's decided | |

- State the rule as it is now. History belongs in the commit or the record.
- If a tool enforces a rule, delete the sentence. If the tool's message doesn't explain itself, add a row to
  [what lint rejects](../src/xtask/README.md#what-lint-rejects).
- A new nested `AGENTS.md`, or a new skill, gets a row in the root index. Not every harness finds them alone.
- When you move or delete what a file describes, fix the file in the same change.

## Decision records

The ADRs and FDRs are together called records. [How ADRs are written here](adrs/2026-12-03-writing-adrs.md) says when
a decision needs one and what goes in it.

- **Commit a record when you write it,** in the same turn, on a branch that is pushed. When the operator accepts it, set
  `status: accepted` and get it onto `main` in the next pull request; don't leave it waiting for the code it describes. A
  record on an unmerged branch is lost when the branch is abandoned.
- **Rewriting a feature from scratch?** Carry its records over first. The code can be replaced; the reasons can't.
- **When a change makes a record wrong,** amend or supersede it in the same pull request.
- **Before closing a pull request or deleting a branch,** run `cargo x guardrails records --stranded`. It lists the
  records that exist only on other branches. Recover them.
- **Name a record by date and topic,** `2026-12-01-drawers-on-keyline.md`, and cite it by topic, as in
  `ADR drawers-on-keyline §4`. There are no new numbers. Records from before 2026-12-26 also answer to the number in
  their `alias`, so `ADR 073` still finds its file. Don't change a topic that others cite.
- **To see what is waiting for a decision,** run `cargo x guardrails records --status proposed`.

## What lint checks

`cargo x guardrails lint` reads the Markdown under `docs/` (except `docs/DEVDOC/log.md`) and at the root, and every
tracked `README.md` and `AGENTS.md`. It skips the legacy daybook stack.

- A relative link must lead to a file (`ERROR_DOC_LINK`). URLs, `#fragments`, and links in other files, such as skills,
  aren't checked, so check those yourself.
- The files with a line limit keep to it (`ERROR_DOC_LENGTH`).
- A record is named `YYYY-MM-DD-topic.md`, with a unique topic of two or more words (`ERROR_RECORD_NAME`), and opens with
  front matter that gives its status, date and relations (`ERROR_RECORD_METADATA`). It must be tracked by git
  (`ERROR_RECORD_UNTRACKED`), and so must every record cited anywhere in the repo (`ERROR_RECORD_CITATION`).
- A scratch note has `Status:`, `Owner:`, `Updated:` and `Scope:`, each at the start of a line, in its first 25 lines
  (`ERROR_DOC_METADATA`). Nobody checks that they're still true.
- A skill's directory has a `SKILL.md`, and root `AGENTS.md` names it (`ERROR_SKILL_DOC`).

What was broken before is exempted in `docs/guardrails.toml`. [How to lower that](../src/xtask/README.md#debt).
