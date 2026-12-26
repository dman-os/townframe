---
status: accepted
date: 2026-12-03
alias: ADR 000
---

# How ADRs are written here

**Status:** Accepted (operator, 2026-12-03). Applies to ADRs written from now on; earlier ADRs are not rewritten.

**Related:** CONTRIBUTING.md (what `cargo x guardrails lint` checks in a record).

## Context

`docs/adrs` holds the decisions the system is built on: 60-odd records, most of them in the shape Michael Nygard
proposed (Context, Decision, Consequences), plus two sections of our own (Deferred, Review notes). Nothing wrote that
shape down, and no ADR records what was weighed and turned down, so a later reader who meets a rejected idea again
cannot tell whether it was considered. Settled designs have also been accumulating in `docs/scratch`, where they read
like decisions but are not recorded as such.

The common published formats are Nygard's original and MADR (Markdown Any Decision Records, adr.github.io/madr), which
adds decision drivers and the options considered with their pros and cons. This record takes Nygard's shape, which our
ADRs already use, and adds MADR's considered options.

## Decision

### 1. When a decision gets an ADR

A decision gets an ADR when it is hard to reverse, shapes several crates or the wire or storage format, or settles a
question someone is likely to reopen. A scratch design whose decisions the operator has accepted is promoted to an ADR
(the ADR states the decisions; the scratch doc may stay as the working detail it links to). Code-level choices stay in
module docs (`//!`), not ADRs.

### 2. File and header

- File: `docs/adrs/YYYY-MM-DD-short-topic.md`: the day it was first written and two or more lowercase words joined by
  hyphens. The date sorts the directory; the topic is the identity. It does not change when the record is accepted.
- Cite a record by its topic: `ADR drawers-on-keyline §4`. Older records also answer to the number in `alias`.
- Front matter, then the title `# <the decision, as a phrase>`:

  ```yaml
  ---
  status: proposed
  date: 2026-12-01
  supersedes: [an-older-topic]
  amends: [another-topic]
  related: [a-third-topic]
  ---
  ```

  | Field | Meaning |
  |---|---|
  | `status` | `draft` (not ready to read), `proposed` (waiting for the operator), `accepted`, `deferred` (sound, not now), `rejected`, or `superseded` |
  | `date` | The date in the file name |
  | `supersedes`, `amends`, `related` | Topics of other records. Leave out the ones that are empty |
  | `superseded_by` | Required on a superseded record, and only there |
  | `alias` | The number a record had before 2026-12-26. Never add one |

- A `**Status:**` paragraph under the title adds what the field cannot say: who decided, when, and which part is
  settled when only part is. `**Evidence:**` (optional) says where the measurements behind the record live. A few words
  on each relation go in the text, where the reader needs them.

### 3. Sections

1. **Context.** The problem and the forces, as facts with pointers (`file:line`, measurements, earlier ADRs). No
   solution yet.
2. **Considered options.** Each serious option, including the one chosen, with what it costs and what it buys. For each
   rejected option, the reason it lost, in one or two sentences. This is the section a reader checks before reopening a
   question, so an option discussed and dropped belongs here even if it lost quickly.
3. **Decision.** What is decided, as numbered decisions where there are several, each stated so code can be checked
   against it. Who decided and when, for anything decided after the first draft.
4. **Consequences.** What follows, good and bad: what becomes easier, what becomes harder, what must now be built or
   changed, and what is accepted as a cost.
5. **Deferred.** (optional) What was knowingly left open, and where it is tracked (a ledger item).
6. **Review notes.** (optional) Later amendments, dated, each saying what changed and why. An ADR is amended in place
   this way while the change refines it; a decision that reverses it gets a new ADR that supersedes it.

### 5. A record is not lost

A record is committed when it is written, and a record the operator accepts goes to `main` in the next pull request, not
with the code that implements it. `cargo x guardrails lint` fails on a record git does not track and on a citation of a
record that is not here. `cargo x guardrails records --stranded` lists the ones other branches hold.

### 4. Style

Plain sentences, one fact at a time; decisions stated as rules, not narratives. State the mechanism, not only the name
of the thing. Code stays authoritative for details: an ADR says what and why, and the code's module docs say how.

## Consequences

- New ADRs carry a Considered options section; reviewers can ask for an option that was discussed and is missing.
- The settled scratch designs (one Document machine per document, the shared endpoint, part-store namespaces) are due
  to be promoted.
- Existing ADRs keep their shape; one gains a Considered options section only when it is next amended.

## Review notes

- **2026-12-26:** records are named by date and topic instead of by number, and carry front matter (§2); §5 is new. Six
  numbers had been taken twice by lanes working at the same time, and 23 records existed only on branches or, for one,
  only in a session transcript. Considered and dropped: a registry of reserved numbers (every lane edits one file, and
  nothing makes them), numbers assigned at merge (every citation changes at merge), and rewriting the 4,000 existing
  citations by number (generated wire schemas and frozen migrations quote them, so the numbers have to resolve anyway).
