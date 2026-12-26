# What other people's lexicons teach our own data schemas

Status: Research and proposals. Decisions are marked as such; the rest is a map, not a plan.
Owner: intxt
Updated: 2026-12-22
Scope: Lexicons for documents, comments, patches, agent sessions and agent identity as of December 2026, what each says about a weakness or an opening in intxt's records, and the resulting record shapes. It follows the wider November survey, recovered beside it as [atproto-generic-lexicons.md](atproto-generic-lexicons.md).

Nothing here has to be adopted. intxt's records came out of studying forges, and on commits, ranges and patches they already say more than the lexicons below. The use of this page is to choose which gaps to fix before the UI is polished around the shapes we have.

## In one table

| Subject | What they do | Where that leaves us |
|---|---|---|
| Agent session | aligned.click and Languid publish turns; vibescrobble publishes one status line at a time | We record more. We did not record tool inputs, models or token use, or say what was withheld. **Done 2026-12-22.** |
| Why, during the work | vibescrobble's hook reminds the agent to post what it is doing | We had nothing between the request and the diff. **Intent lines, done 2026-12-22** |
| Text | An object of text plus flavour: Tangled `markup.markdown`, markpub, Margin's `body.format` | We hold Markdown in plain strings with the flavour in a code comment. **Proposed: `text`** |
| Patch under review | Tangled: a patch is an immutable `base`/`head` pair on a ticket, a review round names one commit | Same idea, ours has more kinds of base. We have three diff records that don't share a word for "the state compared". **Proposed: shared states** |
| Comment anchor | Margin: the W3C quote with prefix and suffix; Leaflet: block path and offset | Our unported November anchor is stronger, but doesn't record what the text was compared against. **Fix when it is ported** |
| Who the agent is | did.bot: the server says who operates an account and the operator says the same | Our identity draft has one side only. **For the nodules lane** |

## Agent sessions

**aligned.click** (`click.aligned.chat.message`, live). One record per turn: `session`, `role`, `text`, `model`, and `steps[]` of `{tool, summary, failed}`. Tool output is never published. Two ideas are worth having:

- `withheld: true` on a turn that happened and was not published, so a partly published conversation has *visible holes*; without it, an answer to a question that was held back reads as an answer to whatever came before. Ours goes further, marking the part (input, output, diffs) and not only the turn.
- A redaction inside text is a run of `█` of **fixed width**, so its length says nothing about the words. We refuse to publish a private path or id instead of covering it. If redaction inside a message is ever wanted, this is the shape.

**Languid.** Splits a call `{tool, argumentsJson, callId, index, cwd?}` from its result `{output, isError, startedAt, finishedAt, decision?}`. Arguments are JSON **text**, which we took too, for the reasons under [tool inputs](#tool-inputs-are-text). `decision`, what the person answered when the tool asked permission, is something we see over ACP and still drop. Worth adding: "the reviewer approved this" is part of why.

**vibescrobble** (`com.vibescrobble.scrobble`, live). `text`, `emoji`, `createdAt`, and optionally `model`, `effort`, `agentType`, `parent`, `repo`, `usage`, `task`, `artifacts`. It does **not** capture a session: `usage` is token sums since the last post and `text` is a line the agent wrote. In 327 live posts nobody used `task` or `artifacts`. What it teaches is the prompt: plain and factual, because an agent treats urgent text from a hook as an injection attempt, and rightly.

**ACP.** `name` is now a standard member of a tool call. Token usage is a draft; its `inputTokens` includes cached input. `agy` already reports usage with cached input left out, so the same field means two things in the wild, and we record nothing from it.

## Text

| Lexicon | Shape |
|---|---|
| `org.tangled.markup.markdown` | `text`, `blobs[]`, `mentions[]` |
| `at.markpub.markdown` | `text`, `flavor` (gfm, commonmark), `extensions[]`, `renderingRules`, `frontMatter[]` |
| `at.margin.note#body` | `value`, `format` (a media type, default `text/plain`), `uri` |
| `site.standard.document` | `textContent` (plain, in 95% of records) beside an open `content` union (in 8%) |
| daybook's old `note` | `mime`, `content` (Automerge text) |

Two failures are visible. A closed list of flavours needs a new release for every format. And an open `content` union with nothing readable in every case is what 92% of standard.site's writers leave out: `textContent` is what readers actually use.

**Proposal (operator agreed to the idea, 2026-12-21): `text`**, daybook's `note` revived under a plainer name.

```text
text
  mime      text/markdown; variant=GFM        media type, RFC 7763 for Markdown
  content   Automerge text                    always readable as text, whatever the mime
```

- The media type is the open vocabulary, already governed by someone else, with a parameter for the flavour. A reader that doesn't know it shows the characters.
- Nothing else goes in it. A title, a path, tags or mentions are sibling datums on the same document: `path` + `text` is a file, `title` + `text` is a note. That is where extensions go, so the base never grows an opinion.
- Text nobody edits stays a string: a message, tool output, a commit message. Automerge text costs an operation per edit and buys nothing for text that is written once.

### What there is to consolidate in our own cartridges

Less than feared. No cartridge outside the retired daybook stack ships a text datum.

| Where | What it is | What happens |
|---|---|---|
| `src/daybook_types` `note` | `{mime, content}`, the ancestor | Legacy; gives the shape |
| `src/micro_lab_manifest` `org.example.note` | `{value}`, plain string, edited in the Lab | First user of `text`: shared notes are what it is for |
| `intxt.title.description` | Markdown in a string, flavour only in a comment | Becomes a sibling `text` |
| `intxt.work.gitCommitResult.text`, `githubPull.body` | Written once, or copied from the forge | Stay strings |
| Theme lab | CSS as text (planned) | `text` with `text/css` |
| Test fixtures | `org.example.note` in fourteen crates, each with its own shape | Leave. They test the machinery, not a vocabulary |

It needs an owner outside intxt, since a cartridge can only register records under its own authority: the generic datums already carry a "migrate before beta" mark (D39), and `text` should be born in the shared cartridge.

## Tool inputs are text

`unknown` (any JSON object) is the settled way for a cartridge to hold data it has no schema for (nodules, 2026-11-18, theme lab first). It was not built past the compiler, and it doesn't fit here. A value at an undescribed position:

| In | Out |
|---|---|
| `1.5` | kept, as a float |
| `1.0` | not told apart from `1` |
| `"$id": …` | refused: `$` names belong to the data model |
| `18446744073709551615` | refused: integers past 2^53 |
| key order | lost |

A theme's author can live with those rules. A tool's input was written by somebody else's tool, and refusing it would lose the turn. As JSON text it is stored and read back byte for byte, which `intxt_nodule`'s session test proves with such an input. (Capture parses the harness's message first and writes the text itself, so keys come out sorted and an integer past 2^64 as a float.) The price is that nothing can query inside it, and a structured copy can be added beside it if a tool's input ever earns a schema.

Atproto's own data model has no floats at all, so an export would need the text form anyway.

## Diffs and review

**Tangled** (`org.tangled.review.patch`, `submitPatch`, `unspecced.round`). A patch is `{ticket, base, head, source{repo, branch}}`, immutable, its record key the hash of its content, and only the server writes it. A new push is a new patch, never an edit. A review round names the exact commit reviewed and a state. The bytes stay in Git. No comment has a line anchor yet, so there is nothing to interoperate with there.

Ours are three facts about one change, and all three are needed. In a sample of our own sessions 455 shell calls wrote files against 53 edit-tool calls, so what the agent *reports* is mostly not what *happened*:

| Record | Says | Compared against |
|---|---|---|
| `toolCall.diffs` | what the agent's tool reported | nothing named |
| `worktreeOp` | what was observed on disk | the previous observation |
| `gitCommitEntry` | what was committed | `base` commit |

**Proposal.** One word for a state, `{commit}` or `{worktree op}`, and every diff a pair of them. Then "since I last looked" and "the tests' run against this exact tree" are the same query as "this commit", and a stored patch is a cached view of a pair instead of a fourth kind of fact.

**Anchors.** November's (`8f0820c90`, `8c5f573f4`, still to be ported) placed 1,130 comments through a rebase experiment. Known limits: it needs Git, it only takes exact text, it loses moved code, it names whole lines, and it doesn't record which base the commenter was looking at. The last one is the cheap fix, and is lost for good if left out at first: a comment on a removed line means nothing without it.

## Identity

**did.bot** writes two records. The server's `bot.did.registration`: `{did, operator, lineage[], kind, createdAt}`, which the account itself can't change. And the person's `bot.did.operator`: `{subject, creates[], createdAt}`. A reader trusts the pair only when they agree, so neither an agent claiming a famous operator nor an operator claiming someone's agent gets anywhere.

[identity-layers.md](identity-layers.md) has the person's side. What it lacks is the second signature, and the one natural signer we have is the node that runs the agent. Waits for the nodules lane.

## Where interoperating would pay

At the border, never by storing somebody else's record as ours:

1. Tangled patches and tickets, in and out, when there is a second forge.
2. `site.standard.document` for an intxt somebody wants to publish as an article. About 190,000 records a week, so it is the one with readers.
3. Agent Trace (which lines came from which model) as an export. We would have to say "unknown" for most lines.
4. Status posts to vibescrobble from intent lines, opt in.

Nothing for sessions, comments or tool calls is ratified anywhere, so there is no standard to miss. The [November survey](atproto-generic-lexicons.md#engagement) lists where to bring one.

## The session records now

`+` is new on 2026-12-22. `?` is optional.

```text
agentSession                          one per session
  harness  sessionId  cwd
  title?  additionalDirectories[]  parent?
+ withheld[]          turns | parent

promptTurn                            one per request, until the agent stops
  seq  at  parentTurn?  stopReason?
+ endedAt?
+ models[]            {model?  inputTokens?  outputTokens?  cachedReadTokens?  cachedWriteTokens?}
+ withheld[]          parentTurn
  messages[]          {id  seq  at  kind  text}
+                     kind: intent
  toolCalls[]         in the same order as messages, by seq
    id  seq  title  kind  status  cwd?  locations[]
+   name?             the tool: Bash, read_file
+   input?            what it was called with, as JSON text
+   at?  endedAt?
    output?
    diffs[]           {path  patch}
+                     linesUnknown: the tool didn't say where in the file this is
+   withheld[]        title | input | output | diffs
```

An absence always has one of two meanings now, and the record says which. Listed in `withheld`: the author had it and left it out. Not listed: the agent's tool never reported it.

## Next, by how much a reviewer would notice

1. Render Markdown in messages, and use the real diff viewer. No schema change.
2. The person's answer to a permission request, on the tool call.
3. `text`, with an owner.
4. Shared diff states, before comments are ported, since comments are what will depend on them.
5. A comment's compared-against state, at the first release of comments or never.

## Sources

Clones read on 2026-12-21: `tangled.org/tangled.org/core` `bbe9bcb`, `tangled.org/lexicon.community/lexicons` `c528255`, `tangled.org/standard.site/lexicons` `549453e`, `tangled.org/permadeath.com/didbot` `0d714a2`, `tangled.org/permadeath.com/vibescrobble.com` `461402c`, `github.com/hyperlink-academy/leaflet` `f8db533`, `github.com/paddinglabs/margin` `2714621`. Others through Lexicon Garden: open `https://lexicon.garden/nsid/<nsid>`, follow the redirect and append `/llms.txt`.
