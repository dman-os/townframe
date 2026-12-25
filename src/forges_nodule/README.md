# forges_nodule — forge reads for other cartridges

The `forges` cartridge's nodule: reads pull requests from a forge for callers such as intxt, so
that no caller holds forge credentials. It is TypeScript on [`big_ndk_ts`](../big_ndk_ts), using
the [`forges`](https://www.npmjs.com/package/forges) library (0.4.1) inside a QuickJS component.
Its only way out is `cx.fetch` through the host's egress, which admits the cartridge's `#net`
permbind for `api.github.com:443` (GET only) after an explicit grant.

**Anonymous public reads only.** The `credentials` SQLite local-state declaration reserves the
MVP storage choice, not a working sign-in path. Sign-in belongs here, not in intxt. It needs
host-managed storage and injection: no tokens in records, config, logs, URLs or the JS heap.

Served: GitHub on `github.com`. Any other forge or instance answers `UnsupportedForge`.

## Methods

The two JSON procedures use [TypeScript-authored Lexicons](src/lexicons.ts). The
[recipe](src/cartridge.ts) validates the documents with `@atproto/lex-document` at build time;
[operations](src/operations.ts) exports their wire types via `@townframe/forges_nodule` and
checks semantic rules such as cursor/head pairing. Callers need these methods, not `#net`.

- `org.example.forges.listPullRequests`:
  `{repo: {forge, instance, path}, state?: "open" | "closed" | "all", page?: {perPage?, cursor?}}`
  → `{items: PullRequestSummary[], cursor?}`.
- `org.example.forges.getPullRequest`:
  `{repo, number, head?, commits?: {perPage?, cursor?}, files?: {perPage?, cursor?}}`
  → `{pullRequest, commits: {items, cursor?}, files: {items, cursor?}}`.

Errors (`operationError`): `UnsupportedForge`, `NotFound`, `AuthenticationRequired`,
`Forbidden{reason}`, `RateLimited{resetAt?}`, `Upstream{status, message}`, `Unavailable`,
`InvalidCursor`, and for `getPullRequest` `Moved{head}`. The kit adds `{Context: "DeadlineExceeded"}`
and `{Context: {MissingAuthority: ...}}` for an ungranted permbind.

### One revision per answer

GitHub lists a pull request's commits and files at its current head, not at a revision. So
`getPullRequest` reads the pull request, then the requested commits and files pages, then the
pull request's head again: if it moved, nothing is answered but `Moved{head}`, because pages of
two revisions do not belong together. A caller passes the `head` it reviewed with any later page;
a cursor without `head` is `InvalidRequest`, and a `head` that is no longer current is `Moved`.

### Cursors

Treat cursors as opaque. They carry GitHub's `Link` paging query relative to the API origin.
`listPullRequests` addresses the next page by the same owner/repository path; commits and files
use the numeric repository ID checked against the PR (`/repositories/943015181/pulls/563/files?per_page=5&page=2`).
Other origins, listings, PR numbers or query keys are `InvalidCursor`.

### Patches

Each file carries `patchState`: `inline` (the hunks are in `patch`); `omitted` (lines changed but
GitHub left the patch out, typically for size: read the file at both revisions); `none` (no
changed lines: a binary file, a pure rename or mode change, or an empty file).

### Cost

Anonymous GitHub reads are limited to 60 requests an hour per IP. `getPullRequest` makes six: the
pull request, its check runs and combined status (`forges`' `threads.get` reads both), a page of
commits and of files (concurrently), and the pull request again. `listPullRequests` makes one.

## Build and install on a native node

In `nix develop` at the repository root, with Node 24, workspace dependencies (`pnpm install
--frozen-lockfile`) and WIT dependencies available:

```sh
cargo build --locked -p day_cli --bin day
export DAY="$PWD/target/debug/day"
cd src/forges_nodule
export BIG_NDK_TS_RUNTIME=/absolute/path/to/runtime.wasm
pnpm build
```

[Build](tools/build.ts) typechecks, bundles with Rolldown and componentizes with the
[pinned QuickJS runtime](../big_ndk_ts/runtime/README.md). Keep the resulting **pair**:
`dist/forges.json` (unsigned recipe, including BLAKE3 digest and size) and
`dist/forges_nodule.wasm`. With a trusted pair from this source revision, skip `pnpm build`;
installation does not need the runtime toolchain. The digest binds the files together, not to a
trusted publisher. Only install artifacts you trust: the selected node signs them as its own.

```sh
export DAY_NODE=/absolute/path/to/a/private/node
"$DAY" node init --json             # only for a new directory
"$DAY" node start --bg
id=$(node tools/install.ts)         # or pnpm run install:cart to print the id
# The installation enables the nodule but does not grant network access.
permission=org.example.daybook.cartridges.setCartridgeGrant
"$DAY" exec "$permission" "{\"cartridgeId\":\"$id\",\"grant\":\"net:api.github.com:443\",\"value\":{}}"
"$DAY" exec org.example.forges.getPullRequest \
  '{"repo":{"forge":"github","instance":"github.com","path":"dman-os/townframe"},"number":563,"files":{"perPage":2}}'
# Withdraw by omitting value:
"$DAY" exec "$permission" "{\"cartridgeId\":\"$id\",\"grant\":\"net:api.github.com:443\"}"
"$DAY" node stop
```

The [operator](tools/install.ts) uses `day exec` to upload the component, stage its content and
Lexicons, publish with the returned pins under `<publisher DID>/forges`, resolve and verify the
exact signed pin, install and enable. It needs one running server throughout. Reinstalling the
same pair is safe. Labels are immutable: a different build (even a fresh snapshot of the same
source) needs a new version in `src/cartridge.ts` or a fresh node. The `credentials` declaration
carries no data. Do not pass a GitHub token to any of these commands.

## Tests

From this directory with `DAY` and `BIG_NDK_TS_RUNTIME` as above:

```sh
pnpm test                       # handlers and Lexicons under Node
PASEO_PORT=<port> PASEO_PORT2=<port> pnpm test:component
PASEO_PORT2=<port> pnpm test:node
FORGES_LIVE=1 pnpm test:node    # opt-in; uses the production pair already built above
```

`test:component` builds the fixture component, serves the fixture over loopback on `PASEO_PORT2`
and the component with `wasmtime serve -Sp3 -Scli -Wcomponent-model-async` on `PASEO_PORT`
(`wasmtime` on `PATH` or in `WASMTIME`). It checks that the component answers exactly as the
handlers do natively, page after page; that the capability header rides on every read; `Moved`,
rate limit and `NotFound`; the egress's `MissingAuthority` passed on and a `Denied` failing the
call; a budget running out while waiting for an answer and mid-body, with the forge connection
closed; the 4 MiB input and 16 MiB answer bounds; and that Wasmtime's peak RSS stays under
512 MiB (about 160 MiB measured).

`test:node` uses real dispatch and egress on a disposable Linux `day` node. The default test
builds `forges-fixture` against `host.daybook.internal` with host loopback enabled only on that
node. It checks repeat installation, refusal, grant, paging, `Moved`, header stripping and
withdrawal. Run the fixture tests sequentially: they share loopback ports and fixture outputs.
`FORGES_LIVE=1` instead checks the production pair against the recorded public GitHub #563
revision, first commit and patch SHA-256. Recheck the reference if the PR changes. Both variants
validate responses against the published schemas and stop and remove their node. Neither tests
browser `wcmp` linkage, authenticated reads, or an intxt UI.

### Browser proof

From the repository root in `nix develop`, install the workspace with `pnpm install
--frozen-lockfile` and export `BIG_NDK_TS_RUNTIME` as above. The dedicated Playwright config
requires the runtime; the normal webnode suite doesn't build a JS component by default.

```sh
export BIG_NODE_WEB_DEV=1
pnpm -C src/big_node_web exec playwright test -c forges.config.ts
FORGES_LIVE=1 pnpm -C src/big_node_web exec playwright test -c forges.config.ts
```

For assigned ports, set `BIG_NODE_WEB_PORT` and `BIG_NODE_WEB_TLS_PORT` before both runs.
The page installs the production recipe and handler on an ephemeral worker node. It calls as
operator over MessagePort XRPC, not as an intxt micro. The service gets only a temporary
`net:api.github.com:443` grant. Both refused list calls must answer `MissingAuthority` without
fetching. The default run intercepts GitHub requests at the browser boundary and moves the head
between reads to check `Moved`. The live run makes anonymous HTTPS requests with certificate
verification on and checks Townframe #563 against the same SHA-256 as the native proof. It needs
public access, available GitHub quota and the recorded PR revision. It does not test Daytxt
consent controls, a micro's method grants, private repositories or mobile rendering.

On 2026-12-15, Chromium on Linux (`wasm-dev` webnode, `wcmp` and the pinned WASI 0.3
QuickJS runtime) returned open PR [#563](https://github.com/dman-os/townframe/pull/563),
repository `943015181`, base `2de3b1b1cb30ad905e19e6c4c870d4e7defe9aa6`, head
`36a97982cc47861bfdc8b4249edf1fcff059a246` and first commit
`1ab8882007201cbcb5e282e58af80bb01918e93c`. The first file's patch (`docs/adrs/022-authority-actors-capabilities-and-grants.md`,
`@@ -117,6 +117,8 @@`) matched the direct API response byte for byte by SHA-256
`5314411b2198ed2a02ec8eaed1f82757c27c83eda10e504086c4177ecbdd385b`.
The [regression fixture](../big_node_web/e2e/forges.proof.ts) models the compressed-length
mismatch seen on the commits endpoint: Fetch decoded 1,949 gzip bytes to 9,125 bytes but CORS
exposed only the wire length. The browser transport now frames the decoded bytes for WASI.
