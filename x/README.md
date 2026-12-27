# Scripts

TypeScript that Node runs as it is. The scripts are on your `PATH` in the dev shell: `daytxt.ts --help` works from
anywhere. Outside it, run them with `node x/<script>.ts`. The comment at the top of each one says what it does.

| To | Run |
|---|---|
| Run daytxt: desktop, web, Android, the showcase | `daytxt.ts <command>`; `--help` lists them |
| Build the guest components, and test and lint the UI crates | `check-daytxt.ts`; `--prepare-only` builds and prints the `DAYTXT_*` variables |
| Build and serve the web app | `daytxt-web.ts` |
| Take a screenshot of the web app, or drive it | `daytxt-gui.ts` (skill `daytxt-gui-loop`) |
| Release and deploy the web app | `daytxt-release.ts`, `daytxt-deploy.ts` ([how](../src/infra/daytxt_web/README.md)) |
| Serve one of the smaller browser hosts | `big-node-web.ts`, `big-hive-web.ts`, `big-automata-web.ts`, `iroh-blobs-opfs-web.ts` |
| Run the pinned Dioxus CLI | `dx.ts`, which installs it the first time |
| Regenerate the token CSS, or check the kit's stylesheets | `design-tokens.ts`, `check-kit-bundle.ts` |
| Type check the TypeScript packages and these scripts | `check-tsc.ts` |
| Run and compare benches, read timings | `bench.ts`, `build-timings.ts`, `census-report.ts`, `instr-summary.ts` (skills `benchmarking`, `perf-investigation`) |
| Update the WIT dependencies | `wit-fetch.ts` |

The scripts import `node:` modules and each other, and no npm package, so that they run where nothing is installed yet.
Shared helpers are in `utils.ts` and, for the web servers, `serve.ts`. The types have to be ones that Node can erase: no
`enum`, no parameter properties.

```sh
treefmt x                   # formats and lints them
pnpm exec tsc -p x          # type checks them
node --test x/*.test.ts     # tests them; the test of install-dx.ts also needs cargo
```

## WIT dependencies

The WIT packages that the crates import are checked in. Each `src/<crate>/wit/deps` links into `src/wit_deps`, or to the
crate that owns the package when it's ours. After changing a `wkg.lock`, a `wkg.toml`, or what a crate's
`wit/*.wit` imports, run this in the dev shell and commit the result:

```sh
node x/wit-fetch.ts
```

Never run `wash wit fetch` inside a crate, and don't edit a file under `wit/deps` or `src/wit_deps`: the next run replaces
it.

## Supporting services

`tools/compose.yml` describes them, grouped by profile: `db`, `auth`, `cli`, `otel`, `wasmcloud`. They read
`tools/.env`.

```sh
compose-up.ts db          # start the services of a profile
compose-logs.ts
compose-down.ts           # stops them AND deletes their volumes
psql.ts                   # a shell on the database
```

Given no profile, `compose-logs.ts` and `compose-down.ts` take `db`, `auth` and `cli`. `DOCKER_CMD=podman` uses Podman.
daytxt and the node need none of these.

## Left over

`check-dayb.ts`, and the `gen-ffi-dayb.ts` it calls, belong to the legacy app.
