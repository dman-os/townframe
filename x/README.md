# Scripts

Deno scripts, on your `PATH` in the dev shell: `daytxt.ts --help` works from anywhere. Outside it, run them with
`deno run --allow-all x/<script>.ts`. The comment at the top of each one says what it does. Shared helpers are in
`utils.ts`.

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
| Type check the TypeScript packages | `check-tsc.ts` |
| Run and compare benches, read timings | `bench.ts`, `build-timings.ts`, `census-report.ts`, `instr-summary.ts` (skills `benchmarking`, `perf-investigation`) |
| Update the WIT dependencies | `wit-fetch.ts` |

Lint them with `deno lint`, and type check them with `deno check x/`.

## WIT dependencies

The packages that the crates' WIT imports are checked in: one store directory holds one copy of each, and each crate's
`wit/deps` is made of symlinks into it. Run `x/wit-fetch.ts` after changing a `wkg.toml`, a `wkg.lock` or a WIT import,
and commit what it changed. Nothing fetches them when you enter the shell. Don't edit a file under `wit/deps`: the next
fetch replaces it.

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

`*-dayb.ts`, `gradle.ts` and `lint-kt.ts` belong to the legacy app. `dev.ts`, `test-rust.ts`, `dev-gran.ts`,
`build-btress-http.ts`, `deploy-btress.ts`, `db-mig*.ts` and `db-seed*.ts` name crates that no longer exist, and fail.
