#!/usr/bin/env node

import { $, root, run } from "./utils.ts";

await run(
  $`pnpm -r --filter !@townframe/btress_* --fail-if-no-match exec tsc --noEmit`,
  { cwd: `${root}/src` },
);
await run($`pnpm exec tsc --noEmit -p x`);
