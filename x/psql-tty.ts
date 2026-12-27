#!/usr/bin/env node

import { $, DOCKER_CMD, run, toolsDir } from "./utils.ts";

await run(
  $`${DOCKER_CMD} exec -i townframe_postgres_1 psql -U postgres -v SEARCH_PATH=zitadel,spicedb,granary,btress ${process.argv.slice(2)}`,
  { cwd: toolsDir },
);
