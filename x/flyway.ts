#!/usr/bin/env node

import { $, DOCKER_CMD, run, toolsDir } from "./utils.ts";

const { DB_NAME = "", MIG_DIR = "" } = process.env;

await run(
  $`${DOCKER_CMD} compose --profile cli run -e DB_NAME=${DB_NAME} -e MIG_DIR=${MIG_DIR} --rm flyway ${process.argv.slice(2)}`,
  { cwd: toolsDir },
);
