#!/usr/bin/env node

import { $, allProfiles, DOCKER_CMD, run, toolsDir } from "./utils.ts";

const profiles = allProfiles.flatMap((name) => ["--profile", name]);

await run($`${DOCKER_CMD} compose ${profiles} logs ${process.argv.slice(2)}`, {
  cwd: toolsDir,
});
