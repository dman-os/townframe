#!/usr/bin/env node

import { $, allProfiles, DOCKER_CMD, run, toolsDir } from "./utils.ts";

const args = process.argv.slice(2);
const profiles = (args.length ? args : allProfiles).flatMap((name) => [
  "--profile",
  name,
]);

await run($`${DOCKER_CMD} compose ${profiles} down -v`, { cwd: toolsDir });
