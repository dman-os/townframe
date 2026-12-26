#!/usr/bin/env node

import { $, DOCKER_CMD, run, toolsDir } from "./utils.ts";

const profiles = process.argv.slice(2).flatMap((name) => ["--profile", name]);

await run($`${DOCKER_CMD} compose ${profiles} up -d`, { cwd: toolsDir });
