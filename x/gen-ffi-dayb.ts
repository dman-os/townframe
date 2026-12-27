#!/usr/bin/env node

import { $, output, root, run } from "./utils.ts";

const generated = `${root}/src/daybook_compose/composeApp/src/commonMain/kotlin/`;
const metadata = JSON.parse(
  await output($`cargo metadata --format-version 1 --no-deps`),
);
const library = `${metadata.target_directory}/debug/libdaybook_ffi.so`;

await run($`cargo build -p daybook_ffi`);
await run(
  $`cargo run -p daybook_ffi generate --library ${library} --language kotlin --out-dir ${generated} --no-format`,
);
