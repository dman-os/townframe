#!/usr/bin/env -S deno run --allow-all

import { $ } from "./utils.ts";

// The desktop app's JVM finds `target/debug/*.so` and its native libraries (AWT, Skiko, audio)
// only through LD_LIBRARY_PATH. The `android` dev shell lists the latter in DAYBOOK_LIBRARY_PATH.
const libraryPath = [
  $.env.DAYBOOK_LIBRARY_PATH,
  $.relativeDir("../target/debug/").toString(),
].filter(Boolean).join(":");

await $`./gradlew ${$.argv}`
  .cwd($.relativeDir("../src/daybook_compose/"))
  .env({ LD_LIBRARY_PATH: libraryPath });
