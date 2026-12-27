#!/usr/bin/env -S deno run --allow-all

import { $ } from "./utils.ts";

await $`${$.path(import.meta.resolve("./gen-ffi-dayb.ts"))}`;

await $`${
  $.path(import.meta.resolve("./gradle.ts"))
} desktopRunHot -PmainClass=org.example.daybook.MainKt --auto`;
