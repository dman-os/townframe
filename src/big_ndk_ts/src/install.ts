// Installs the WinterTC-shaped globals a QuickJS guest lacks, before any other module of the
// guest is evaluated: the kit's own (encoding.ts, web.ts) and WHATWG `URL`/`URLSearchParams` from
// whatwg-url, the spec's reference implementation. `wasi.ts` imports this module first, and a
// nodule's entry imports `wasi.ts` before its libraries, so their module bodies already see the
// globals. Order matters within it too: whatwg-url constructs a `TextEncoder` when it loads.
import "./encoding.ts";
import clock from "wasi:clocks/monotonic-clock@0.3.0";
import { URL, URLSearchParams } from "whatwg-url";
import { installWeb } from "./web.ts";

export const timers = installWeb(clock, { URL, URLSearchParams });
