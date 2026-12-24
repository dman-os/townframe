import { relaySources } from "./daytxt-csp.ts";

Deno.test("the development worker may contact only its configured relay origins", () => {
  for (
    const [relay, expected] of [
      [undefined, ""],
      ["http://127.0.0.1:7411/", " http://127.0.0.1:7411 ws://127.0.0.1:7411"],
      [
        "https://euc1-1.relay.n0.iroh.link./",
        " https://euc1-1.relay.n0.iroh.link. wss://euc1-1.relay.n0.iroh.link.",
      ],
    ]
  ) {
    if (relaySources(relay) !== expected) {
      throw new Error(`wrong origins for ${relay}`);
    }
  }
});
