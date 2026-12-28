import assert from "node:assert/strict";
import { test } from "node:test";
import { relaySources, webRelayUrl } from "./daytxt-csp.ts";

test("the development worker may contact only its configured relay origins", () => {
  for (const [relay, expected] of [
    [undefined, ""],
    ["http://127.0.0.1:7411/", " http://127.0.0.1:7411 ws://127.0.0.1:7411"],
    [
      "https://euc1-1.relay.n0.iroh.link/",
      " https://euc1-1.relay.n0.iroh.link wss://euc1-1.relay.n0.iroh.link",
    ],
    // A dotted relay (iroh's own spelling) is dialed undotted by the web node, and the policy
    // names only that spelling: Firefox drops a dotted source and does not match a dotted
    // dial against an undotted source, so the dial itself is undotted.
    [
      "https://euc1-1.relay.n0.iroh.link./",
      " https://euc1-1.relay.n0.iroh.link wss://euc1-1.relay.n0.iroh.link",
    ],
    [
      "https://relay.example.:8443/",
      " https://relay.example:8443 wss://relay.example:8443",
    ],
  ]) {
    assert.equal(relaySources(relay), expected);
  }
  assert.equal(
    webRelayUrl("https://euc1-1.relay.n0.iroh.link./"),
    "https://euc1-1.relay.n0.iroh.link/",
  );
  assert.equal(
    webRelayUrl("https://relay.example.:8443/relay"),
    "https://relay.example:8443/relay",
  );
});
