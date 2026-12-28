import assert from "node:assert/strict";
import { test } from "node:test";
import { relaySources } from "./daytxt-csp.ts";

test("the development worker may contact only its configured relay origins", () => {
  for (const [relay, expected] of [
    [undefined, ""],
    ["http://127.0.0.1:7411/", " http://127.0.0.1:7411 ws://127.0.0.1:7411"],
    [
      "https://euc1-1.relay.n0.iroh.link/",
      " https://euc1-1.relay.n0.iroh.link wss://euc1-1.relay.n0.iroh.link",
    ],
    // A dotted relay is dialed with its dot, which the undotted host does not reach, so the
    // policy carries both spellings: the dotted one for browsers that parse it, the undotted
    // one for Firefox, which drops a source whose host ends in a dot.
    [
      "https://euc1-1.relay.n0.iroh.link./",
      " https://euc1-1.relay.n0.iroh.link. wss://euc1-1.relay.n0.iroh.link." +
        " https://euc1-1.relay.n0.iroh.link wss://euc1-1.relay.n0.iroh.link",
    ],
    [
      "https://relay.example.:8443/",
      " https://relay.example.:8443 wss://relay.example.:8443" +
        " https://relay.example:8443 wss://relay.example:8443",
    ],
  ]) {
    assert.equal(relaySources(relay), expected);
  }
});
