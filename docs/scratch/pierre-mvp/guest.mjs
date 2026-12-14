import { dispatch, root } from "./guest-dom.mjs";
import { jumpPierre, mountPierre, preparePierre } from "./upstream.mjs";

// Resolve the fixture's theme while the componentizer is evaluating the module. A synchronous
// runtime export must not rely on a JavaScript promise being driven in later calls.
await preparePierre();
let view, error = "";
const explain = (err) => `${err}\n${err.stack ?? ""}`;
export function start(patch) {
  try {
    view = mountPierre(root(), patch);
  } catch (err) {
    error = explain(err);
  }
  return error;
}
export function status() {
  return error ? `error: ${error}` : view ? "ready" : "loading";
}
export function notify(callback, args) {
  try {
    dispatch(callback, args);
    return "";
  } catch (err) {
    return explain(err);
  }
}
export function jump(fraction) {
  try {
    jumpPierre(view, root(), fraction);
    return "";
  } catch (err) {
    return explain(err);
  }
}
