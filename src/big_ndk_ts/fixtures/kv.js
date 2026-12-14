import types from "wasi:http/types@0.3.0";
import store from "wasmcloud:keyvalue/store@0.2.0";

// Two XRPC commands. Fail rather than accepting an in-memory replacement or broader rights.
async function run(write) {
  try {
    const forbidden = await store.open("credentials");
    forbidden[Symbol.dispose]();
    throw new Error("undeclared bucket opened");
  } catch (error) {
    if (error.payload?.tag !== "access-denied") throw error;
  }
  const bucket = await store.open("preferences");
  try {
    if (write) {
      const options = { ttlMs: undefined, ifNotExists: true };
      await bucket.set("flag", new Uint8Array([0, 255]), options);
      try {
        await bucket.set("flag", new Uint8Array([1]), options);
        throw new Error("conditional overwrite succeeded");
      } catch (error) {
        if (error.payload?.tag !== "precondition-failed") throw error;
      }
      await bucket.set("temporary", new Uint8Array([2]), undefined);
      await bucket.delete("temporary");
      return true;
    }
    const bytes = await bucket.get("flag");
    const list = await bucket.listKeys(undefined, undefined);
    if (
      (await bucket.exists("flag")) !== (bytes !== undefined) ||
      list.keys.length !== (bytes ? 1 : 0)
    )
      throw new Error("inconsistent KV listing");
    return bytes ? Array.from(bytes) : null;
  } finally {
    bucket[Symbol.dispose]();
  }
}

export const handler = {
  async handle(request) {
    const write = request.getPathWithQuery().includes(".relay");
    request[Symbol.dispose]();
    try {
      const result = JSON.stringify({ value: await run(write) });
      const ascii = (text) => Uint8Array.from(text, (c) => c.charCodeAt(0));
      const [response, sent] = types.Response.new(
        types.Fields.fromList([["content-type", ascii("application/json")]]),
        [ascii(result)],
        wit.Future.from(
          /** @type {const} */ ({ tag: "ok" }),
          wit.Future.RESULT_OPTION_OTHER_ERROR_CODE,
        ).readable,
      );
      sent.drop();
      return response;
    } catch (error) {
      throw {
        tag: "internal-error",
        val: error.payload ? JSON.stringify(error.payload) : error.message,
      };
    }
  },
};
