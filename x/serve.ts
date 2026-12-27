// What the development servers of the browser hosts share: an HTTP server, the files of a built
// site, and the native fixture a page talks to.

import { spawn } from "node:child_process";
import { once } from "node:events";
import { statSync } from "node:fs";
import { open } from "node:fs/promises";
import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import { createServer as createTlsServer } from "node:https";
import { type AddressInfo, createServer as createTcpServer } from "node:net";
import { basename, extname, resolve } from "node:path";
import { createInterface } from "node:readline";
import { pipeline } from "node:stream/promises";
import { exited } from "./utils.ts";

/** An answer: `body`, or the contents of `file`, or neither. */
export type Reply = {
  status?: number;
  headers?: Record<string, string>;
  body?: string;
  file?: string;
};

const TYPES: Record<string, string> = {
  ".css": "text/css; charset=utf-8",
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".json": "application/json",
  ".png": "image/png",
  ".wasm": "application/wasm",
  ".webp": "image/webp",
  ".woff2": "font/woff2",
};

/** Answers every request on `hostname:port` with what `answer` returns, until the process ends. */
export async function serve(
  {
    hostname,
    port,
    tls,
  }: {
    hostname: string;
    port: number;
    tls?: { cert: string; key: string };
  },
  answer: (url: URL, request: IncomingMessage) => Reply | Promise<Reply>,
) {
  const scheme = tls ? "https" : "http";

  const reply = async (request: IncomingMessage, response: ServerResponse) => {
    const url = new URL(`${scheme}://${request.headers.host}${request.url}`);
    const {
      status = 200,
      headers = {},
      body,
      file,
    } = await answer(url, request);
    // Opened before the head is sent, so that a file that can't be read is a 500.
    const contents = file && (await open(file)).createReadStream();
    response.statusCode = status;
    if (body !== undefined) {
      response.setHeader("content-type", "text/plain;charset=UTF-8");
    }
    response.setHeaders(new Map(Object.entries(headers)));
    if (contents) await pipeline(contents, response);
    else response.end(body);
  };
  const listener = (request: IncomingMessage, response: ServerResponse) => {
    reply(request, response).catch((error) => {
      // A page that is closed or reloaded drops its downloads.
      if (error.code === "ERR_STREAM_PREMATURE_CLOSE") return;
      console.error(error);
      if (response.headersSent) response.destroy();
      else {
        response.statusCode = 500;
        response.end("Internal Server Error");
      }
    });
  };

  const server = tls ? createTlsServer(tls, listener) : createServer(listener);
  // Node closes a connection that is idle for five seconds, and a browser that reuses it at that
  // moment sees a failed request.
  server.keepAliveTimeout = 0;
  server.listen(port, hostname);
  await once(server, "listening");
  const address = server.address() as AddressInfo;
  console.error(`Listening on ${scheme}://${hostname}:${address.port}/`);
}

/** A port of 127.0.0.1 that nothing listens on now. */
export async function freePort(): Promise<number> {
  const server = createTcpServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address() as AddressInfo;
  server.close();
  return port;
}

/** The file `name` of the site in the directory `site`, or a 404. */
export function siteFile(
  site: string,
  name: string,
  headers?: Record<string, string>,
): Reply {
  const file = resolve(site, name);
  if (
    !file.startsWith(`${site}/`) ||
    !statSync(file, { throwIfNoEntry: false })?.isFile()
  ) {
    return { status: 404, body: "not found" };
  }
  const type = TYPES[extname(name)] ?? "application/octet-stream";
  return { headers: { "content-type": type, ...headers }, file };
}

/**
 * Starts a native fixture: it prints one line when it is ready, then one line for each command. It
 * runs until its stdin closes, so this process's end, however it ends, takes it along.
 */
export async function startFixture(program: string, ...args: string[]) {
  const child = spawn(program, args, { stdio: ["pipe", "pipe", "inherit"] });
  const ended = exited(child);
  const lines = createInterface({ input: child.stdout })[
    Symbol.asyncIterator
  ]();
  const read = async (): Promise<string> => {
    const line = await lines.next();
    if (line.done) throw new Error(`${basename(program)} exited early`);
    return line.value;
  };
  const ready = await read();
  JSON.parse(ready); // a malformed line fails here, not in a page
  // One line in, one line out, so the commands run one at a time.
  let last: Promise<unknown> = Promise.resolve();
  const ask = (command: string): Promise<string> => {
    const answer = last.then(() => {
      child.stdin.write(`${command}\n`);
      return read();
    });
    last = answer.catch(() => {});
    return answer;
  };
  return { ready, ask, ended };
}
