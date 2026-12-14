import { createServer } from "node:http";
import { readFileSync } from "node:fs";
import { editor, painter } from "./session.mjs";

// Local, single-user spike. No filesystem access from the guest, no evaluation of the sample text.
const page = readFileSync(new URL("index.html", import.meta.url));
const port = Number(process.env.PORT ?? process.env.PASEO_PORT);
if (!port) throw Error("Set PORT");
const ed = editor(), blitz = painter();
const commands = new Set([
  "reset",
  "undo",
  "redo",
  "ArrowUp",
  "ArrowDown",
  "ArrowLeft",
  "ArrowRight",
  "Backspace",
  "Delete",
  "Enter",
  "Home",
  "End",
  "select",
]);
let busy = false;
const server = createServer(async (req, res) => {
  res.setHeader("Cache-Control", "no-store");
  if (req.method === "GET" && req.url === "/") {
    return res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" })
      .end(page);
  }
  if (req.method !== "POST" || req.url !== "/frame") {
    return res.writeHead(404).end();
  }
  if (
    req.headers["content-type"] !== "application/json" ||
    Number(req.headers["content-length"]) > 4096
  ) return res.writeHead(400).end();
  if (busy) {
    return res.writeHead(409).end("This scratch viewer supports one session.");
  }
  busy = true;
  try {
    let body = "";
    req.setEncoding("utf8");
    for await (const chunk of req) {
      body += chunk;
      if (body.length > 4096) return res.writeHead(413).end();
    }
    let action;
    try {
      action = JSON.parse(body);
    } catch {
      return res.writeHead(400).end("Invalid JSON");
    }
    const { key, text, line, column } = action ?? {};
    if (key === "insert" && typeof text === "string" && text.length <= 512) {
      ed.input({ key, text });
    } else if (
      key === "place" && Number.isSafeInteger(line) &&
      Number.isSafeInteger(column) && column >= 0
    ) ed.input({ key, line, column });
    else if (commands.has(key)) ed.input({ key });
    else return res.writeHead(400).end("Unsupported command");
    const { png, geometry, line: row, column: col, lines } = await blitz.render(
      ed,
    );
    res.writeHead(200, { "Content-Type": "application/json" }).end(
      JSON.stringify({
        image: png.toString("base64"),
        geometry,
        row,
        col,
        lines,
      }),
    );
  } catch (error) {
    console.error(error.stack);
    res.writeHead(500).end(error.message);
  } finally {
    busy = false;
  }
});
server.listen(
  port,
  "127.0.0.1",
  () => console.log(`Blitz viewer on 127.0.0.1:${port}`),
);
process.on("SIGTERM", () =>
  server.close(() => {
    blitz.close();
    ed.close();
  }));
