import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { extname, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";

const dir = fileURLToPath(new URL("./dist/", import.meta.url));
const port = Number(process.env.PORT || process.env.PASEO_PORT);
if (!port) throw Error("Set PORT to the assigned preview port");
const types = {
  ".html": "text/html",
  ".js": "text/javascript",
  ".mjs": "text/javascript",
  ".css": "text/css",
  ".wasm": "application/wasm",
};
export const server = createServer(async (req, res) => {
  const { pathname } = new URL(req.url, "http://localhost");
  const file = resolve(dir, `.${pathname === "/" ? "/index.html" : pathname}`);
  if (!file.startsWith(resolve(dir) + sep)) {
    res.writeHead(403).end();
    return;
  }
  try {
    const data = await readFile(file);
    res.writeHead(200, {
      "Content-Type": types[extname(file)] ?? "application/octet-stream",
      "Cache-Control": "no-cache",
    }).end(data);
  } catch (err) {
    if (err.code !== "ENOENT" && err.code !== "EISDIR") console.error(err);
    res.writeHead(err.code === "ENOENT" ? 404 : 500).end("File not available");
  }
}).listen(
  port,
  "127.0.0.1",
  () => console.log(`Pierre bench at http://127.0.0.1:${port}`),
);
