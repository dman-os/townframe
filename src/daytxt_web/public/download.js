// Fetch streams decoded bytes. Content-Length, if present, counts compressed
// bytes instead. The site builder gives the page the two decoded sizes together.
export async function download(url, report) {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`${url}: HTTP ${response.status}`);
  let bytes = 0;
  let last = 0;
  const stream = response.body.pipeThrough(
    new TransformStream({
      transform(chunk, controller) {
        controller.enqueue(chunk);
        bytes += chunk.byteLength;
        const now = performance.now();
        if (now - last >= 100) {
          report(bytes, false);
          last = now;
        }
      },
      flush() {
        report(bytes, true);
      },
    }),
  );
  // No clone or arrayBuffer: bindgen can still compile as chunks arrive.
  return new Response(stream, {
    headers: { "Content-Type": response.headers.get("Content-Type") },
  });
}
