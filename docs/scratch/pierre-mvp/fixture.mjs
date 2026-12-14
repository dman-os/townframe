// Identical unified patch for all three runners; all offsets/counts are generated from the
// same context window. Files are plain text to leave highlighting out of this rendering probe.
export function fixture(files = 128) {
  const sections = [];
  for (let i = 0; i < files; ++i) {
    const area =
      ["render", "storage", "index", "layout", "events", "editor"][i % 6];
    const path = `src/${area}/${String(i + 1).padStart(3, "0")}-${area}.txt`;
    const lines = [
      `diff --git a/${path} b/${path}`,
      `--- a/${path}`,
      `+++ b/${path}`,
    ];
    for (const start of [1, 56, 114, 186]) {
      lines.push(`@@ -${start},9 +${start},9 @@ ${area}_checkpoint`);
      for (let j = 0; j < 9; ++j) {
        const key = (j) =>
          `${area}.${String(i + 1).padStart(3, "0")}.${start + j}`;
        if (j === 3) {
          for (const k of [3, 4]) {
            lines.push(
              `-  ${key(k)} = snapshot(previous_window, stale_revision);`,
            );
          }
          for (const k of [3, 4]) {
            lines.push(
              `+  ${key(k)} = reconcile(visible_window, revision.next());`,
            );
          }
          ++j;
        } else if (j === 6 && i % 17 === 0) {
          lines.push(
            `   ${key(j)} = ${
              "preserve_scroll_anchor_after_reflow ".repeat(8)
            };`,
          );
        } else lines.push(`   ${key(j)} = retain(frame, viewport);`);
      }
    }
    sections.push(lines.join("\n"));
  }
  return `${sections.join("\n")}\n`;
}
