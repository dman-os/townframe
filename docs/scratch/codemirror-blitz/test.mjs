import assert from "node:assert/strict";
import { writeFileSync } from "node:fs";
import { editor, painter } from "./session.mjs";

const ed = editor(), blitz = painter();
try {
  async function draw(name) {
    const f = await blitz.render(ed);
    assert.equal(
      f.rows.join("\n"),
      f.doc,
      "EditorView DOM must agree with editor state",
    );
    assert.equal(f.png.toString("hex", 0, 8), "89504e470d0a1a0a");
    writeFileSync(`dist/${name}.png`, f.png);
    const html = f.scene[2];
    const lines = [...html.matchAll(/data-box="(\d+)" class="cm-line(?: |")/g)]
      .map((m) => f.boxes[m[1]]);
    assert.equal(lines.length, f.lines);
    assert.equal(f.geometry.length, f.lines);
    for (const [i, { stops, y }] of f.geometry.entries()) {
      assert.equal(y, lines[i][1]);
      // Empty lines use a <br> placeholder, not a document character.
      if (f.rows[i]) assert.equal(stops.at(-1)[1], f.rows[i].length);
    }
    assert(
      lines.every(([x, y, w, h], i) =>
        w > 0 && h > 0 && (!i || y >= lines[i - 1][1] + lines[i - 1][3])
      ),
    );
    console.log(
      `${name}: ${lines.length} Blitz lines; L${f.line}:${f.column + 1} ${
        f.rows[f.line - 1]
      }`,
      lines[f.line - 1],
      f.png.length,
    );
    return f;
  }
  const first = await draw("initial");
  assert.match(first.scene[2], /class="tok-number">300<\/span>/);
  ed.input({ key: "insert", text: "0" });
  const edited = await draw("edited");
  assert.equal(edited.doc, first.doc.replace("300;", "3000;"));
  assert.notDeepEqual(edited.png, first.png);
  ed.input({ key: "undo" });
  const restored = await draw("undo");
  assert.equal(restored.doc, first.doc);
  assert(
    restored.png.equals(first.png),
    "undo should restore the original Blitz pixels",
  );
  ed.input({ key: "redo" });
  assert.equal(ed.snapshot().doc, edited.doc);
  ed.input({ key: "End" });
  ed.input({ key: "Enter" });
  ed.input({ key: "insert", text: "// Blitz ✓" });
  const added = await draw("newline");
  assert.equal(added.lines, first.lines + 1);
  assert.equal(added.rows[14], "// Blitz ✓");
  ed.input({ key: "select" });
  ed.input({ key: "insert", text: "const x = 1 < 2 && 3 > 2;" });
  const replaced = await draw("replace");
  assert.equal(replaced.rows[0], "const x = 1 < 2 && 3 > 2;");
  assert.match(replaced.scene[2], /&lt;/);
} finally {
  blitz.close();
  ed.close();
}
