# CodeMirror on Blitz — throwaway proof of concept

Can we use upstream CodeMirror without porting EditorView to Rust? For a small,
editable JavaScript document, yes. This is not a Clay runtime change or a
browser-compatibility claim.

From the Townframe dev shell, with Node 22+:

```sh
cd docs/scratch/codemirror-blitz
npm ci --ignore-scripts
npm run build
cargo build --locked --release
npm test
# Set PORT to your assigned loopback port if PASEO_PORT isn't set.
npm run serve
```

`npm test` needs no browser or display. It writes
`dist/{initial,edited,undo,newline,replace}.png` and checks EditorView's
rendered text, Blitz line geometry, changed pixels and byte-identical undo. If
mbx has pruned the scratch binary, rerun `cargo build --locked --release`. Font
selection may differ between machines.

The viewer is a single shared scratch session. Reload resets it. Click a line,
type with a physical keyboard, try arrow keys, Enter, Backspace, Ctrl/Cmd+A,
undo or redo. It does not execute or save the sample. Use short lines and a
small document. Do not expose this development server as a service for untrusted
input.

## Which part runs where?

- `editor.mjs` mounts the published CodeMirror `EditorView`, history, line
  numbers, active line, JavaScript language and syntax highlighting in
  QuickJS-in-Wasm (`quickjs-emscripten`). A CodeMirror widget marks the caret.
  No upstream patches.
- `dom.mjs` supplies a LinkeDOM tree and a narrow browser facade **inside
  QuickJS**. A snapshot of the actual view subtree plus `editor.css` goes to
  native Rust. The editor is not rebuilt from the source text by Rust.
- `paint.rs` parses a new Blitz document per pass, lays it out and paints with
  Vello CPU. It returns a PNG, element boxes and Parley cluster advances mapped
  to UTF-16 offsets for short, unwrapped LTR rows. `session.mjs` delivers
  geometry to the guest measure phase and repaints when that changes the tree.
  Node orchestrates these two processes; it does not run the editor library
  directly.
- `index.html` only displays the resulting frames and forwards commands. Click
  placement uses the measured stops. Keyboard input is translated to CodeMirror
  transactions and commands, **not** native Blitz contenteditable or IME events.
  The viewer scrolls the image.

Fixed style answers, fallback measurements, a frame-driven timer queue and an
unfocused DOM without native selection are deliberate shortcuts. No general
Range, clipboard, composition, bidi, wrapping, large-file virtualization or
performance claim. Re-parsing HTML and sending a PNG per frame is a diagnostic
path, not a proposed production transport. See the
[ledger](../clay-js-runtime-ledger.md) for the scope and evidence.
