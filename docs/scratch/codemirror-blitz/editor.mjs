import { measure, snapshot } from "./dom.mjs";
import {
  Decoration,
  EditorView,
  highlightActiveLine,
  highlightActiveLineGutter,
  lineNumbers,
  WidgetType,
} from "@codemirror/view";
import { EditorState } from "@codemirror/state";
import { javascript } from "@codemirror/lang-javascript";
import { syntaxHighlighting } from "@codemirror/language";
import { classHighlighter } from "@lezer/highlight";
import {
  cursorCharLeft,
  cursorCharRight,
  deleteCharBackward,
  deleteCharForward,
  history,
  insertNewlineAndIndent,
  redo,
  undo,
} from "@codemirror/commands";
import css from "./editor.css";

const doc = `// A tiny offline reading list
const books = [
  { title: "The Dispossessed", pages: 341 },
  { title: "Kindred", pages: 264 },
  { title: "The Left Hand of Darkness", pages: 304 },
];

function shortReads(limit) {
  return books
    .filter(book => book.pages < limit)
    .map(book => book.title);
}

const limit = 300;
console.log(shortReads(limit));`;

// No native contenteditable in this experiment. Make the CodeMirror selection
// visible using its own decoration API rather than painting a cursor in the viewer.
class Caret extends WidgetType {
  toDOM() {
    const el = document.createElement("span");
    el.className = "lab-caret";
    return el;
  }
}
const caret = new Caret();
const cursor = EditorView.decorations.compute(["selection"], (state) => {
  const { from, to, head } = state.selection.main;
  const marks = [Decoration.widget({ widget: caret }).range(head)];
  if (from !== to) {
    marks.push(Decoration.mark({ class: "lab-selection" }).range(from, to));
  }
  return Decoration.set(marks, true);
});
const makeState = () =>
  EditorState.create({
    doc,
    selection: { anchor: doc.indexOf("300") + 3 },
    extensions: [
      history(),
      javascript(),
      syntaxHighlighting(classHighlighter),
      lineNumbers(),
      highlightActiveLine(),
      highlightActiveLineGutter(),
      cursor,
    ],
  });
const view = new EditorView({
  state: makeState(),
  parent: document.querySelector("main"),
});
const commands = {
  ArrowLeft: cursorCharLeft,
  ArrowRight: cursorCharRight,
  Backspace: deleteCharBackward,
  Delete: deleteCharForward,
  Enter: insertNewlineAndIndent,
  undo,
  redo,
};
function act({ key, text, line, column }) {
  const { state } = view;
  if (key === "reset") view.setState(makeState());
  else if (key === "insert") {
    view.dispatch({ ...state.replaceSelection(text), userEvent: "input.type" });
  } else if (Object.hasOwn(commands, key)) commands[key](view);
  else if (key === "select") {
    view.dispatch({ selection: { anchor: 0, head: state.doc.length } });
  } else if (["place", "ArrowUp", "ArrowDown", "Home", "End"].includes(key)) {
    const pos = state.selection.main.head;
    const here = state.doc.lineAt(pos);
    const dest = state.doc.line(
      Math.max(
        1,
        Math.min(
          state.doc.lines,
          line ??
            here.number +
              (key === "ArrowUp" ? -1 : key === "ArrowDown" ? 1 : 0),
        ),
      ),
    );
    const offset = key === "Home"
      ? 0
      : key === "End"
      ? dest.length
      : Math.min(dest.length, column ?? pos - here.from);
    view.dispatch({ selection: { anchor: dest.from + offset } });
  } else throw Error(`Unsupported input: ${key}`);
}
Object.assign(globalThis, {
  act,
  measure,
  frame() {
    const { state } = view,
      head = state.selection.main.head,
      line = state.doc.lineAt(head);
    return {
      scene: snapshot(css),
      line: line.number,
      column: head - line.from,
      lines: state.doc.lines,
      doc: state.doc.toString(),
      rows: [...view.contentDOM.querySelectorAll(".cm-line")].map((el) =>
        el.textContent
      ),
    };
  },
  dispose: () => view.destroy(),
});
