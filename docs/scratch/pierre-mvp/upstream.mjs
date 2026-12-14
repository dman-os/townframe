import { CodeView, parsePatchFiles, preloadHighlighter } from "@pierre/diffs";

const settings = {
  theme: "pierre-light",
  themeType: "light",
  diffStyle: "unified",
  overflow: "scroll",
  preferredHighlighter: "shiki-js",
  disableErrorHandling: true,
};
export function preparePierre() {
  return preloadHighlighter({
    themes: [settings.theme],
    langs: [],
    preferredHighlighter: settings.preferredHighlighter,
  });
}
export function mountPierre(root, patch) {
  const files = parsePatchFiles(patch, { throwOnError: true }).flatMap(
    (commit) => commit.files,
  );
  if (files.length === 0) throw Error("The fixture contains no diff files");
  const view = new CodeView(settings);
  view.setup(root);
  view.setItems(
    files.map((fileDiff, id) => ({ id: String(id), type: "diff", fileDiff })),
  );
  return view;
}
export function jumpPierre(view, root, fraction) {
  view.scrollTo({
    type: "position",
    position: (root.scrollHeight - root.clientHeight) * fraction,
    behavior: "instant",
  });
}
