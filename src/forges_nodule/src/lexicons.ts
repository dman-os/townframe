// Forge wire types are derived from these Lexicon definitions. Only the authoring tool loads
// them; the handler imports types and checks the additional semantic rules (e.g. cursor + head).
import type { LexiconObject } from "@atproto/lex-document";

const text = { type: "string" } as const;
const count = { type: "integer", minimum: 0 } as const;
const number = {
  type: "integer",
  minimum: 1,
  maximum: Number.MAX_SAFE_INTEGER,
} as const;
const choice = <T extends string>(...values: T[]) => ({
  type: "string" as const,
  enum: values,
});
const ref = <N extends string>(name: N) =>
  ({ type: "ref", ref: `#${name}` }) as const;
const array = <T extends typeof text | ReturnType<typeof ref>>(items: T) =>
  ({ type: "array", items }) as const;
type Fields = LexiconObject["properties"];
function object<R extends Fields, O extends Fields = Record<never, never>>(
  required: R,
  optional?: O,
) {
  return {
    type: "object" as const,
    required: Object.keys(required) as (keyof R & string)[],
    properties: { ...required, ...optional } as R & O,
  };
}
const page = <T extends ReturnType<typeof array>>(items: T) =>
  object({ items }, { cursor: text });
const locator = { forge: text, instance: text, path: text };
const branch = { ref: text, sha: text };
const summary = {
  repo: ref("repo"),
  number,
  title: text,
  state: choice("open", "closed", "merged", "unknown"),
  draft: { type: "boolean" } as const,
  head: ref("head"),
  base: ref("branch"),
};
const metadata = { author: text, url: text, createdAt: text, updatedAt: text };
const shared = {
  locator: object(locator),
  repo: object({ ...locator, id: text }),
  branch: object(branch),
  head: object(branch, { repo: text }),
  page: object(
    {},
    { perPage: { type: "integer", minimum: 1, maximum: 100 }, cursor: text },
  ),
};
export const list = {
  ...shared,
  summary: object(summary, metadata),
  input: object(
    { repo: ref("locator") },
    { state: choice("open", "closed", "all"), page: ref("page") },
  ),
  output: page(array(ref("summary"))),
};
export const get = {
  ...shared,
  input: object(
    { repo: ref("locator"), number },
    { head: text, commits: ref("page"), files: ref("page") },
  ),
  output: object({
    pullRequest: ref("pullRequest"),
    commits: ref("commits"),
    files: ref("files"),
  }),
  pullRequest: object(
    { ...summary, warnings: array(text) },
    {
      ...metadata,
      body: text,
      closedAt: text,
      mergedAt: text,
      stats: ref("stats"),
      checks: ref("checks"),
    },
  ),
  stats: object(
    {},
    { additions: count, deletions: count, changedFiles: count, commits: count },
  ),
  checks: object(
    { state: choice("pending", "success", "failure", "unknown") },
    { total: count, failed: count, url: text },
  ),
  commits: page(array(ref("commit"))),
  commit: object(
    { sha: text, message: text, parents: array(text) },
    { author: ref("author"), url: text },
  ),
  author: object({}, { name: text, email: text, login: text, date: text }),
  files: page(array(ref("file"))),
  file: object(
    {
      path: text,
      status: choice(
        "added",
        "modified",
        "removed",
        "renamed",
        "copied",
        "changed",
      ),
      patchState: choice("inline", "omitted", "none"),
    },
    {
      previousPath: text,
      additions: count,
      deletions: count,
      sha: text,
      patch: text,
    },
  ),
};

// This is only a type projection for the fields used above. @atproto/lex-document validates
// the documents at build time and resolves their refs in the tests, not inside QuickJS.
type Defs = typeof get & Pick<typeof list, "summary">;
type Field<F> = F extends { enum: (infer V)[] }
  ? V
  : F extends { type: "string" }
    ? string
    : F extends { type: "integer" }
      ? number
      : F extends { type: "boolean" }
        ? boolean
        : F extends { items: infer I }
          ? Field<I>[]
          : F extends { ref: `#${infer K extends keyof Defs}` }
            ? Wire<Defs[K]>
            : never;
export type Wire<S extends LexiconObject & { required: string[] }> = {
  [K in S["required"][number]]: Field<S["properties"][K]>;
} & {
  [K in Exclude<keyof S["properties"], S["required"][number]>]?: Field<
    S["properties"][K]
  >;
};
