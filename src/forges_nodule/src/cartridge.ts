// Build-time only. Keep the recipe independent of a publishing node's DID, blob ids and pins.
import {
  type LexiconObject,
  lexiconDocumentSchema,
} from "@atproto/lex-document";
import { get, list } from "./lexicons.ts";
import {
  getPullRequest,
  listPullRequests,
  type ReadErrors,
} from "./operations.ts";

const errors = {
  UnsupportedForge: true,
  NotFound: true,
  AuthenticationRequired: true,
  Forbidden: true,
  RateLimited: true,
  Upstream: true,
  Unavailable: true,
  InvalidCursor: true,
} satisfies Record<keyof ReadErrors, true>;

function procedure(
  method: { nsid: string; kind: "procedure" },
  defs: Record<string, LexiconObject>,
  names: Record<string, true>,
) {
  const body = (ref: string) => ({
    encoding: "application/json",
    schema: { type: "ref", ref },
  });
  return lexiconDocumentSchema.parse({
    lexicon: 1,
    id: method.nsid,
    defs: {
      main: {
        type: method.kind,
        input: body("#input"),
        output: body("#output"),
        errors: Object.keys(names).map((name) => ({ name })),
      },
      ...defs,
    },
  });
}

/** The only alternative to GitHub is the node's explicitly enabled loopback test sentinel. */
export function cartridge(fixturePort?: number) {
  const methods = [
    procedure(listPullRequests, list, errors),
    procedure(getPullRequest, get, { ...errors, Moved: true }),
  ];
  const routines = Object.fromEntries(
    methods.map(({ id }) => [
      id,
      {
        implements: id,
        impl: {
          $type: "org.example.daybook.componentExport",
          component: "handler",
          export: "handle",
        },
        uses: { github: {} },
      },
    ]),
  );
  return {
    name: fixturePort === undefined ? "forges" : "forges-fixture",
    version: "1.0.0",
    authority: "org.example.forges",
    lexicons: Object.fromEntries(methods.map((file) => [file.id, file])),
    permbinds: {
      github: {
        $type: "org.example.daybook.cartridge.net",
        host:
          fixturePort === undefined
            ? "api.github.com"
            : "host.daybook.internal",
        port: fixturePort ?? 443,
        methods: ["GET"],
        // Only the native node can route the plain-HTTP loopback sentinel.
        ...(fixturePort === undefined ? {} : { browser: false }),
        description: "Read GitHub pull requests, commits, files and checks",
      },
    },
    nodule: { routines, localState: { credentials: { kind: "sqlite" } } },
  };
}
