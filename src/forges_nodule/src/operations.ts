// The same Lexicons describe what dispatch admits and the types the guest answers. The
// handler additionally normalizes defaults and checks relationships the schemas can't express.
import { defineOperation, InvalidInput, read } from "@townframe/big_ndk_ts";
import type { get, list, Wire } from "./lexicons.ts";

/** A path locates the repository. The forge's id identifies it across renames. */
export type RepoLocator = Wire<typeof get.locator>;
export type Repo = Wire<typeof get.repo>;
export type Branch = Wire<typeof get.branch>;
export type PullRequestSummary = Wire<typeof list.summary>;
export type PullRequest = Wire<typeof get.pullRequest>;
export type Commit = Wire<typeof get.commit>;
/** `omitted` means lines changed without hunks. `none` includes binary and rename-only changes. */
export type FileChange = Wire<typeof get.file>;
export type PageRequest = Wire<typeof get.page>;
export type ListInput = Wire<typeof list.input>;
export type GetInput = Wire<typeof get.input>;

/** Lexicons publish error names. Details travel in the externally tagged operationError. */
export interface ReadErrors {
  UnsupportedForge: undefined;
  /** Not found, or not visible to whoever the request was made as. */
  NotFound: undefined;
  AuthenticationRequired: undefined;
  Forbidden: { reason: string };
  /** The forge's rate limit is spent until `resetAt` (an RFC 3339 time, when known). */
  RateLimited: { resetAt?: string };
  Upstream: { status: number; message: string };
  Unavailable: undefined;
  InvalidCursor: undefined;
}

export const listPullRequests = defineOperation<
  Required<ListInput>,
  Wire<typeof list.output>,
  ReadErrors
>({
  nsid: "org.example.forges.listPullRequests",
  input(value) {
    const input = read.object(value, "input");
    const state = input.state ?? "open";
    if (state !== "open" && state !== "closed" && state !== "all") {
      throw new InvalidInput("state must be one of open, closed, all");
    }
    return {
      repo: repoLocator(input.repo),
      state,
      page: pageRequest(input.page, "page"),
    };
  },
});

export const getPullRequest = defineOperation<
  GetInput & Required<Pick<GetInput, "commits" | "files">>,
  Wire<typeof get.output>,
  ReadErrors & {
    /** The head differed before or after paging. No pages are returned; restart at `head`. */
    Moved: { head: string };
  }
>({
  nsid: "org.example.forges.getPullRequest",
  input(value) {
    const input = read.object(value, "input");
    const commits = pageRequest(input.commits, "commits");
    const files = pageRequest(input.files, "files");
    const head = read.optional(input.head, (head) =>
      read.string(head, "head", /^[0-9a-f]{40}([0-9a-f]{24})?$/),
    );
    if (
      head === undefined &&
      (commits.cursor !== undefined || files.cursor !== undefined)
    ) {
      throw new InvalidInput("head is required to read with a cursor");
    }
    return {
      repo: repoLocator(input.repo),
      number: read.integer(input.number, "number", 1, Number.MAX_SAFE_INTEGER),
      head,
      commits,
      files,
    };
  },
});

function repoLocator(value: unknown): RepoLocator {
  const repo = read.object(value, "repo");
  return {
    forge: read.string(repo.forge, "repo.forge", /^[a-z][a-z0-9-]*$/),
    instance: read.string(
      repo.instance,
      "repo.instance",
      /^[a-z0-9.-]+(:\d+)?$/,
    ),
    path: read.string(
      repo.path,
      "repo.path",
      /^[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?\/[A-Za-z0-9._-]+$/,
    ),
  };
}

function pageRequest(value: unknown, path: string): PageRequest {
  if (value === undefined || value === null) return {};
  const page = read.object(value, path);
  return {
    perPage: read.optional(page.perPage, (perPage) =>
      read.integer(perPage, `${path}.perPage`, 1, 100),
    ),
    cursor: read.optional(page.cursor, (cursor) =>
      read.string(cursor, `${path}.cursor`),
    ),
  };
}
