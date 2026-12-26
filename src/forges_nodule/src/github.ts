// The forge reads served from GitHub, through the `forges` library over `Context.fetch`: the host's
// egress admits each request by the cartridge's `#net` permbind and attaches the user's credential
// for the forge when it holds one, so no credential is ever in this nodule.
import {
  type Context,
  type Implementation,
  implement,
  Refused,
} from "@townframe/big_ndk_ts";
import type {
  ChangedFile,
  Commit as ForgeCommit,
  Thread,
  ThreadRef,
} from "forges";
import { github } from "forges/github";
import {
  type Commit,
  type FileChange,
  getPullRequest,
  listPullRequests,
  type PullRequest,
  type PullRequestSummary,
  type Repo,
  type RepoLocator,
} from "./operations.ts";

/** Where the GitHub API is served: `https://api.github.com`, or a fixture's origin in tests. */
export interface GitHubEndpoint {
  instance: string;
  api: string;
}

export const GITHUB_COM: GitHubEndpoint = {
  instance: "github.com",
  api: "https://api.github.com",
};

const USER_AGENT = "townframe-forges";

/** Query parameters GitHub carries on the next page in a Link header. */
const CURSOR_QUERY = new Set([
  "state",
  "sort",
  "direction",
  "per_page",
  "page",
]);

/** The reads of the forges service, served from the GitHub API at `endpoint`. */
export function githubReads(endpoint: GitHubEndpoint): Implementation[] {
  return [
    implement(listPullRequests, async (cx, input) => {
      const forge = connect(cx, endpoint, input.repo);
      // Unlike get, list has no independent read that tells us this repository's numeric id.
      // Keep GitHub's paging query, but always address it through the requested locator.
      const listing = `/repos/${input.repo.path}/pulls`;
      const cursor = input.page.cursor;
      if (cursor !== undefined && listingOf(cursor) !== listing) {
        throw listPullRequests.fail("InvalidCursor");
      }
      const page = await reading(cx, () =>
        forge.threads
          .list(repoRef(forge, input.repo), {
            kind: "pull_request",
            state: input.state,
            perPage: input.page.perPage,
            cursor: cursor === undefined ? undefined : { nextUrl: cursor },
            signal: cx.signal,
          })
          .page(),
      );
      return {
        items: page.items
          .filter((thread) => thread.kind === "pull_request")
          .map((thread) => summary(thread, input.repo)),
        cursor: nextCursor(endpoint, page.cursor?.nextUrl, listing),
      };
    }),

    implement(getPullRequest, async (cx, input) => {
      const forge = connect(cx, endpoint, input.repo);
      // A cursor is checked before anything is read, so a forged one costs no rate limit; only
      // the repository it names waits for the pull request's read, which tells its id.
      const cursorRepo = (
        cursor: string | undefined,
        listing: "commits" | "files",
      ) => {
        if (cursor === undefined) {
          return undefined;
        }
        const match = new RegExp(
          `^/repositories/(\\d+)/pulls/${input.number}/${listing}$`,
        ).exec(listingOf(cursor));
        if (!match) {
          throw getPullRequest.fail("InvalidCursor");
        }
        return match[1];
      };
      const cursorRepos = [
        cursorRepo(input.commits.cursor, "commits"),
        cursorRepo(input.files.cursor, "files"),
      ];
      const ref: ThreadRef = {
        forge: forge.forge,
        instance: forge.instance,
        repo: repoRef(forge, input.repo),
        kind: "pull_request",
        number: String(input.number),
      };
      const pullRequest = details(
        await reading(cx, () => forge.threads.get(ref, { signal: cx.signal })),
        input.repo,
      );
      const head = pullRequest.head.sha;
      if (input.head !== undefined && input.head !== head) {
        throw getPullRequest.fail("Moved", { head });
      }
      // GitHub reads a pull request's commits and files at its head when asked, not at a
      // revision: reading the head again after them tells whether they are all of one revision.
      const listing = `/repositories/${pullRequest.repo.id}/pulls/${pullRequest.number}`;
      if (
        cursorRepos.some(
          (repo) => repo !== undefined && repo !== pullRequest.repo.id,
        )
      ) {
        throw getPullRequest.fail("InvalidCursor");
      }
      const [commits, files] = await reading(cx, () =>
        Promise.all([
          forge.threads
            .commits(ref, {
              perPage: input.commits.perPage,
              cursor:
                input.commits.cursor === undefined
                  ? undefined
                  : { nextUrl: input.commits.cursor },
              signal: cx.signal,
            })
            .page(),
          forge.threads
            .files(ref, {
              perPage: input.files.perPage,
              cursor:
                input.files.cursor === undefined
                  ? undefined
                  : { nextUrl: input.files.cursor },
              signal: cx.signal,
            })
            .page(),
        ]),
      );
      const after = await reading(cx, () =>
        forge.request<{ head?: { sha?: unknown } }>("GET", listing, {
          signal: cx.signal,
        }),
      );
      const headAfter = after.data?.head?.sha;
      if (typeof headAfter !== "string") {
        throw getPullRequest.fail("Upstream", {
          status: after.status,
          message: "the pull request has no head",
        });
      }
      if (headAfter !== head) {
        throw getPullRequest.fail("Moved", { head: headAfter });
      }
      return {
        pullRequest,
        commits: {
          items: commits.items.map(commit),
          cursor: nextCursor(endpoint, commits.cursor?.nextUrl),
        },
        files: {
          items: files.items.map(fileChange),
          cursor: nextCursor(endpoint, files.cursor?.nextUrl),
        },
      };
    }),
  ];
}

type GitHub = ReturnType<typeof github>;

function connect(
  cx: Context,
  endpoint: GitHubEndpoint,
  repo: RepoLocator,
): GitHub {
  if (repo.forge !== "github" || repo.instance !== endpoint.instance) {
    throw listPullRequests.fail(
      "UnsupportedForge",
      undefined,
      `the forges service reads github on ${endpoint.instance}, not ${repo.forge} on ${repo.instance}`,
    );
  }
  return github({
    baseUrl: endpoint.api,
    fetch: cx.fetch,
    userAgent: USER_AGENT,
    readOnly: true,
  });
}

function repoRef(forge: GitHub, repo: RepoLocator): ThreadRef["repo"] {
  const [owner, name] = repo.path.split("/") as [string, string];
  return { forge: forge.forge, instance: forge.instance, owner, name };
}

/**
 * Runs a read, answering what the forge said as the method's own error. A refusal by the host, or
 * the request's budget running out, is left to the kit, which answers it as the `ContextError` it
 * is; anything else that is not the forge's answer is a bug.
 */
async function reading<T>(cx: Context, read: () => Promise<T>): Promise<T> {
  try {
    return await read();
  } catch (cause) {
    if (cx.signal.aborted || Refused.find(cause) || !(cause instanceof Error)) {
      throw cause;
    }
    // `forges` errors are told apart by name: their classes live in its root module, which
    // bundles every provider.
    const forgeError = cause as Error & {
      status?: number;
      reason?: string;
      resetAt?: Date;
    };
    switch (forgeError.name) {
      case "NotFoundError":
        throw listPullRequests.fail("NotFound", undefined, forgeError.message);
      case "AuthenticationRequiredError":
      case "TokenRevokedError":
        throw listPullRequests.fail(
          "AuthenticationRequired",
          undefined,
          forgeError.message,
        );
      case "InsufficientScopeError":
        throw listPullRequests.fail(
          "Forbidden",
          { reason: "insufficient_scope" },
          forgeError.message,
        );
      case "ForbiddenError":
        throw listPullRequests.fail(
          "Forbidden",
          { reason: forgeError.reason ?? "unknown" },
          forgeError.message,
        );
      case "RateLimitedError":
        throw listPullRequests.fail(
          "RateLimited",
          { resetAt: forgeError.resetAt?.toISOString() },
          forgeError.message,
        );
      case "ForgeApiError":
        throw listPullRequests.fail(
          "Upstream",
          { status: forgeError.status ?? 0, message: forgeError.message },
          forgeError.message,
        );
      case "ForgeNetworkError":
      case "ForgeTimeoutError":
        throw listPullRequests.fail(
          "Unavailable",
          undefined,
          forgeError.message,
        );
      default:
        throw cause;
    }
  }
}

/** The listing path a cursor continues: its path, without the query; `""` for any other URL. */
function listingOf(cursor: string): string {
  const base = "https://cursor.invalid";
  if (!URL.canParse(cursor, base)) {
    return "";
  }
  const url = new URL(cursor, base);
  // Only a path on the API's own origin: not an absolute URL, nor a scheme-relative `//host/…` or
  // `/\host/…`.
  if (
    url.origin !== base ||
    !cursor.startsWith("/") ||
    cursor.startsWith("//")
  ) {
    return "";
  }
  for (const [key, value] of url.searchParams) {
    if (!CURSOR_QUERY.has(key) || !/^[A-Za-z0-9_-]+$/.test(value)) {
      return "";
    }
  }
  return url.pathname;
}

/** The cursor for a listing's next page: the `Link` header's URL, relative to the API's origin. */
function nextCursor(
  endpoint: GitHubEndpoint,
  nextUrl: string | undefined,
  listing?: string,
): string | undefined {
  if (nextUrl === undefined) {
    return undefined;
  }
  const api = new URL(endpoint.api);
  const next = new URL(nextUrl, api);
  if (next.origin !== api.origin) {
    throw listPullRequests.fail("Upstream", {
      status: 200,
      message: `the next page is outside the API: ${nextUrl}`,
    });
  }
  return (listing ?? next.pathname) + next.search;
}

function summary(thread: Thread, locator: RepoLocator): PullRequestSummary {
  const raw = thread.raw as { base?: { repo?: { id?: unknown } } };
  const branches = thread.branches;
  if (
    !branches?.head.sha ||
    !branches.base.sha ||
    raw.base?.repo?.id === undefined
  ) {
    throw listPullRequests.fail("Upstream", {
      status: 200,
      message: `pull request ${thread.ref.number} has no head, base or repository`,
    });
  }
  const repo: Repo = { ...locator, id: String(raw.base.repo.id) };
  const headRepo =
    branches.head.repo &&
    `${branches.head.repo.owner}/${branches.head.repo.name}`;
  return {
    repo,
    number: Number(thread.ref.number),
    title: thread.title,
    state: thread.state,
    draft: thread.isDraft,
    author: thread.author?.login,
    url: thread.url,
    createdAt: thread.createdAt?.toISOString(),
    updatedAt: thread.updatedAt?.toISOString(),
    head: {
      ref: branches.head.ref,
      sha: branches.head.sha,
      ...(headRepo && headRepo !== locator.path ? { repo: headRepo } : {}),
    },
    base: { ref: branches.base.ref, sha: branches.base.sha },
  };
}

function details(thread: Thread, locator: RepoLocator): PullRequest {
  return {
    ...summary(thread, locator),
    body: thread.body,
    closedAt: thread.closedAt?.toISOString(),
    mergedAt: thread.mergedAt?.toISOString(),
    stats: thread.stats && {
      additions: thread.stats.additions,
      deletions: thread.stats.deletions,
      changedFiles: thread.stats.changedFileCount,
      commits: thread.stats.commitCount,
    },
    checks: thread.checks && {
      state: thread.checks.state,
      total: thread.checks.total,
      failed: thread.checks.failed,
      url: thread.checks.url,
    },
    warnings: (thread.warnings ?? []).map(
      (warning) => `${warning.code}: ${warning.message}`,
    ),
  };
}

function commit(raw: ForgeCommit): Commit {
  return {
    sha: raw.sha,
    message: raw.message,
    parents: raw.parents,
    author: raw.author && {
      name: raw.author.name,
      email: raw.author.email,
      login: raw.author.actor?.login,
      date: raw.author.date?.toISOString(),
    },
    url: raw.url,
  };
}

function fileChange(raw: ChangedFile): FileChange {
  const changedLines = (raw.additions ?? 0) + (raw.deletions ?? 0) > 0;
  return {
    path: raw.path,
    previousPath: raw.previousPath,
    status: raw.status,
    additions: raw.additions,
    deletions: raw.deletions,
    sha: raw.sha,
    patchState:
      raw.patch !== undefined ? "inline" : changedLines ? "omitted" : "none",
    patch: raw.patch,
  };
}
