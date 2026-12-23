// A GitHub API stand-in serving the reads the forges nodule makes, shaped like api.github.com's
// answers (from PR dman-os/townframe#563). The native tests call it in place of the network; the
// component and node tests serve it over loopback HTTP to a fixture build of the component.

export interface FixtureRequest {
  method: string;
  /** The path and query, as sent to the API's origin. */
  path: string;
  headers: Headers;
}

export interface FixtureAnswer {
  status: number;
  headers: Record<string, string>;
  body: string;
}

export const REPO_ID = 943015181;
export const NUMBER = 563;
export const HEAD = "36a97982cc47861bfdc8b4249edf1fcff059a246";
export const BASE = "2de3b1b1cb30ad905e19e6c4c870d4e7defe9aa6";
export const PUSHED = "1111111111111111111111111111111111111111";

const COMMITS = [
  "1ab8882007201cbcb5e282e58af80bb01918e93c",
  "2ab8882007201cbcb5e282e58af80bb01918e93c",
  HEAD,
].map((sha, index) => ({
  sha,
  commit: {
    message: `commit ${index + 1}`,
    author: {
      name: "Dee",
      email: "dee@example.com",
      date: "2026-12-01T10:00:00Z",
    },
    committer: {
      name: "Dee",
      email: "dee@example.com",
      date: "2026-12-01T10:00:00Z",
    },
  },
  author: { login: "dman-os", id: 1, type: "User" },
  parents:
    index === 0
      ? [{ sha: BASE }]
      : [{ sha: `${index}ab8882007201cbcb5e282e58af80bb01918e93c` }],
  html_url: `https://github.com/dman-os/townframe/commit/${sha}`,
}));

const FILES = [
  {
    filename: "docs/adrs/022-authority-actors-capabilities-and-grants.md",
    status: "modified",
    additions: 2,
    deletions: 0,
    changes: 2,
    sha: "aa".repeat(20),
    patch: "@@ -117,6 +117,8 @@ grants\n context\n+added\n+lines\n",
  },
  {
    filename: "src/huge.rs",
    status: "modified",
    additions: 4000,
    deletions: 12,
    changes: 4012,
    sha: "bb".repeat(20),
  },
  {
    filename: "assets/logo.png",
    previous_filename: "logo.png",
    status: "renamed",
    additions: 0,
    deletions: 0,
    changes: 0,
    sha: "cc".repeat(20),
  },
];

/**
 * The fixture's state: a test sets `head` to push to the pull request, `afterPages` to push while
 * a read is in flight, and `rateLimited` to spend the rate limit. `requests` records every read.
 */
export class GitHubFixture {
  head = HEAD;
  rateLimited = false;
  /** Called once each commits or files page is served. */
  afterPages: (() => void) | undefined;
  readonly requests: string[] = [];
  readonly origin: string;

  constructor(origin: string) {
    this.origin = origin;
  }

  answer(request: FixtureRequest): FixtureAnswer {
    this.requests.push(`${request.method} ${request.path}`);
    if (request.headers.get("user-agent") === null) {
      return json(403, {
        message: "Request forbidden by administrative rules.",
      });
    }
    if (this.rateLimited) {
      return json(
        403,
        { message: "API rate limit exceeded for 127.0.0.1." },
        {
          "x-ratelimit-limit": "60",
          "x-ratelimit-remaining": "0",
          "x-ratelimit-reset": "1797277330",
        },
      );
    }
    const url = new URL(request.path, this.origin);
    const route = url.pathname
      .replace(/^\/repos\/dman-os\/townframe\//, `/repositories/${REPO_ID}/`)
      .replace(
        /^\/repositories\/\d+\/commits\/[0-9a-f]+\/(check-runs|status)$/,
        "/checks/$1",
      );
    const page = Number(url.searchParams.get("page") ?? 1);
    const perPage = Number(url.searchParams.get("per_page") ?? 30);
    switch (route) {
      case `/repositories/${REPO_ID}/pulls`:
        return this.paged(
          url,
          [this.pull(), { ...this.pull(), number: NUMBER - 1 }],
          page,
          perPage,
        );
      case `/repositories/${REPO_ID}/pulls/${NUMBER}`:
        return json(200, this.pull());
      case `/repositories/${REPO_ID}/pulls/${NUMBER}/commits`:
        return this.pages(
          this.paged(
            url,
            this.head === HEAD
              ? COMMITS
              : [...COMMITS, { ...COMMITS[2], sha: this.head }],
            page,
            perPage,
          ),
        );
      case `/repositories/${REPO_ID}/pulls/${NUMBER}/files`:
        return this.pages(this.paged(url, FILES, page, perPage));
      case "/checks/check-runs":
        return json(200, { total_count: 0, check_runs: [] });
      case "/checks/status":
        return json(200, { state: "pending", statuses: [] });
      default:
        return json(404, { message: "Not Found" });
    }
  }

  private pages(answer: FixtureAnswer): FixtureAnswer {
    this.afterPages?.();
    return answer;
  }

  private paged(
    url: URL,
    items: unknown[],
    page: number,
    perPage: number,
  ): FixtureAnswer {
    const headers: Record<string, string> = {};
    if (page * perPage < items.length) {
      // GitHub's next page keeps the listing's query and names the repository by id.
      const next = new URL(
        url.pathname.replace(
          /^\/repos\/dman-os\/townframe\//,
          `/repositories/${REPO_ID}/`,
        ) + url.search,
        this.origin,
      );
      next.searchParams.set("per_page", String(perPage));
      next.searchParams.set("page", String(page + 1));
      headers.link = `<${next.href}>; rel="next"`;
    }
    return json(
      200,
      items.slice((page - 1) * perPage, page * perPage),
      headers,
    );
  }

  private pull() {
    const repo = {
      id: REPO_ID,
      name: "townframe",
      full_name: "dman-os/townframe",
      owner: { login: "dman-os", id: 1, type: "User" },
    };
    return {
      number: NUMBER,
      node_id: "PR_kwDO",
      title: "Authority, actors, capabilities and grants",
      body: "The ADR.",
      state: "open",
      draft: false,
      user: { login: "dman-os", id: 1, type: "User" },
      html_url: `https://github.com/dman-os/townframe/pull/${NUMBER}`,
      created_at: "2026-12-01T10:00:00Z",
      updated_at: "2026-12-02T10:00:00Z",
      head: { ref: "adr-022", sha: this.head, repo },
      base: { ref: "main", sha: BASE, repo },
      additions: 4002,
      deletions: 12,
      changed_files: FILES.length,
      commits: COMMITS.length,
    };
  }
}

function json(
  status: number,
  body: unknown,
  headers: Record<string, string> = {},
): FixtureAnswer {
  return {
    status,
    headers: { "content-type": "application/json; charset=utf-8", ...headers },
    body: JSON.stringify(body),
  };
}
