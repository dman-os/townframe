// Opt-in local proof. Real build, real loopback transport and a separate native mother.
// No host ticket or proof endpoint in fixture.json; the mother only answers on its stdin.
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { expect, type Page } from "@playwright/test";
import { watchFailures } from "./shell";

const root = resolve(import.meta.dirname, "../../..");

function fixture(name: string, args: string[] = []) {
  const child = spawn(resolve(root, "target/debug/examples", name), args, {
    stdio: ["pipe", "pipe", "inherit"],
  });
  const lines = createInterface({ input: child.stdout })[
    Symbol.asyncIterator
  ]();
  return {
    async read(command?: string): Promise<string> {
      if (command) child.stdin.write(`${command}\n`);
      const line = await lines.next();
      if (line.done) throw new Error(`${name} exited before replying`);
      return line.value;
    },
    async close() {
      if (child.stdin.writableEnded) return;
      const exit = once(child, "exit");
      child.stdin.end();
      expect((await exit)[0]).toBe(0);
    },
  };
}

export async function withMother(
  origin: string,
  run: (host: ReturnType<typeof fixture>) => Promise<void>,
) {
  const url = new URL(origin);
  if (url.hostname !== "127.0.0.1" || !url.port) {
    throw new Error("Expected a free loopback origin");
  }
  const relay = fixture("web_fixture");
  try {
    const { relay_url } = JSON.parse(await relay.read());
    const mother = fixture("cipher_host_fixture", [relay_url]);
    try {
      const { host_ticket } = JSON.parse(await mother.read());
      const env = {
        ...process.env,
        PORT: url.port,
        HOST: url.hostname,
        RELAY_URL: relay_url,
        DAYTXT_DEFAULT_MOTHER_TICKET: host_ticket,
      };
      const command = ["run", "-A", "x/daytxt-web.ts"];
      execFileSync("deno", [...command, "--build"], {
        cwd: root,
        env,
        stdio: "inherit",
      });
      const server = spawn("deno", [...command, "--serve-only"], {
        cwd: root,
        env,
        stdio: "inherit",
      });
      try {
        await expect
          .poll(
            async () => {
              const response = await fetch(`${origin}/fixture.json`).catch(
                () => undefined,
              );
              return response?.ok && (await response.json()).relay_url;
            },
            { timeout: 30_000 },
          )
          .toBe(relay_url);
        await run(mother);
      } finally {
        server.kill();
      }
    } finally {
      await mother.close();
    }
  } finally {
    await relay.close();
  }
}

export async function proveDelivery(
  owner: Page,
  reader: Page,
  drawer: string,
  mother: ReturnType<typeof fixture>,
) {
  // The reader knows the mother through the drawer, not through the owner's private request.
  await reader.getByRole("button", { name: "Show context" }).click();
  const context = reader.getByRole("dialog", { name: "Context" });
  await expect(context).toContainText("Mother node", { timeout: 30_000 });
  await expect(context).not.toContainText(/Reserved limits|Expires|Not hosted/);
  const profile = reader.context();
  await reader.close();

  const text = "Only the mother can deliver this note";
  await owner.getByRole("button", { name: "New note", exact: true }).click();
  await owner.getByRole("textbox", { name: "Note text" }).fill(text);
  await owner.getByRole("button", { name: "Save", exact: true }).click();
  await expect(owner.locator('[part~="drawers-source"]')).toHaveText(text);
  await owner.getByRole("button", { name: "Show context" }).click();
  const doc = await owner
    .getByRole("dialog", { name: "Context" })
    .locator("dt", { hasText: /^Document$/ })
    .locator("+ dd")
    .innerText();
  await expect
    .poll(
      async () => {
        const answer = await mother.read(`holds ${doc}`);
        if (answer.startsWith("err")) throw new Error(answer);
        return answer;
      },
      { timeout: 120_000 },
    )
    .toBe("yes");
  await owner.goBack();
  await owner
    .getByRole("button", { name: "Show Settings", exact: true })
    .click();
  await owner
    .getByRole("button", { name: "Open Node settings", exact: true })
    .click();
  const node = owner.getByRole("region", { name: "This node" });
  await expect(node).toContainText("Connected");
  await expect(node).toContainText(drawer);
  await expect(node).toContainText("1 active");
  await expect(node).not.toContainText(
    /endpoint|capability=|Only the mother can deliver/,
  );
  await owner.close();

  const reopened = await profile.newPage();
  const failures = watchFailures(reopened);
  await reopened.goto("/?open=dayframe.cabinet");
  await reopened
    .getByRole("button", { name: `Open ${drawer}`, exact: true })
    .click({ timeout: 90_000 });
  await reopened.getByRole("button", { name: `Open note ${text}` }).click({
    timeout: 120_000,
  });
  await expect(reopened.locator('[part~="drawers-source"]')).toHaveText(text);
  await reopened
    .getByRole("button", { name: "Show Settings", exact: true })
    .click();
  await reopened
    .getByRole("button", {
      name: "Open Node settings",
      exact: true,
    })
    .click();
  const settings = reopened.getByRole("region", { name: "This node" });
  await expect(settings).toContainText("Connected", { timeout: 30_000 });
  await expect(settings).not.toContainText(drawer);
  await mother.close();
  await expect(settings).toContainText("Disconnected", { timeout: 60_000 });
  expect(failures).toEqual([]);
}
