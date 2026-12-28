#!/usr/bin/env node

// Puts a packed release (`x/daytxt-release.ts`) on the cluster at mothership-alpha. The order of a
// first deployment, and what to do when something is wrong, is in `src/infra/daytxt_web/README.md`.
//
//   nix develop .#deploy -c node x/daytxt-deploy.ts <command>
//
//   image [release]      make the image, run it here and check every file it serves; no network
//   push [release]       put that image in the cluster's registry
//   plan [release]       what `apply` would change
//   apply [release]      deploy it, then check it from inside the cluster; asks before changing anything
//   listener             add the site's HTTPS listener to the shared gateway; once per site
//   verify [release]     check the public site, file by file
//   status               what is deployed, what was, and how much room the host has
//   rollback [image]     deploy the image that ran before this one, or the one named
//   dns [plan|apply]     the site's DNS record; needs TF_VAR_infomaniak_token
//
// `[release]` is a name from `x/daytxt-release.ts list`; without it, the newest.
//
//   --allow-dirty          deploy a release built from uncommitted changes
//   --allow-same-version   deploy a component whose bytes changed and whose version did not
//
// DAYTXT_ENV and DAYTXT_HOST make a second, separate site: `DAYTXT_ENV=stg DAYTXT_HOST=…`.
//
// Everything reaches the cluster through SSH. The registry and the Kubernetes API are only ever
// tunnelled, passwords are read when they are needed and never printed, and the one credential that
// has to be a file (OpenTofu's) is in a private directory that goes when the command ends.

import { type ChildProcess, spawn } from "node:child_process";
import { resolve4 } from "node:dns/promises";
import { once } from "node:events";
import { existsSync } from "node:fs";
import {
  mkdir,
  mkdtemp,
  readFile,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import http from "node:http";
import https from "node:https";
import { connect } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline/promises";
import { setTimeout as sleep } from "node:timers/promises";
import { brotliDecompressSync } from "node:zlib";
import {
  contentSecurityPolicy,
  relaySources,
  webRelayUrl,
} from "./daytxt-csp.ts";
import {
  type Component,
  filesUnder,
  findRelease,
  type Release,
  serveRelease,
  sha256,
} from "./daytxt-release.ts";
import { freePort } from "./serve.ts";
import { $, exited, output, root, run } from "./utils.ts";

const SSH_HOST = "dman-os@mothership-alpha";
/** The host's public address, where its gateway listens. */
const EDGE_IPV4 = "49.12.234.37";
/** What the cluster calls its registry. The name has no DNS record; the nodes know the way. */
const REGISTRY = "registry.fabricacorp.com";
const REPOSITORY = "prd/daytxt-web";
/** Of the services in namespace `registry` and of the Kubernetes API, as the host reaches them. */
const REGISTRY_PORT = 8080;
const API_PORT = 6443;

const ENV = process.env.DAYTXT_ENV ?? "prd";
const SITE_HOST = process.env.DAYTXT_HOST ?? "daytxt.fabricacorp.com";
const NAMESPACE = `${ENV}-daytxt`;
const NAME = "daytxt-web";
const GATEWAY = { name: "main-gateway", namespace: "envoy-gateway" };

type Located = Awaited<ReturnType<typeof findRelease>>;
/** Host of the transport relay, or empty. */
type Expected = { release: Release; relayHost: string };

/** A new directory only this user can read. It goes when its scope ends. */
async function temporary(parent: string, prefix: string) {
  const path = await mkdtemp(join(parent, prefix));
  return { path, [Symbol.asyncDispose]: () => rm(path, { recursive: true }) };
}

/** For secrets: in memory where the system has such a place. */
const privateDirectory = () =>
  temporary(process.env.XDG_RUNTIME_DIR ?? tmpdir(), "daytxt-deploy-");

/** On disk rather than in memory: these are as large as the release. */
const privateLayers = () => temporary(tmpdir(), "daytxt-image-");

/** Waits until `child` accepts connections on `port`. The result stops it when its scope ends. */
async function running(child: ChildProcess, port: number, what: string) {
  let ended = false;
  const end = exited(child).finally(() => {
    ended = true;
  });
  while (true) {
    const socket = connect(port, "127.0.0.1");
    try {
      await once(socket, "connect");
      break;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ECONNREFUSED") throw error;
      if (ended) throw new Error(`${what} did not start`);
      await sleep(100);
    } finally {
      socket.destroy();
    }
  }
  return {
    port,
    async [Symbol.asyncDispose]() {
      child.kill();
      await end;
    },
  };
}

/** A port on this machine that leads to `remote` as the cluster's host sees it. */
async function tunnel(remote: string) {
  const port = await freePort();
  const [ssh, ...args] =
    $`ssh -N -o BatchMode=yes -o ExitOnForwardFailure=yes -L 127.0.0.1:${String(port)}:${remote} ${SSH_HOST}`;
  const child = spawn(ssh, args, { stdio: ["ignore", "inherit", "inherit"] });
  return running(child, port, `the tunnel to ${remote}`);
}

/** Runs `command` on the cluster's host. */
async function onHost(command: string[], stdin?: string) {
  const quoted = command.map((arg) => `'${arg.replaceAll("'", `'\\''`)}'`);
  return await output($`ssh -o BatchMode=yes ${SSH_HOST} ${quoted.join(" ")}`, {
    input: stdin ?? "",
    quiet: true,
  });
}

const kubectl = (args: string[], stdin?: string) =>
  onHost(
    [
      "sudo",
      "-n",
      "kubectl",
      "--kubeconfig=/etc/rancher/k3s/k3s.yaml",
      ...args,
    ],
    stdin,
  );

/** The object, or `undefined` if there is none. */
async function get<T>(...args: string[]): Promise<T | undefined> {
  const text = await kubectl([
    "get",
    ...args,
    "--ignore-not-found",
    "-o",
    "json",
  ]);
  return text === "" ? undefined : JSON.parse(text);
}

async function clusterAddress(namespace: string, service: string) {
  const found = await get<{ spec: { clusterIP: string } }>(
    "-n",
    namespace,
    "service",
    service,
  );
  if (found === undefined) {
    throw new Error(`there is no service ${service} in ${namespace}`);
  }
  return found.spec.clusterIP;
}

type PodSpec = {
  containers: { image: string; env?: { name: string; value?: string }[] }[];
};
type Deployment = {
  spec: { template: { spec: PodSpec } };
  status: { readyReplicas?: number; updatedReplicas?: number };
};
type ReplicaSet = {
  metadata: {
    creationTimestamp: string;
    annotations: Record<string, string>;
  };
  spec: { template: { spec: PodSpec } };
};

const deployment = () => get<Deployment>("-n", NAMESPACE, "deployment", NAME);

const relayOf = ({ spec }: Deployment) =>
  spec.template.spec.containers[0].env?.find(
    ({ name }) => name === "DAYTXT_RELAY_HOST",
  )?.value ?? "";

/** Every image the deployment has had and Kubernetes still knows of, newest first. */
async function history() {
  const { items } = (await get<{ items: ReplicaSet[] }>(
    "-n",
    NAMESPACE,
    "replicasets",
  ))!;
  return items
    .map(({ metadata, spec }) => ({
      revision: Number(
        metadata.annotations["deployment.kubernetes.io/revision"],
      ),
      created: metadata.creationTimestamp,
      image: spec.template.spec.containers[0].image,
    }))
    .sort((a, b) => b.revision - a.revision);
}

/**
 * Pushes the release's image to a registry on this machine's `port` and says its digest. The same
 * release always makes the same image, so the digest is known before anything leaves the machine.
 */
async function pushImage(
  { directory, release }: Located,
  port: number,
  dockerConfig: string,
) {
  const caddy = process.env.DAYTXT_CADDY;
  if (caddy === undefined) {
    throw new Error(
      "DAYTXT_CADDY is not set: run this in `nix develop .#deploy`",
    );
  }
  await using work = await privateLayers();
  // The server is a layer of its own, so a release that keeps it sends and stores only the site.
  const tar = (archive: string, ...rest: string[]) =>
    run(
      $`tar --create --file=${archive} --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner --mode=u=rwX,go=rX ${rest}`,
      { quiet: true },
    );
  const server = `${work.path}/server.tar`;
  const site = `${work.path}/site.tar`;
  await tar(server, "-C", dirname(caddy), "caddy");
  await tar(
    site,
    "-C",
    directory,
    "--transform=s,^\\(Caddyfile\\|csp.caddy\\)$,etc/caddy/\\1,",
    "Caddyfile",
    "csp.caddy",
    "site",
  );

  const name = `127.0.0.1:${port}/${REPOSITORY}`;
  const tag = `${name}:${release.version}`;
  // What `crane` prints of the first two is the image's name, which is no news.
  const options = { env: { DOCKER_CONFIG: dockerConfig }, quiet: true };
  await output(
    $`crane append --platform=linux/amd64 --oci-empty-base --new_layer=${server} --new_layer=${site} --new_tag=${tag}`,
    options,
  );
  await output(
    $`crane mutate ${tag} --set-platform=linux/amd64 --user=65532:65532 --exposed-ports=8080/tcp --entrypoint=/caddy,run,--adapter,caddyfile,--config,/etc/caddy/Caddyfile --label=org.opencontainers.image.revision=${release.commit} --label=org.opencontainers.image.version=${release.version} --tag=${tag}`,
    options,
  );
  const digest = await output($`crane digest ${tag}`, options);
  return { digest, local: `${name}@${digest}` };
}

const digestFile = ({ directory }: Located) => `${directory}/image-digest`;

async function imageOf(located: Located) {
  const file = digestFile(located);
  if (!existsSync(file)) {
    throw new Error(
      `${located.release.version} has no image yet: run \`image\` first`,
    );
  }
  return `${REGISTRY}/${REPOSITORY}@${await readFile(file, "utf8")}`;
}

/** Makes the image, unpacks it again and runs what came out, as the container's user would. */
async function image(located: Located) {
  await using work = await privateLayers();
  const registryPort = await freePort();
  await using registry = await running(
    spawn(
      "crane",
      [
        "registry",
        "serve",
        `--address=127.0.0.1:${registryPort}`,
        `--disk=${work.path}`,
      ],
      { stdio: "ignore" },
    ),
    registryPort,
    "the local registry",
  );
  const { digest, local } = await pushImage(located, registry.port, work.path);

  const options = { env: { DOCKER_CONFIG: work.path }, quiet: true };
  const unpacked = `${work.path}/root`;
  const exported = `${work.path}/root.tar`;
  await mkdir(unpacked);
  await run($`crane export ${local} ${exported}`, options);
  await run($`tar --extract --file=${exported} --directory=${unpacked}`, {
    quiet: true,
  });
  const relayHost = "relay.example.org";
  const port = await freePort();
  await using server = await running(
    // The image is nothing but its own files, so that is all it may find here either.
    serveRelease(["unshare", "--user", `--root=${unpacked}`, "/caddy"], {
      configuration: "/etc/caddy/Caddyfile",
      root: "/site",
      address: `127.0.0.1:${port}`,
      relayHost,
    }),
    port,
    "the image",
  );
  await verify(`http://127.0.0.1:${server.port}`, {
    release: located.release,
    relayHost,
  });
  // Keep the exact checked image for the cluster operator after the temporary registry exits.
  // OCI preserves the manifest digest; a Docker tarball can change it on import.
  const layout = `${work.path}/oci`;
  await run($`crane pull --format=oci ${local} ${layout}`, options);
  const archive = `${located.directory}/image.oci.tar`;
  await run(
    $`tar --create --file=${archive} -C ${layout} oci-layout index.json blobs`,
  );
  await writeFile(digestFile(located), digest);
  console.log(
    `${located.release.version} is ${REPOSITORY}@${digest}\n${archive}`,
  );
}

/** Refuses a push that would leave the host so full that Kubernetes starts evicting its pods. */
async function requireRoom({ directory }: Located) {
  let size = 0;
  for (const path of await filesUnder(directory)) {
    if (path !== `${directory}/image.oci.tar`) size += (await stat(path)).size;
  }
  // The registry keeps the layers, the node keeps them again and unpacked too. Most of a release
  // is wasm and Brotli, so this counts the layers at full size: more than it takes, never less.
  const needed = 3 * size;
  const { available, floor } = await room();
  if (available - needed < floor) {
    throw new Error(
      `${SSH_HOST} has ${gib(available)} free and this release can take ${gib(
        needed,
      )}. Below ${gib(
        floor,
      )} Kubernetes evicts pods, every site's. Free some space first.`,
    );
  }
}

const gib = (bytes: number) => `${(bytes / 1024 ** 3).toFixed(1)} GiB`;

async function room() {
  const printed = await onHost(["df", "--output=avail", "-B1", "/"]);
  const available = Number(printed.split("\n")[1]);
  const nodes = (await get<{ items: { metadata: { name: string } }[] }>(
    "nodes",
  ))!.items;
  const { kubeletconfig } = JSON.parse(
    await kubectl([
      "get",
      "--raw",
      `/api/v1/nodes/${nodes[0].metadata.name}/proxy/configz`,
    ]),
  );
  const limit: string = kubeletconfig.evictionHard["imagefs.available"];
  const floor = limit.match(/^(\d+)Gi$/);
  if (floor === null) {
    throw new Error(`the kubelet's eviction limit is not in Gi: ${limit}`);
  }
  return { available, floor: Number(floor[1]) * 1024 ** 3 };
}

async function push(located: Located) {
  const expected = await imageOf(located);
  await requireRoom(located);
  await using secrets = await privateDirectory();
  await using registry = await tunnel(
    `${await clusterAddress("registry", "registry")}:${REGISTRY_PORT}`,
  );
  const secret = (await get<{ data: Record<string, string> }>(
    "-n",
    "registry",
    "secret",
    "registry-auth",
  ))!;
  await output(
    $`crane auth login 127.0.0.1:${String(registry.port)} --username=publisher --password-stdin`,
    {
      env: { DOCKER_CONFIG: secrets.path },
      quiet: true,
      input: Buffer.from(
        secret.data["publisher-password"],
        "base64",
      ).toString(),
    },
  );
  const { digest } = await pushImage(located, registry.port, secrets.path);
  if (!expected.endsWith(digest)) {
    throw new Error(
      `the registry has ${digest} and \`image\` checked ${expected}: run \`image\` again`,
    );
  }
  console.log(`pushed ${expected}`);
}

/** Runs `use` with OpenTofu able to reach the cluster. */
async function withCluster(
  use: (env: Record<string, string>) => Promise<unknown>,
) {
  await using secrets = await privateDirectory();
  await using api = await tunnel(`127.0.0.1:${API_PORT}`);
  const config = await onHost([
    "sudo",
    "-n",
    "cat",
    "/etc/rancher/k3s/k3s.yaml",
  ]);
  const server = `https://127.0.0.1:${API_PORT}`;
  if (!config.includes(server)) {
    throw new Error(`the host's kubeconfig does not name ${server}`);
  }
  const path = `${secrets.path}/kubeconfig`;
  await writeFile(
    path,
    config.replace(server, `https://127.0.0.1:${api.port}`),
    { mode: 0o600 },
  );
  await use({
    KUBE_CONFIG_PATH: path,
    DAYTXT_ENV: ENV,
    DAYTXT_HOST: SITE_HOST,
    DAYTXT_EDGE_IPV4: EDGE_IPV4,
  });
}

const terragrunt = (
  unit: "site" | "dns",
  env: Record<string, string>,
  ...args: string[]
) =>
  run($`terragrunt ${args}`, {
    cwd: `${root}/src/infra/daytxt_web/${unit}`,
    env,
  });

/** What the site at `origin` says it is. */
async function deployedRelease(origin: string) {
  const response = await request(`${origin}/release.json`);
  if (response.status !== 200) {
    throw new Error(`${origin}/release.json answered ${response.status}`);
  }
  return JSON.parse(response.body.toString()) as Release;
}

/** Runs `use` with the site's address inside the cluster, which no gateway stands before. */
async function inside<T>(use: (origin: string) => Promise<T>) {
  await using site = await tunnel(
    `${await clusterAddress(NAMESPACE, NAME)}:8080`,
  );
  return await use(`http://127.0.0.1:${site.port}`);
}

/**
 * A browser keeps the components it installed and fetches one again only when its version changes.
 * New bytes under an old version would reach new readers and never the ones who came before.
 */
async function requireNewVersions(next: Release) {
  if ((await deployment()) === undefined) return;
  const current = await inside(deployedRelease);
  const stale = (kind: "packages" | "services") =>
    next[kind]
      .filter((component: Component) =>
        current[kind].some(
          ({ name, version, source }) =>
            name === component.name &&
            version === component.version &&
            source !== component.source,
        ),
      )
      .map(({ name, version }) => `${name} ${version}`);
  const names = [...stale("packages"), ...stale("services")];
  if (names.length > 0) {
    throw new Error(
      `${names.join(
        ", ",
      )} changed since ${current.version} and kept the same version, so returning browsers would keep the old one. Raise the version, or pass --allow-same-version if only the build differs.`,
    );
  }
}

async function rollOut(site: string) {
  await withCluster((env) =>
    terragrunt("site", { ...env, DAYTXT_IMAGE: site }, "apply"),
  );
}

async function apply(located: Located, flags: Set<string>) {
  const { release } = located;
  if (release.dirty && !flags.has("--allow-dirty")) {
    throw new Error(
      `${release.version} was built from uncommitted changes: build it from a commit, or pass --allow-dirty`,
    );
  }
  if (!flags.has("--allow-same-version")) await requireNewVersions(release);
  await rollOut(await imageOf(located));
  await verifyInside(release);
}

async function verifyInside(expected: Release) {
  const relayHost = relayOf((await deployment())!);
  await inside((origin) => verify(origin, { release: expected, relayHost }));
}

async function rollback(to?: string) {
  const [current, ...earlier] = await history();
  const target = to ?? earlier[0]?.image;
  if (target === undefined) {
    throw new Error("Kubernetes knows of no earlier image: name one");
  }
  console.log(`from ${current.image}\n  to ${target}`);
  await rollOut(target);
  await verifyInside(await inside(deployedRelease));
}

type Listener = { name: string; hostname?: string };
type Gateway = {
  spec: { listeners: Listener[] };
  status: {
    listeners: {
      name: string;
      attachedRoutes: number;
      conditions: { type: string; status: string; message: string }[];
    }[];
  };
};

const gateway = async () =>
  (await get<Gateway>(
    "-n",
    GATEWAY.namespace,
    "gateway.gateway.networking.k8s.io",
    GATEWAY.name,
  ))!;

/**
 * Adds the site's listener to the gateway all sites share. Server-side apply owns single entries of
 * the list, so this changes its own and cannot take another site's away.
 */
async function addListener() {
  const listener = JSON.stringify({
    apiVersion: "gateway.networking.k8s.io/v1",
    kind: "Gateway",
    metadata: GATEWAY,
    spec: {
      listeners: [
        {
          name: `https-${NAMESPACE}`,
          hostname: SITE_HOST,
          port: 443,
          protocol: "HTTPS",
          allowedRoutes: {
            namespaces: {
              from: "Selector",
              selector: {
                matchLabels: { "kubernetes.io/metadata.name": NAMESPACE },
              },
            },
          },
          tls: {
            mode: "Terminate",
            certificateRefs: [
              {
                group: "",
                kind: "Secret",
                name: `${NAMESPACE}-tls`,
              },
            ],
          },
        },
      ],
    },
  });
  console.log("waiting for the certificate, up to five minutes");
  await kubectl([
    "-n",
    GATEWAY.namespace,
    "wait",
    "--for=condition=Ready",
    "--timeout=5m",
    `certificate/${NAMESPACE}-tls`,
  ]);

  const applied = (...more: string[]) =>
    kubectl(
      [
        "apply",
        "--server-side",
        `--field-manager=${NAMESPACE}`,
        "-f",
        "-",
        ...more,
      ],
      listener,
    );
  const names = ({ spec }: Gateway) => spec.listeners.map(({ name }) => name);
  const before = names(await gateway());
  const after = names(
    JSON.parse(await applied("--dry-run=server", "-o", "json")),
  );
  const lost = before.filter((name) => !after.includes(name));
  if (lost.length > 0) {
    throw new Error(`this would remove the listeners ${lost.join(", ")}`);
  }
  console.log(`listeners now:   ${before.join(", ")}`);
  console.log(`listeners after: ${after.join(", ")}`);
  if (!(await confirmed(`Change ${GATEWAY.name}?`))) return;
  await applied();
  await kubectl([
    "-n",
    GATEWAY.namespace,
    "wait",
    "--for=condition=Programmed",
    "--timeout=2m",
    `gateway/${GATEWAY.name}`,
  ]);
  await printListeners();
}

/** Asks a yes or no question, to which the default is no. */
async function confirmed(question: string): Promise<boolean> {
  if (!process.stdin.isTTY)
    throw new Error(`${question} Only a terminal can say`);
  const { stdin: input, stderr } = process;
  using terminal = createInterface({ input, output: stderr });
  return /^y(es)?$/i.test(await terminal.question(`${question} [y/N] `));
}

async function printListeners() {
  for (const { name, attachedRoutes, conditions } of (await gateway()).status
    .listeners) {
    const failing = conditions.filter(
      ({ type, status }) =>
        ["Accepted", "Programmed", "ResolvedRefs"].includes(type) &&
        status !== "True",
    );
    console.log(
      `  ${name}: ${attachedRoutes} routes${failing
        .map(({ type, message }) => `, not ${type}: ${message}`)
        .join("")}`,
    );
  }
}

/** One request as a browser would send it, with the answer's bytes as they came. */
function request(url: string, headers: Record<string, string> = {}) {
  return new Promise<{
    status: number;
    headers: http.IncomingHttpHeaders;
    body: Buffer;
  }>((resolve, reject) => {
    const client = url.startsWith("https:") ? https : http;
    client
      .get(url, { headers }, (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk) => chunks.push(chunk));
        response.on("error", reject);
        response.on("end", () =>
          resolve({
            status: response.statusCode!,
            headers: response.headers,
            body: Buffer.concat(chunks),
          }),
        );
      })
      .on("error", reject);
  });
}

const TYPES: Record<string, string> = {
  css: "text/css; charset=utf-8",
  html: "text/html; charset=utf-8",
  js: "text/javascript; charset=utf-8",
  json: "application/json",
  png: "image/png",
  wasm: "application/wasm",
  webp: "image/webp",
  woff2: "font/woff2",
};

/** Asks `origin` for everything in the release and checks the bytes and what is said about them. */
async function verify(origin: string, { release, relayHost }: Expected) {
  const problems: string[] = [];
  const expect = (what: string, actual: unknown, expected: unknown) => {
    if (actual !== expected) {
      problems.push(`${what}: ${actual}, expected ${expected}`);
    }
  };
  const policy = contentSecurityPolicy(
    relayHost === "" ? "" : relaySources(`https://${relayHost}`),
  );
  let transferred = 0;

  const check = async (path: string, hash: string, type: string) => {
    const url = `${origin}/${path}`;
    const encodings = { "accept-encoding": "gzip, deflate, br, zstd" };
    const { status, headers, body } = await request(url, encodings);
    if (status !== 200) return expect(`${path} status`, status, 200);
    transferred += body.length;
    const encoding = headers["content-encoding"];
    expect(
      `${path} encoding`,
      encoding,
      /\.(css|html|js|json|wasm)$/.test(path) || path === "invite-unstable"
        ? "br"
        : undefined,
    );
    const bytes = encoding === "br" ? brotliDecompressSync(body) : body;
    expect(`${path} SHA-256`, sha256(bytes), hash);
    expect(`${path} type`, headers["content-type"], type);
    expect(`${path} caching`, headers["cache-control"], "no-cache");
    expect(`${path} nosniff`, headers["x-content-type-options"], "nosniff");
    expect(`${path} policy`, headers["content-security-policy"], policy);
    const again = await request(url, {
      ...encodings,
      "if-none-match": headers.etag ?? "",
    });
    expect(`${path} asked again`, again.status, 304);
  };
  const names = Object.keys(release.files);
  // In turn, so what this measures is the server and not this machine's appetite for sockets.
  for (const name of names) {
    await check(name, release.files[name], TYPES[name.split(".").at(-1)!]);
  }
  await check("invite-unstable", release.files["index.html"], TYPES.html);

  const settings = await request(`${origin}/fixture.json`);
  expect(
    "fixture.json",
    settings.body.toString(),
    relayHost === ""
      ? "{}"
      : `{"relay_url":"${webRelayUrl(`https://${relayHost}`)}"}`,
  );
  const live = await deployedRelease(origin);
  expect("release", live.version, release.version);
  const missing = await request(`${origin}/no-such-file`);
  expect("a missing file", missing.status, 404);
  if (origin.startsWith("https:")) {
    const plain = await request(`${origin.replace("https:", "http:")}/`);
    expect("plain HTTP", plain.status, 301);
    expect("plain HTTP leads to", plain.headers.location, `${origin}/`);
  }

  if (problems.length > 0) {
    throw new Error(
      `${origin} is not ${release.version} as built:\n  ${problems.join(
        "\n  ",
      )}`,
    );
  }
  console.log(
    `${origin} serves ${release.version}: ${names.length} files as built, ${(
      transferred / 1024 ** 2
    ).toFixed(1)} MiB sent`,
  );
}

async function status() {
  const { available, floor } = await room();
  console.log(
    `room:  ${gib(available)} free on the host; pods are evicted below ${gib(
      floor,
    )}`,
  );
  const found = await deployment();
  if (found === undefined) {
    console.log(`site:  nothing deployed in ${NAMESPACE}`);
  } else {
    const live = await inside(deployedRelease);
    console.log(
      `site:  ${live.version}, ${
        found.status.readyReplicas ?? 0
      } ready, relay ${relayOf(found) || "none"}`,
    );
    for (const { revision, created, image } of await history()) {
      console.log(`  ${revision}  ${created}  ${image}`);
    }
  }
  const certificate = await get<{
    status?: {
      conditions?: { type: string; status: string }[];
      notAfter?: string;
    };
  }>("-n", GATEWAY.namespace, "certificate", `${NAMESPACE}-tls`);
  const ready =
    certificate?.status?.conditions?.find(({ type }) => type === "Ready")
      ?.status === "True";
  console.log(
    `certificate:  ${
      certificate === undefined
        ? "none"
        : ready
          ? `ready, until ${certificate.status!.notAfter}`
          : "not ready"
    }`,
  );
  const addresses: string[] = await resolve4(SITE_HOST).catch((error) => {
    if (["ENOTFOUND", "ENODATA"].includes(error.code)) return [];
    throw error;
  });
  console.log(
    `${SITE_HOST}:  ${addresses.join(", ") || "no DNS record"}${
      addresses.length > 0 && !addresses.includes(EDGE_IPV4)
        ? `, not ${EDGE_IPV4}`
        : ""
    }`,
  );
  console.log(`${GATEWAY.name}:`);
  await printListeners();
}

const args = process.argv.slice(2);
const flags = new Set(args.filter((arg) => arg.startsWith("--")));
const [command, argument] = args.filter((arg) => !arg.startsWith("--"));
switch (command) {
  case "image":
    await image(await findRelease(argument));
    break;
  case "push":
    await push(await findRelease(argument));
    break;
  case "plan": {
    const planned = await imageOf(await findRelease(argument));
    await withCluster((env) =>
      terragrunt("site", { ...env, DAYTXT_IMAGE: planned }, "plan"),
    );
    break;
  }
  case "apply":
    await apply(await findRelease(argument), flags);
    break;
  case "listener":
    await addListener();
    break;
  case "verify": {
    const { release } = await findRelease(argument);
    const relayHost = relayOf((await deployment())!);
    await verify(`https://${SITE_HOST}`, { release, relayHost });
    break;
  }
  case "status":
    await status();
    break;
  case "rollback":
    await rollback(argument);
    break;
  case "dns": {
    const action = argument ?? "plan";
    if (action !== "plan" && action !== "apply") {
      throw new Error("dns takes `plan` or `apply`");
    }
    await withCluster((env) => terragrunt("dns", env, action));
    break;
  }
  default:
    console.error(
      "usage: daytxt-deploy.ts image | push | plan | apply | listener | verify | status | rollback | dns",
    );
    process.exit(2);
}
