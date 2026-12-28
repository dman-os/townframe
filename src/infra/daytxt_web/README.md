# Deploying the daytxt web app

`daytxt.fabricacorp.com` is a set of files behind a web server, on the k3s cluster at
`mothership-alpha`. There is no database and no volume: a reader's identity and drawers live in
their own browser, under this hostname. It follows `www.operator.dog`, which runs on the same
cluster.

Everything goes through two scripts:

| Script | What it does |
| --- | --- |
| `x/daytxt-release.ts` | builds the site from a commit and packs it into one directory, a *release* |
| `x/daytxt-deploy.ts` | makes an image of a release, puts it on the cluster, checks it, goes back |

They need SSH to `dman-os@mothership-alpha` with passwordless `sudo kubectl`, and nothing else set
up. `nix develop .#deploy` has the tools, and is small because it has no Rust.

Below, `release` and `deploy` stand for:

```sh
alias release='nix develop -c node x/daytxt-release.ts'
alias deploy='nix develop .#deploy -c node x/daytxt-deploy.ts'
```

## An ordinary update

```sh
release build      # from a clean commit
deploy image       # makes the image, runs it here, checks every file it serves
deploy push
deploy plan        # optional: read what would change
deploy apply       # shows the change, asks, deploys, checks it from inside the cluster
deploy verify      # checks the public site
```

The new version starts answering before the old one stops, so there is no gap.

`apply` stops if a micro or service has new bytes and the version it had before. A browser that
installed it once asks for it again only when the version changes, so without a new version returning
readers would keep the old one. Raise `package_version` in the micro's sidecar, or `version` in the
service's recipe. If you know the difference does not matter, pass `--allow-same-version`.

## Handing the image to the cluster operator

`deploy image` also saves the verified linux/amd64 image. From `.releases/daytxt-web/<version>/`
give the operator `image.oci.tar`, `image-digest` and `release.json`. They need neither Cargo nor
the checkout. This is an OCI layout in a tar archive, not a Docker save file. On a machine with
access to the registry, after checking available space:

```sh
mkdir layout
tar -xf image.oci.tar -C layout
repo=registry.fabricacorp.com/prd/daytxt-web
crane push layout "$repo:$version"
test "$(crane digest "$repo:$version")" = "$(cat image-digest)"
```

Use the `version` from `release.json` for `$version`. Only roll out if the digests match; pin
`$repo@<image-digest>`, not the tag. The container serves HTTP on 8080, with `/healthz` for probes
and `/release.json` for checking the commit. If not using `deploy apply`, compare package and
service versions with the current release yourself before rolling out.

## Going back

```sh
deploy status      # what runs now, and the images before it
deploy rollback    # the previous one; or name an image from the list
```

Readers' data stays. Never clear browser storage to go back: it holds their identity and drawers.

## The first deployment

1. **Make room on the host.** See [the disk](#the-disk) below. `deploy push` refuses if there is too
   little.
2. **DNS.** Either add an `A` record by hand in Infomaniak, `daytxt` in the zone `fabricacorp.com`,
   to `49.12.234.37`; or let OpenTofu do it, with a token from the infra Infisical project:

   ```sh
   export TF_VAR_infomaniak_token=…
   deploy dns plan
   deploy dns apply
   ```

   This comes first because the certificate is issued only once the name leads to the host.
3. **The site**: `release build`, then `deploy image`, `push`, `plan` and `apply`. It is now
   running, and only the cluster can reach it. `plan` should add eight things and change none.
4. **The public address**: `deploy listener`. It waits for the certificate, shows the gateway's
   listeners before and after, asks, and adds ours.
5. `deploy verify`, then open the site in a private window: enable a micro, write a note, reload.

`deploy status` says which of these are done.

## Checking it in a browser

The browser tests can run against a site that is already up:

```sh
DAYTXT_WEB_URL=https://daytxt.fabricacorp.com pnpm -C src/daytxt_web exec playwright test locations.spec.ts
```

`release serve` runs a release on this machine with the same server and the same configuration.

## A second site to rehearse on

`DAYTXT_ENV=stg DAYTXT_HOST=daytxt-stg.fabricacorp.com` before any `deploy` command makes a separate
site: its own namespace, state, certificate, listener and DNS record. Use it to try an upgrade with a
browser that already has data, before the real address does.

## Sharing between browsers

`relay_host` in [`site/terragrunt.hcl`](./site/terragrunt.hcl) names the Iroh transport relay. While it
is empty every browser keeps to itself: notes work, sharing does not. Set it to a host name without
`https://`, and run `deploy apply`. The server puts it both in the settings the app reads and in the
security policy that lets the app connect to it.

`euc1-1.relay.n0.iroh.link.` works: on 24 December 2026 two separate browsers on a packed
release invited, joined and synced notes both ways through it (`people.spec.ts`). The server
strips the final dot for the web node (Firefox cannot permit a dotted dial under its content
policy; measured directly), so the spelling written here may keep or omit it. It is a public relay that n0,
who make Iroh, run for [development and hobby use](https://docs.iroh.computer/iroh-services/relays/public):
free, rate-limited and with no promise of staying up. It sees addresses, times and sizes, and cannot
read what passes. They sell quieter ones too; daytxt can only name a relay, not send it a key.

## What is where

| Thing | Where | Owned by |
| --- | --- | --- |
| Namespace, 2 replicas, service, pull secret, certificate, routes | [`site/`](./site) | OpenTofu state `daytxt-web-site-prd` |
| DNS record | [`dns/`](./dns) | OpenTofu state `daytxt-web-dns-prd`, or nothing if made by hand |
| HTTPS listener `https-prd-daytxt` | `main-gateway` in `envoy-gateway` | field manager `prd-daytxt` |
| Web server configuration | [`tools/daytxt-web/Caddyfile`](../../../tools/daytxt-web/Caddyfile) | the image |
| Security policy | [`x/daytxt-csp.ts`](../../../x/daytxt-csp.ts) | the image, and the development server |

Both states are secrets in the cluster's `terraform-state` namespace, beside the other sites'.

The listener is not in OpenTofu because the gateway is shared by every site and belongs to no state.
As an OpenTofu resource here it would be the whole gateway, and removing daytxt would remove
everyone's.

## Known risks

### The disk

On 24 December 2026 the host had 6.4 GB free of 141 GB. Kubernetes starts evicting pods when less than
5 GB is free, and that means every site on the machine, `www.operator.dog` included. Image clean-up is
effectively off (its threshold is 100%), and the registry has deletion turned off, so each release
stays on the disk about three times: in the registry, and in the node's store both packed and
unpacked. `sudo crictl rmi --prune` removes the images no container uses.

### The shared gateway

`main-gateway` was made with a plain `kubectl apply`. If someone applies that original file again,
listeners added since are dropped: ours and operator.dog's. `deploy status` shows whether ours is
there and `deploy listener` puts it back.

### The hostname

Browser storage belongs to the hostname. Moving the site to another name leaves every reader's notes
behind at the old one.

## Taking it down

There is no command for this. To take the site off the internet and keep everything else, delete the
`https-prd-daytxt` entry from the gateway on the host:

```sh
sudo kubectl --kubeconfig=/etc/rancher/k3s/k3s.yaml -n envoy-gateway edit gateway main-gateway
```

Deleting the namespace `prd-daytxt` by hand as well would leave OpenTofu's state describing things that
are gone; the next `deploy apply` makes them again.
