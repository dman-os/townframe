// The Content-Security-Policy of the daytxt web app, for whatever serves it: the development server
// (`x/daytxt-web.ts`) and a packed release (`x/daytxt-release.ts`). `relaySources` is what follows
// `'self'` in `connect-src`: the transport relay's origins, each with a space before it, or nothing.
//
// A host may end in a dot, as Iroh spells its own relays, and a node dials that spelling: the
// undotted host does not reach Iroh's relays, dot or no dot in the policy. So when the relay's host
// ends in a dot the policy names it both ways. A browser that accepts the dotted source (the CSP
// grammar allows the final dot, and host matching is exact) matches the dotted dial; Firefox drops
// a dotted source entirely, and its undotted twin is what remains to permit the connection. A
// wildcard (`https://*`) would also match, but would let the worker contact every HTTPS origin,
// not only this relay. An undotted relay needs only its own spelling.
export function relaySources(relay?: string): string {
  if (!relay) return "";
  const { protocol, host: spelled } = new URL(relay);
  const plain = spelled.replace(/\.(?=:|$)/, "");
  const hosts = plain === spelled ? [spelled] : [spelled, plain];
  if (protocol === "https:") {
    return hosts.map((host) => ` https://${host} wss://${host}`).join("");
  }
  if (protocol === "http:") {
    return hosts.map((host) => ` http://${host} ws://${host}`).join("");
  }
  throw new Error("Expected an HTTP or HTTPS Iroh relay");
}

// Backstop for the guest surface vocabulary (`clay_surface` value policy): if a URL-bearing value
// ever slips past validation, the browser still refuses to fetch or run it. `img-src` also governs
// CSS `url()` images, so a `style:` value that reached the DOM fetches nothing foreign.
// `'wasm-unsafe-eval'` is what `WebAssembly.compile` of the host and every guest component needs.
// `style-src-attr 'unsafe-inline'` is for the Dioxus interpreter writing per-property styles.
// `form-action` and `base-uri` do not fall back to `default-src`, so they are set explicitly.
// `connect-src` admits `'self'`, the transport relay so the node worker can sync across browser
// origins, and GitHub's API for the bundled forge service's browser `#net` requests (each is still
// admitted only by an explicit `#net` grant on the node). Every other origin remains blocked.
export function contentSecurityPolicy(relaySources: string): string {
  return [
    "default-src 'none'",
    "script-src 'self' 'wasm-unsafe-eval'",
    `connect-src 'self'${relaySources} https://api.github.com`,
    "img-src 'self' blob: data:",
    "font-src 'self'",
    "style-src 'self'",
    "style-src-elem 'self'",
    "style-src-attr 'unsafe-inline'",
    "form-action 'none'",
    "base-uri 'none'",
    "object-src 'none'",
    "frame-src 'none'",
    "frame-ancestors 'none'",
    "worker-src 'self' blob:",
    "manifest-src 'self'",
  ].join("; ");
}
