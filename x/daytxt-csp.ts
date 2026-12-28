// The Content-Security-Policy of the daytxt web app, for whatever serves it: the development server
// (`x/daytxt-web.ts`) and a packed release (`x/daytxt-release.ts`). `relaySources` is what follows
// `'self'` in `connect-src`: the transport relay's origins, each with a space before it, or nothing.
//
// Iroh spells its default relays with a final dot (`euc1-1.relay.n0.iroh.link.`); that is the
// identity spelling inside iroh (tickets, discovery records), and native nodes keep it. The web
// node dials the undotted spelling instead: transport to the same relay server is identical
// either way, but a dotted dial cannot be permitted in Firefox — its parser drops a dotted
// source, and its matcher does not match a dotted host against the undotted twin (measured:
// Chromium permits both spellings, Firefox only the undotted dial under an undotted source).
// So the web fixture's `relay_url` and this policy both use the undotted host.
export function webRelayUrl(relay: string): string {
  const url = new URL(relay);
  url.host = url.host.replace(/\.(?=:|$)/, "");
  return url.toString();
}

export function relaySources(relay?: string): string {
  if (!relay) return "";
  const { protocol, host } = new URL(webRelayUrl(relay));
  if (protocol === "https:") return ` https://${host} wss://${host}`;
  if (protocol === "http:") return ` http://${host} ws://${host}`;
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
