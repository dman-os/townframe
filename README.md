# > *townframe*

Experimental.

Application runtime that is trying to do a little bit of everything. Behold the keywords:
- Local-first and p2p data plane
  - Document base design using CRDTs for concururent and offline writes through [Automerge](https://github.com/automerge/automerge)
  - E2ee encryption and local-first access control using [Keyhive](https://github.com/inkandswitch/keyhive)
  - Local-first as in optional store and forward relays that help with offline peer issues
  - Document data is schema controlled using ATProto Lexicons
- Portable nodes and networking
  - P2p netowrking through [iroh](https://iroh.computer)
  - Nodes run in the browser and on native platforms
- Sandboxed and object capablity permissioned guest code
  - WASM and WASI for sandboxed execution and platforming
  - All host and guest resource access is fine-grain controlled
  - Guests to guest RPC through XRPC methods.
    - A lot of guest to host functionality is also through XRPC.
- Malleable DOM guest apps
  - WASM sandboxed, isolated, web-component*ish* guests
  - Capability controlled access to web features
    - Access to `fetch` is permissioned per `host:port` for example
  - Minmial adoption of web features
    - For native builds, supports running on top of lightweight HTML renderer Blitz
- Easily share and collaborate on apps
  - Apps and content are stored and distributed through the same data plane
- Hetrogenous guest types
  - Malleable DOM apps (called micros) target a different APIs vs node only guests (called nodules)
  - Node is separate from persentation DOM layer and can be run in separate processes
  - Nodule methods can be invoked from CLI

What's next (short term as of 2026-12-28):
- Prove out stack on different scales and types of apps beyond personal knowledge base
- Even more malleablity
  - How to make guest apps malleable by default without "fork and edit source"
  - How to make guest apps transient
  - How to make most host functionality implemented as a guest
- Flexible, local-first identity
- Prove out Signal grade privacy against the store and forward relays
  - Multiple identites
  - Multiple relays
- More guest types
  - Simple, non-DOM presentation guests
- Good UX around permissions
