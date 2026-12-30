# Cabinet

Cabinet lets applications store documents, organize them in drawers and use delegated authority. Start with
[Drawers as Doc Collections](../../docs/fdrs/2026-09-23-drawers-as-document-collections.md) for the user model,
[`big_cabinet_core`](../big_cabinet_core/public.md) for the contracts and [the crate root](lib.rs) for the services.

## Rules for application protocols

Use these to review new and changed contracts. They are design constraints, not a claim that every current method
already follows them.

- **Give each thing one name.** A drawer is addressed by its drawer ID. A document keeps its document ID in every
  drawer. The node finds the metadata it needs. Applications never supply a descriptor, reconstruct a group or
  interpret a realm, proxy or certificate. This applies to errors, examples and generated contracts too.
- **Separate inclusion, membership and authority.** A roster says what belongs in a drawer. Membership says who
  participates. Neither alone answers whether this caller can edit this document. A grant need not list a document;
  a listed document may be inaccessible. Having access does not mean the bytes have arrived.
- **Distinguish what a path contributes from what the caller can do.** If Garden supplies a photo at Read and
  Family supplies it at Edit, opening it in Garden does not erase the independent Edit path. Nor may a guest scoped
  to Garden borrow Family's grant. Respect the acting principal and the caller's scope. Never silently switch either.
  Explain effective actions using the same rules that enforce them, without revealing paths the caller cannot see.
- **Keep identity separate from membership.** A member need not disclose an identity. An identity can have several
  profiles, or none. A profile is not a source of authority. The drawer service should not need to understand a DID
  method or profile format to admit a member.
- **Publish only what the caller selected.** Joining, founding and inviting do not imply consent to publish a name,
  a profile or the drawer's title. Missing evidence is not invalid evidence, and neither is a refusal of access.
- **Expose operations, not recipes for driving the backend.** Bind the caller's authority to the invocation, not a
  second credential in the business payload. `readDatums` and `writeDatums` expect a live scoped docs grant as
  `Authorization.authority` in the envelope and a live signer for its subject. A dispatch grant selects operations,
  not documents. A trusted service signing for another subject uses `DocsRepo::write_on_behalf`, never a wire flag.
  Let applications compose primitives without learning the storage layout, reproducing authorization checks or
  choosing a sync peer.
- **State exactly what changed.** Removing a listing is not revoking access. Withdrawing one grant does not remove
  independent grants or recall old copies. A receipt for a local commit is not evidence of remote delivery.

## Writes and observation

A command changes authoritative state. An observation worker reacts to it, whether the change came from that command,
a different application, replication or replay after a crash. A notification is a reason to look, not proof of what
changed. Read the source at a known revision, commit the projection and its progress together (or persist progress
last with idempotent replay), then wake observers. Never publish a cursor ahead of its effects.

Do not run a projection's `catch_up()` loop in a request. Concurrent callers duplicate work and can chase a moving
head forever. Return a local receipt. Where the contract requires read-your-write, subscribe before checking the
projection and wait for coverage of **that receipt**, including a later revision that already contains it. This says
nothing about remote delivery. Recheck authorization at the operation, not from a possibly stale navigation index.

See the [protocol replacement plan](../../docs/superpowers/plans/2026-12-30-cabinet-protocol.md) for the method-by-method cut
and the [roster migration plan](../../docs/superpowers/plans/2026-12-30-automerge-rosters.md) for the concurrency
case that rules out using authority changes as editorial history.

A useful review test: if the roster representation, authority backend or identity resolver changed, which application
requests would have to change, and why?
