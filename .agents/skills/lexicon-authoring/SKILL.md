---
name: lexicon-authoring
description: Author big_cabinet_core datums (Lexicons) that stay forward/backward compatible — open unions and string vocabularies, the empty-member convention, Extra/UnknownMember carrying, member identities, and the declaration→publication→admission→codec test chain. Use when adding or changing a datum type, a union, or an enum in big_cabinet_core, or when a datum fails admission.
---

# Lexicon authoring for Cabinet datums

The rule that decides most of this: **carrying is not operating** (docs/wiki/docs.md
§Evolvability). A node that cannot interpret a value must still read, store, list and
round-trip it untouched. Refusal belongs at the operation that needs the interpretation,
never at decode, storage, or projection.

## Defaults

- **Objects are open.** `#[serde(flatten)] extra: crate::datum::Extra` on every datum and
  member. Never `#[serde(deny_unknown_fields)]` on a type that also flattens `Extra` — the
  macro refuses that combination because it would reject what it claims to preserve.
- **Field shapes are recursive.** Every field in a `#[macros::datum]` object or union must
  implement `DatumShape`, including nested metadata records, container elements, map keys
  and values. Apply the macro to owned nested records too: an outer
  `Extra` cannot preserve unknown members inside an undeclared inner record. Primitives,
  lossless JSON values, Cabinet wire leaves (including `jiff::Timestamp`, `ObjKey` and
  `automerge::ChangeHash`) and standard containers have built-in impls; containers require
  their contents to implement the same contract. A closed owned record
  needs `#[macros::datum(closed)]` and `#[serde(deny_unknown_fields)]`. Openness and the wire
  form always belong to the type's own declaration: a field takes no `#[datum]`, because a
  marker there would be a second, invisible declaration of a property the nested type owns.
  A foreign type that is not declared here must carry its own `DatumShape` impl (in the core
  for a shared wire leaf); `serde(with)` and `schemars(with)` alone never waive the bound.
- **Unions are open.** `#[macros::datum]` (not `closed`) on enums, with exactly one
  `#[datum(other)] Unknown(crate::datum::UnknownMember)` variant. The macro writes serde and
  the schema; do not derive `Serialize`/`Deserialize`/`JsonSchema` on an open union.
  Closed is the exception and needs a stated reason at the site (e.g. a vocabulary that is
  another system's closed enum, mirrored — not extended — here).
- **String vocabularies are open** when a peer may extend them: `#[macros::datum(open_string)]`
  with an `#[datum(other)] Unknown(String)`. Declare a closed vocabulary with
  `#[macros::datum(closed_string)]` (known-unit variants only, no fallback): it publishes the
  same list as `enum` and rejects an unknown string, so it is for values this node itself
  grants/interprets. Either form derives the spelling from the variant name; do not derive
  serde or `schemars` on it.
- **A member with nothing to say carries `empty: true`.** A Lexicon object states at least
  one property, so a property-less member cannot publish. Convention: an optional
  `empty: Option<bool>` field, emitted as `Some(true)` by the type's constructors and
  skipped when `None`. Do not invent a one-variant vocabulary or a dummy field to satisfy
  the object rule; future fields land beside `empty` without a new tag.
- **Members are identified by their datum id.** A union member payload declares
  `#[macros::datum(authority = "org.example.…")]` (the id is the authority joined to `name`,
  which defaults to the type name in lowerCamel; `authority` may be a `&str` const such as
  `Drawer::ID`); the union references it by that id. Adding a
  member is a new payload type under the same enclosing datum id — never a new datum tag
  for the enclosing datum.
- **Service-side closed mirrors are fine.** Operations need a closed vocabulary to switch
  on (`LayoutKind` beside the open `DrawerLayout`). Serde for the mirror spells the same
  wire form; conversion (`known()`) is the one place foreign values become `None`, and
  callers must handle `None` as "carried, not operated" — not as an error at read time.

## Storage follows the same rule

A projection must not reject what the datum carries. Store open datums verbatim
(serialized) rather than decomposed into columns with CHECK constraints on tags or
vocabularies; interpretation happens at read time. A SQL `CHECK (layout IN (...))` is a
closed union wearing a database costume.

## The test chain (all four, per datum)

1. **Declaration**: `Declaration::of::<T>()` succeeds (alignment gate).
2. **Publication**: the type appears in `Universe::collect([...])` beside the datums that
   reference it; union members are declared too — admission requires their lexicons
   carried. The crate's `contract` test then writes the type's Lexicon to `src/<crate>/schemas/`
   ([wire contracts](../../../src/xtask/README.md#wire-contracts)).
3. **Admission**: `Bundle::validate_lexicon(id, file, &carried_others)` succeeds for every
   published lexicon, with all others carried (this is what service boot does).
4. **Codec round-trip**: an unknown member / unknown field / unknown vocabulary value
   decodes, re-encodes byte-identically, and the operating seam reports it as unknown.
   Also: the known values still decode to the known variants.

A datum that only passes (1)–(2) is not done: the failures this chain exists to catch
(union supplements, member/hoist disagreement, discriminant-blind authoring) all live in
(3)–(4).

## Known machinery seams (already fixed; do not re-derive)

- Union supplements are admitted in `datum/input.rs`: branches match by `$type` `const`,
  the fallback branch (discriminant `not`) carries nothing, and a string vocabulary's
  `enum`/`const` must restate the primary's exactly.
- A union member's own declaration and the copy hoisted into a referencing datum's `$defs`
  differ by the datum document frame (`$schema`, `title`); `Universe::collect` screens
  hoists against datums by name with the frame stripped.
- `authoring_matches` short-circuits a union branch whose `$type` `const` does not match
  the value's discriminant; without it every member is walked and "another member rejects
  it" reads as ambiguity.
