# The keyring: realm keys, recovery, and hosts we don't trust

Status: draft design (nodules lane, 2026-12-02). Owner: nodules. Builds on ADR 072 (secrets on consumer devices; its
recovery keyring, decision 5), ADR 067 (an identity per drawer), ADR 073 draft (realm proxy groups as Keyline Stewards).
Nothing here is built. Open questions at the end.

## 1. What the keyring is for

ADR 073 makes each person's identity in a realm a **realm proxy group**: a Keyline Steward whose key is *kept* and
signs device additions and admin acts, while devices are Edit members and act alone up to Edit. So per realm a person
holds one long-lived secret, the realm proxy group key, plus one key-encryption key (KEK) for that realm's local
secrets. Device keys never leave their device and are never in the keyring.

The keyring holds those per-realm secrets so that:

1. a new device can be admitted to a realm without another device being online (it fetches the realm key);
2. a person who loses every device can recover every realm from one thing they keep outside the app;
3. a web node, which keeps no secrets at rest, can perform an admin act by unlocking one realm key for that act;
4. all of the above works against a host that is hostile ("can be hosted by your local authoritarian government"):
   the host stores ciphertext and learns as little as possible.

It must be local-first: it works offline, merges under network splits, and works with no relay at all. A relay is a
paid service relationship that makes it more convenient, never a requirement.

## 2. Shape

- **The keyring is a drawer of its own**, one per person, owned docs only (ADR 073 §9: nothing can be supplied in from
  outside). Each realm is one **entry doc**: the realm proxy group's private key, the realm's KEK, the realm's drawer
  pointers (descriptor ids, anchors), and a label. Entries are written when a realm is created and on rotation.
- **Two layers of encryption.**
  - Keyline/CGKA: the keyring drawer's readers are the person's **keyring devices** and the **recovery principal**.
  - Envelope: each entry's secrets are additionally sealed under a per-entry key, wrapped by the recovery principal's
    key and by each keyring device's key. A reader that is compromised mid-session gets only the entries it unwrapped;
    the envelope is also what a web node unwraps for one act and discards.
- **Keyring devices are not realm devices.** A device that may read the keyring gets a dedicated keyring key. Realm
  device keys are per realm (ADR 067); if they were keyring readers, the keyring's closure would list every realm's
  device keys together and link the person's realms at whoever hosts the keyring. The keyring's closure names only
  keyring keys and the recovery principal.
- **To a host, the keyring is one more drawer** of owned docs under sponsorship: no type marker, no distinctive ids,
  sizes padded to buckets (ADR 072 question 9). The host sees that some drawer has a few readers and some docs.

## 3. The recovery principal (ADR 072 §5, ADR 006)

A separate individual created outside the app, holding Read on the keyring (not Admin on anything else), never
authoring content, used only in a throwaway recovery boot. Its secret is what the person keeps:

| Form | For | What the person keeps |
|---|---|---|
| **Recovery key** (default) | everyone | the recovery principal's private key plus a pointer to the keyring drawer, as one string or QR, stored in a password manager or on paper |
| Passkey / hardware token | people who have one | the principal is bound to the authenticator (WebAuthn PRF or a hardware key) |
| Password (optional, section 5) | people who will only remember a password | a password; the host helps, under the limits below |

**Recovery with the recovery key, against a hostile host:** restore the recovery principal from the key, sign a request
with it, the host serves the keyring drawer's ciphertext (it only needs to know the principal is a reader, which the
graph says), decrypt locally, boot a throwaway recovery hive, admit a new device into each realm with that realm's group
key, write the new device into the keyring, return the principal to dormant. The host never holds a secret and has no
special power; it is an ordinary relay for an ordinary drawer.

## 4. Everyday flows

- **New device, another device online:** the existing device admits it into the realms it chooses (signing with the
  realm key from the keyring) and into the keyring if it should be a keyring device. No recovery key involved.
- **New device, no other device online:** it holds only what the person gives it (the recovery key, or a password
  login): same as recovery, scoped to the realms chosen.
- **Offline device addition:** a device admits a new device alone, riding itself at Edit (provisional, ADR 073 §7);
  when the keyring is reachable, the realm key re-signs and flattens it (healing).
- **Realm minted offline:** the new realm key lives on the device until the keyring entry syncs; a local-first keyring
  replicates the entry to the person's other devices directly, so the realm survives that device.
- **Web node admin act:** fetch the realm's entry ciphertext, unwrap with the user's unlock (recovery key, passkey, or a
  session-scoped key held by an online device), sign, drop the key. The browser's own at-rest secrets use a
  non-extractable WebCrypto KEK (C52).
- **Lost device:** the realm groups revoke it (one certificate each, ADR 073 Q15; CGKA removes per doc); the keyring
  revokes its keyring key if it had one (the keyring's CGKA rotates); nothing else changes.
- **Compromised keyring:** every realm group key is exposed. Rotate every realm proxy group (new keys; others re-admit
  the new groups; owner seats cannot move, ADR 073 §10) and re-key the keyring under a new recovery principal.

## 5. The password path (optional)

The goal: a normal user signs in with a password, as with AT Proto or Matrix, without the host being able to read or
brute-force their keys.

- **OPAQUE** (an augmented PAKE, RFC 9807) lets the client derive a strong key from the password through an exchange
  with the host, without the host ever seeing the password or a hash it can test offline *as long as the host's OPRF
  key is secret*. The derived key wraps the recovery principal's key; the wrapped blob lives with the host.
- **The limit, stated plainly:** against a *hostile* host, OPAQUE alone is not enough. The host holds the OPRF key and
  the wrapped blob, so it can run the OPRF itself and test passwords offline. The password then protects only as much as
  its entropy. Ways to keep password login safe against hostile hosts:
  - **threshold OPRF across independent hosts** (two of three providers must cooperate per guess, and each rate-limits),
    the decentralised form of Signal's PIN-protected storage;
  - **hardware-enforced rate limiting** at the host (secure enclaves, as Signal's SVR and WhatsApp's HSM backups), which
    needs a host we trust to run the hardware honestly, so it is not for hostile hosts;
  - **no password path**: the recovery key or a passkey.
- Default for hostile-host deployments: recovery key or passkey. Password login is offered where the person picks a
  provider they trust, or with threshold OPRF across providers.

## 6. Writes, splits, offline

- Entries are keyed by realm id; a realm's entry is written by the device that minted or rotated the realm. Concurrent
  writes to one entry are a rotation race: the newer realm key wins by rotation order recorded in the entry, and the
  loser is reported (two devices rotating the same realm at once is a conflict to surface, not silently resolve).
- The keyring is a normal CRDT drawer: offline writes merge on reconnect; CGKA handles reader changes.
- Staleness: a recovery that finds a realm key already rotated elsewhere uses the newest entry; a realm whose entry
  never synced before its only device died is lost (stated in the UI at realm creation: "back up now").

## 7. Relation to `secret_utils_rs` (ADR 072 "the split")

`secret_utils_rs` provides the generic layer: the KEK provider trait with a backend per platform (browser:
non-extractable WebCrypto; Apple: Secure Enclave; Android: Keystore; Windows: CNG/TPM; Linux: TPM or keyring),
envelope helpers with versioned wrap/unwrap and KEK rotation, zeroizing secret types, process hardening, and the
Ed25519 signer seam. The keyring is built on it; it adds the drawer, the recovery principal and the flows above.

## 8. Open questions

1. Who may write the keyring: any keyring device, or only the device that minted the realm?
2. Size padding buckets, and whether the number of entries leaks through sync timing.
3. Threshold OPRF: which providers, and is it worth building before there are two independent relay operators?
4. Passkey binding through WebAuthn PRF: browser coverage (ADR 072's "to verify").
5. Rotation order in an entry: a counter signed by the realm key, or the realm's own Keyline rotation record?
6. Does the keyring drawer itself need a realm (its own identity), or is the recovery principal its identity?
