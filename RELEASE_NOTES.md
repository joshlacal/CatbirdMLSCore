# CatbirdMLSCore release notes

## v1.5.48 — Workstream D: `0xFF02` Leaf Floor, v6 MLS-Bound AAD & Explicit Hard Shred (2026-12-15)

`v1.5.48` (`checksum: 36492e8a88a1a55c7aa52722a43a87bba7a44986fc80da1f2620c52eb7f721ba`) ships the Workstream D native framework (`#96`), built from `catbird-mls` `5818029b9b56`, `labyrinth` `0fd437c1df0b`, `Petrel` `5e67a9da` (`3.3.0`), and `PetrelCatbird` `619743d7`:

- **`0xFF02` MLS leaf capability floor:** Advertises and enforces `PartridgeEpochFloorExt` (`0xFF02`) on Partridge-enabled MLS leaves so peers reject directory epoch rollbacks against the MLS ratchet tree.
- **v6 MLS-bound archive AAD & GGM `VaultKeyTable`:** Binds MLS group, epoch, and message coordinates directly into `AES-256-DNDK-GCM` v6 archive AAD (`verifyLoadedMessageMlsBinding`) and supports explicit per-message Hard Shred (`PartridgeHardShredReport`).

## v1.5.47 — Workstream C: MLS Resilience & Sequencer Migration (2026-12-15)

`v1.5.47` (`#95`, `catbird-mls` `17f7f9f5`, `labyrinth` `d9ca1312`, `PetrelCatbird` `51143a73`) lands Workstream C live-delivery and archive resilience:

- **Admin-signed `generation+1` sequencer migration (P2-5a):** Supports `ResetSequencerMigration`, deterministic sequencer precedence resolution, and `SequencerEquivocationAlert` surfacing.
- **Control-seq archive markers (P2-6):** Archives encrypted control-sequence markers and surfaces `missingReceiptSeqs` in `HistoryPage` for gap-free `I13` sequence accounting.
- **P0/P1 client resilience:** Hardens NSE inline-commit deferral, 1:1 coordinator pinning, zero-leaf reset recovery, and send-journal hygiene.

## v1.5.46 — Partridge Cutover, 5-Plane Decoupling & Stateless QR Handoff (2026-12-14)

`v1.5.46` (`#94`, `catbird-mls` `1e20815e`, `labyrinth` `156e1a4d`) completes the clean-slate Partridge wire/lexicon cutover and 5-plane `mls-ds` decoupling (`CB-44`–`CB-48`):

- **`blue.catbird.partridge.*` namespace & decoupled planes:** Added owner-authority conversation shards (`#atproto_spaces` / `catbird-space-read-cap+jwt`), separate `#labyrinth_witness` and `#labyrinth_recovery` endpoints, and offline `SequencerReceiptKeyBinding` verification. See [Space availability](docs/labyrinth-space-availability.md) for the verified home-service fallback.
- **Dual-proof recovery, `DeviceAdded` push routing & P2 QR rendezvous:** Anchors `recoveryChainProof` against a local pin or trusted MLS leaf, routes `DeviceAdded` push wakes and S4 security events, and adds `MLSQrRendezvousClient` for post-OAuth stateless QR Partridge device handoff.

## v1.5.45 — `CircleOwnerState` CRDTs, `CatbirdNetGuard`, Quoted Replies & `ReplayDetected` Retry (2026-12-13)

`v1.5.45` (`catbird-mls` `24e07b60`, `labyrinth` `16860d4f`, `Petrel` `3.3.0` `5e67a9da` `#92`) consolidates transport and Circles hardening:

- **Version-primary `CircleOwnerState` CRDTs & device retirement:** Picks up associative `(birth_ver, tombstone_rank, val)` `CircleOwnerState` semilattice merges and `retireCurrentDevice` / `joinAdd` tightening.
- **Transport & model enhancements:** Extracts `CatbirdNetGuard` (`#89`), retries idempotent `GET` requests once with fresh `getServiceAuth` on HTTP 401 `ReplayDetected` (`#88`), adds `MLSReplyReference` quoted replies to `MLSMessagePayload` (`#90`), and gates FFI releases on full Swift tests plus nightly local-FFI CI (`#91`).

## v1.5.42

Apps can call `pendingGroupCreations()` to list group creations the client has journaled across a restart. When the delivery service rate-limits creation, the native client records the retry delay. Read the pending status before retrying a conversation. The release pairs the generated Swift API with the matching seven-target Apple binary. [Release files](https://github.com/joshlacal/CatbirdMLSCore/releases/tag/v1.5.42)

## v1.5.29 — Encrypted Group Invite Links & Post-Quantum MLS 0x0010 (2026-12-03)

`v1.5.29` ships the Catbird 1.0 Apple XCFramework and UniFFI bindings across iOS, iPadOS (device + simulator), macOS, and Mac Catalyst:

- **Encrypted group invite links & join requests (`#42`):** Exposes `createInviteLink`, `listInviteLinks`, `previewInviteLink`, `redeemInviteLink`, `revokeInviteLink`, `resolveJoinRequest`, `withdrawJoinRequest`, `listJoinRequests`, `listOwnJoinRequests`, and `parseInviteLinkUrl`, keeping the 32-byte invite secret confined to the URL fragment and OwnerMailbox Space.
- **Named-account logout SDK alignment (`#41`):** Aligns `Petrel` (`4d1ab9a1`) and `PetrelCatbird` (`5280de9b`) pins so account sign-out scopes push unregistration and local key cleanup strictly to the targeted DID.
- **OpenMLS `0.10.0-rc.1` (`0x0010`) & 4-shard Apple FFI matrix (`#40`, `v1.5.28`):** Uses hybrid post-quantum ciphersuite `MLS_128_MLKEM768X25519_AES128GCM_SHA256_Ed25519` (`0x0010`) and builds/verifies all Apple slices reproducibly across a 4-shard macOS Actions matrix with schema-2 `spaces-apple-artifact-manifest.json` provenance verification.
- **Labyrinth Space backup & guided recovery (`#39`):** Integrates `I13` receipt-bound AT Protocol Space message archives, 40-character `GF(32)` recovery codes, Passkey PRF wrapping, and 6-digit `CPace + ML-KEM-768` device pairing.

## MLS Chat v2 device lifecycle release

This release pairs the Swift API with the native MLS library used by device admission, durable leave, and canonical message synchronization. It fixes the missing recovery, leave-presentation, availability, and canonical-event APIs seen when the app resolved Core v1.5.17. Consumers must use the released Package.swift revision as a unit; mixing generated Swift with an earlier native archive is unsupported.
