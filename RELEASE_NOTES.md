# CatbirdMLSCore release notes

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

Existing direct conversations can be adopted on a device that needs admission. Pending invitations require an explicit decision. Leaving a conversation retains readable local history and exposes pending, removed, and closed states consistently. Welcome processing and its acknowledgement are durable across interruption. Canonical stream events use the same Rust projection as synchronization, and fresh inventory requests share bounded retry handling.

### Release archive verification

The [immutable release build](https://github.com/joshlacal/CatbirdMLSCore/actions/runs/34004430583) passed the native build for all seven Apple target architectures, verified the four XCFramework variants and paired headers, and confirmed that generated Swift exactly matches the committed binding. The published SDK passed 16 tests, and Core built successfully against the newly built binary. The archive records all five source revisions, transitive Swift package revisions, and file checksums.

### Verification carried forward from the source-identical integration

- Core:279 selected tests passed, with the full package and test target compiled.
- iOS:38 selected app tests passed; simulator and generic-device builds passed.
- Live multi-device checks covered direct-conversation adoption, invitation acceptance, account-wide leave, restart, and ordered delivery through subscription rotation.

These counts refer to the selected suites. Four unfiltered Core test failures were reproduced on the preceding baseline. A fresh device cannot recover historical plaintext automatically. A leafless group may need another active member to establish current account membership before an interrupted leave can finish safely.
