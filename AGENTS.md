# AGENTS.md (`CatbirdMLSCore`)

Canonical instructions for coding agents working in `CatbirdMLSCore` (`CLAUDE.md` imports this file). Global operating rules: `~/Developer/AGENTS.md`.

## Overview

`CatbirdMLSCore` is the thin Swift host layer over the Rust `catbird-mls` SDK (UniFFI `CatbirdMlsClient`, hybrid OpenMLS suite `0x0010` `MLKEM768X25519`), shared by the Catbird app and its Notification Service Extension (NSE). Rust owns MLS/OpenMLS state, the SQLCipher database, sync, Circles crypto, the 5-plane decoupled Partridge (`labyrinth` crate, `blue.catbird.partridge.*`, `CB-44`–`CB-48`) archive, and push decryption. This package supplies only what needs Apple APIs: Keychain, App Group paths and file protection, the Petrel-backed HTTP transport, `CatbirdNetGuard` SSRF/DNS/redirect hardening, stateless QR Partridge handoff (`MLSQrRendezvousClient`), NSE entry points, and Darwin notifications. There is no GRDB, no Swift MLS state, and no Swift-side database schema.

## Native Framework & Swift Dependencies

- Read [Package.swift](Package.swift) and [Package.resolved](Package.resolved) for remote `Petrel` and `PetrelCatbird` revisions and the `CatbirdMLSFFI` archive URL and checksum.
- [Scripts/ffi-release-inputs.json](Scripts/ffi-release-inputs.json) records the native framework tag, source commits, and SHA-256 digests for the archive and generated Swift interface. `Petrel`'s Swift revision may differ from its Rust counterpart; `PetrelCatbird`'s Swift and Rust revisions **must match** (release preflight refuses a split pair).
- For a remote build, unset `CATBIRD_MLS_FFI_PATH` and set `CATBIRD_MLS_LOCAL_INTEGRATION=0` (an explicit `CATBIRD_MLS_FFI_PATH` takes priority even when local integration is disabled). In a materialized checkout, `Package.swift` verifies the generated Swift interface, [selected inputs](DevelopmentIntegration/spaces-selected-inputs.json), and [Apple artifact manifest](DevelopmentIntegration/spaces-apple-artifact-manifest.json).

## Build, Test & Lint Commands

Export `CTL_AGENT` with your registered agent name and run heavy Xcode/Swift commands inside `~/.cargo/bin/ctl run --slot xcode -- <cmd>`:

```bash
# Build/test against exact sibling checkouts (verifies graph + framework manifest, writes provenance)
~/.cargo/bin/ctl run --slot xcode -- \
  DevelopmentIntegration/run-local.sh swift test --scratch-path .build-local-integration

~/.cargo/bin/ctl run --slot xcode -- \
  DevelopmentIntegration/run-local.sh swift test --scratch-path .build-local-integration --filter AppGroupAndKeychainInvariantsTests

# Build against the remote native archive and SDK revisions in Package.swift
unset CATBIRD_MLS_FFI_PATH
CATBIRD_MLS_LOCAL_INTEGRATION=0 ~/.cargo/bin/ctl run --slot xcode -- swift build

# Rebuild local 7-target Apple XCFramework + UniFFI Swift bindings from sibling Rust checkouts
CMAKE_POLICY_VERSION_MINIMUM=3.5 ~/.cargo/bin/ctl run --slot xcode -- ./Scripts/rebuild-ffi.sh

# FFI and manifest tooling unit tests
python3 -m unittest discover -s Scripts/tests -v
python3 -m unittest discover -s DevelopmentIntegration/tests -v

# Local lint/format hooks (manual invocation required under jj)
lefthook run pre-commit && lefthook run pre-push
```

Never boot or touch the `iPhone 18 Pro Max` simulator (`51D953A5-461C-42C0-A947-C13930EE1BE2`); use `iPhone 17 Pro` or an owned lane simulator.

## Module Structure

- `Sources/CatbirdMLS/CatbirdMLS.swift` — single generated UniFFI Swift interface (`Scripts/rebuild-ffi.sh`). Never edit by hand.
- `Sources/CatbirdMLSFFI.xcframework` — locally built native framework (gitignored); `labyrinth-space-protocol.json` gates selection.
- `Sources/CatbirdNetGuard/` — standalone `NetGuardAddressPolicy`, `NetGuardBoundedSession`, `NetGuardDNSResolver`, and `NetGuardSessionDelegate` target (`#89`) enforcing public-address validation, redirect blocking, and bounded transfers.
- `Sources/CatbirdMLSCore/Client/` — `MLSAppGroupStorage` (paths, DID hashing, file protection, required `blue.catbird.partridge.*` scopes), `MLSPushExtensionProcessor` (NSE entry point), `MLSClientCoordinator` (`@MainActor @Observable` coordinator wrapping one `CatbirdMlsClient`), `MLSRealtimeStreamController`, `MLSBackgroundAssertion`, `MLSBackupFlushFailureLog`, `MLSConversationMemberCache`.
- `Sources/CatbirdMLSCore/KeyStore/KeychainPlatformKeyStore.swift` — `PlatformKeyStore` + `PushKeystore`.
- `Sources/CatbirdMLSCore/Transport/PetrelPlatformTransport.swift` — `PlatformTransport` + `PushFetchTransport`. Sends `blue.catbird.chat.*` straight to the home `mls-ds` with a `getServiceAuth` token (never through Nest), retries idempotent `GET` requests once with a fresh `getServiceAuth` token on HTTP 401 `ReplayDetected` (`#88`), forwards `Atproto-Space-Mac`, `Atproto-Space-Credential`, and `catbird-space-read-cap+jwt` headers verbatim to PDSes / `#atproto_spaces`, routes `#labyrinth_witness` and `#labyrinth_recovery` XRPCs, and blocks redirects.
- `Sources/CatbirdMLSCore/Service/` — `MLSOutboundHTTPValidator`, `MLSPublicAddressPolicy`, `MLSWebSocketAddressGuard`, `MLSPublicPDSReader`, `MLSChatCapabilityResolver`, `MLSQrRendezvousClient` (`#94` P2 stateless QR Partridge handoff), `BlobCrypto`, `CircleCrypto`.
- `Sources/CatbirdMLSCore/Models/`, `Extensions/` — `MLSMessagePayload`, `MLSReplyReference` (`#90`), `MLSMessageReaction`, `MLSPresentationTypes`, `LabyrinthErasureCapability`, hex helpers.
- `DevelopmentIntegration/` — sibling-integration wrapper and Space artifact manifests (receipts).

## Shared App & NSE Database Invariants

- **One file per account:** `MLSAppGroupStorage.databaseURL` is `<container of group.blue.catbird.shared>/catbird-mls/<accountDidHash>.db` (`I8`, hash of canonicalized DID). Raw DIDs never appear in paths or Keychain keys. `prepareStorageRoot` wipes pre-cutover `.sqlite`, `.lease`, and `accounts.json` files and applies excluded-from-backup + complete-until-first-auth protection.
- **Two-process SQLCipher coordination:** Both `MLSClientCoordinator` and `MLSPushExtensionProcessor.process`/`processAsync` (Rust `processPushNotification`) open the same file. `MlsAccountDb::write_tx` checks `PRAGMA data_version` inside `BEGIN IMMEDIATE` and reloads cached groups when the sibling process committed (`I7`). Under Workstream C (`#95`), NSE inline commit handling defers safely on gaps or unverified sequences.
- **Format gate:** Non-empty databases missing the current storage-format row throw `MlsError.LocalStateFormatUnsupported(message:)` immediately; there is no local format migration (wipe MLS storage and re-enroll).
- **Darwin wakeups:** After a receipt-verified decrypt (not fallback, unsequenced inline preview, or cache hit), the NSE posts `blue.catbird.mls.nseDidCommit`. The coordinator increments `darwinWakeupCount`, calls `handleDarwinPushWakeup()`, bumps `changeRevision`, and fires `onChangeCallback` (`I11`).
- **No OAuth in the NSE:** Uses only cached chat DPoP/service-auth tokens (`loadCachedChatDpopToken`), falling back to `"New encrypted message"` within 2 s (`I10`). Inline ciphertext caps at 2,200 bytes (`I12`); unsequenced previews (`receiptVerified == false`) roll back their write transaction and must be labeled unconfirmed.
- **Backgrounding & lifecycle:** `prepareForBackground()` suspends admissions, runs `PRAGMA wal_checkpoint(PASSIVE)`, and closes the connection (`I9`, preventing `0xdead10cc`); `resumeFromBackground()` reopens. Plain account sign-out preserves local chat identity; `retireCurrentDevice()` revokes and wipes.
- **Creation recovery, Keychain & Device IDs:** `pendingGroupCreations`, `pendingGroupCreationStatus`, `retryPendingGroupCreation`, and `cancelPendingGroupCreation` run off-main via `runOffMain`. `KeychainPlatformKeyStore` (`blue.catbird.mls.clean-slate`) uses `kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly` keyed by `sha256(normalized_did)`. Device IDs must be canonical UUIDv4.

## Spaces Eligibility, Scopes & Outbound Request Rules

- **Scopes:** `MLSAppGroupStorage.requiredSpacesScopes` in [MLSClientCoordinator.swift](Sources/CatbirdMLSCore/Client/MLSClientCoordinator.swift) defines the required `atproto`, blob, mailbox-key, `action=create` `blue.catbird.chat.{device,deviceRevocation}`, and explicit `blue.catbird.partridge.*` Space grants (including `blue.catbird.partridge.inviteLinkSecret`). Keep synchronized across `catbird-mls` (`REQUIRED_LABYRINTH_OAUTH_SCOPES`), Nest, Android, and Catmos. Retired `blue.catbird.labyrinth.*` or default-action Space grants yield `.missingOAuthScopes` and upgrade via Nest `/auth/upgrade`.
- **Outbound validator (`MLSOutboundHTTPValidator` + `CatbirdNetGuard`):** Allows XRPCs under `blue.catbird.{chat,mlsChat,mls,partridge,push}.` and `com.atproto.space.`, plus `com.atproto.identity.resolveDid` (own PDS), `com.atproto.sync.getRecord`, and `com.atproto.repo.{uploadBlob,putRecord,getRecord,listRecords,deleteRecord}` (`deleteRecord` restricted to `blue.catbird.partridge.mailboxKeys` `self` or 12-digit epoch purges with non-empty `swapRecord` on own PDS). DID-derived endpoints must be public HTTPS on port 443 (loopback requires explicit `MLSAddressPolicyExemption` in tests).

## FFI Workflow & Deterministic Coverage (`catbird-sim`)

1. Commit or checkpoint Rust changes in `../catbird-mls`, `../catbird-atproto`, or `../labyrinth` first (receipts reject dirty working copies).
2. Run `CMAKE_POLICY_VERSION_MINIMUM=3.5 ~/.cargo/bin/ctl run --slot xcode -- ./Scripts/rebuild-ffi.sh` (`CATBIRD_MLS_FEATURES=labyrinth` required; previous framework archived under `_trash/ffi-rebuild/<UTC>/`).
3. Regenerate and verify `DevelopmentIntegration/spaces-apple-artifact-manifest.json` ([DevelopmentIntegration/README.md](DevelopmentIntegration/README.md)).
4. Test via `DevelopmentIntegration/run-local.sh` inside `ctl run --slot xcode`. Publishing a new immutable FFI release requires a full `Scripts/local-ffi-release.sh` run (Swift tests included) and Josh's approval. `Scripts/publish-local-ffi.py` checks and publishes that candidate from the Mac; GitHub Actions is turned off.

Cross-process App+NSE contention, S2S federation, and `TornWriteVfs` mid-WAL power-loss tests run in `../catbird-sim`:
```bash
cargo run --offline --release --bin catbird-sim -- batch --start <N> --count <C> --full-stack [--steps <M>]
cargo run --offline --release --bin catbird-sim -- replay --seed <N> --full-stack [--steps <M>] [--shrink] [--traces]
```

## Coding Style, Testing, Commits & Security

- **Toolchain & style:** Xcode 27 / Swift 6.4 for pinned dependencies (`Package.swift` uses Swift tools 6.0, Swift 5 mode on generated UniFFI target; deployment targets iOS 18 / macOS 15). 2-space indentation; explicit `private`/`fileprivate` and `final`; keep `.swiftlint-baseline.json` and `.swiftformat` clean.
- **Tests:** Add suites in `Tests/CatbirdMLSCoreTests/` or `Tests/CatbirdNetGuardTests/` (`AppGroupAndKeychainInvariantsTests`, `PushExtensionIntegrationTests`, `PartridgeHardeningAndQRTests`, `MLSLabyrinthOutboxAndRestoreE2ETests`, `PetrelPlatformTransportBoundAccountTests`, `MLSConcurrencyFaultLineTests`, `MLSMessagePayloadTests`, `CircleCryptoTests`, `CatbirdNetGuard*Tests`) using `NativeArchiveMockNetwork` and UUIDv4 device IDs.
- **Commits & Red holds:** Concise imperative subjects; list exact `catbird-mls`, `labyrinth`, `catbird-atproto`, `Petrel`, and `PetrelCatbird` commits for FFI rebuilds; run `jj new` immediately after committing. Never commit secrets or log ciphertext, keys, or raw DIDs. No production deploys, migrations, FFI release tags, or unapproved pushes/merges to `main` without Josh's explicit approval.
