# CLAUDE.md

Guidance for coding agents when working in `CatbirdMLSCore`.

## Overview

`CatbirdMLSCore` is the thin Swift host layer over the Rust `catbird-mls` SDK (UniFFI `CatbirdMlsClient`, OpenMLS `0.10.0-rc.1` hybrid PQ suite `0x0010` `MLKEM768X25519`), shared by the Catbird app and its Notification Service Extension (NSE). Rust owns MLS/OpenMLS state, the SQLCipher database, sync, Circles crypto, the 5-plane decoupled Partridge (`labyrinth` crate, `blue.catbird.partridge.*`, `CB-44`–`CB-48`) archive, and push decryption. This package supplies only what needs Apple APIs: Keychain, App Group paths and file protection, the Petrel-backed HTTP transport, `CatbirdNetGuard` SSRF/DNS/redirect hardening, stateless QR Partridge handoff (`MLSQrRendezvousClient`), NSE entry points and Darwin notifications. There is no GRDB, no Swift MLS state and no Swift-side database schema.

Release status (2026-12-16): **`v1.5.48`** (`checksum: 36492e8a88a1a55c7aa52722a43a87bba7a44986fc80da1f2620c52eb7f721ba`) is the published release-qualified Apple XCFramework on `main`, built from `catbird-mls` `5818029b9b56` and `labyrinth` `0fd437c1df0b` (Workstream D `#96`: `0xFF02` leaf floor, v6 MLS-bound AAD, explicit Hard Shred; Workstream C resilience `#95`; Partridge cutover `#94`), alongside `Petrel` `3.3.0` (`5e67a9da6379853b96a81febe3348ad337c07e5b`) and `PetrelCatbird` (`619743d72809d85a1a95cb99f984430582d9da20`). Native sources, generated interface hash and archive digest are recorded in `Scripts/ffi-release-inputs.json`. Rebuild after any source change (see [FFI workflow](#ffi-workflow)).

## Commands

```bash
# Build/test against exact sibling checkouts (verifies graph + framework manifest, writes provenance)
CTL_AGENT=<agent> ~/.cargo/bin/ctl run --slot xcode -- \
  DevelopmentIntegration/run-local.sh swift test --scratch-path .build-local-integration

CTL_AGENT=<agent> ~/.cargo/bin/ctl run --slot xcode -- \
  DevelopmentIntegration/run-local.sh swift test --scratch-path .build-local-integration --filter AppGroupAndKeychainInvariantsTests

# Build strictly against published v1.5.48 binary + remote Petrel/PetrelCatbird pins
unset CATBIRD_MLS_FFI_PATH
CATBIRD_MLS_LOCAL_INTEGRATION=0 swift build

# Rebuild local 7-target Apple XCFramework + UniFFI Swift bindings
CTL_AGENT=<agent> CMAKE_POLICY_VERSION_MINIMUM=3.5 ~/.cargo/bin/ctl run --slot xcode -- ./Scripts/rebuild-ffi.sh

# Tooling tests
python3 -m unittest discover -s Scripts/tests -v
python3 -m unittest discover -s DevelopmentIntegration/tests -v
```

Never boot or touch the `iPhone 18 Pro Max` simulator (`51D953A5-461C-42C0-A947-C13930EE1BE2`); use `iPhone 17 Pro` or a scratch simulator.

## Module structure

- `Sources/CatbirdMLS/CatbirdMLS.swift`: the package's single generated UniFFI interface. Never edit by hand.
- `Sources/CatbirdMLSFFI.xcframework`: locally built native framework (gitignored); its `labyrinth-space-protocol.json` marker gates selection.
- `Sources/CatbirdNetGuard/`: standalone `NetGuardAddressPolicy`, `NetGuardBoundedSession`, `NetGuardDNSResolver`, and `NetGuardSessionDelegate` target (`#89`) enforcing public-address validation, redirect blocking, and bounded transfers.
- `Sources/CatbirdMLSCore/Client/`: `MLSAppGroupStorage` (paths, DID hashing, file protection, required `blue.catbird.partridge.*` scopes), `MLSPushExtensionProcessor` (NSE entry point), `MLSClientCoordinator` (`@MainActor @Observable` coordinator wrapping one `CatbirdMlsClient`), `MLSRealtimeStreamController`, `MLSBackgroundAssertion`, `MLSBackupFlushFailureLog`, `MLSConversationMemberCache`.
- `Sources/CatbirdMLSCore/KeyStore/KeychainPlatformKeyStore.swift`: `PlatformKeyStore` + `PushKeystore`.
- `Sources/CatbirdMLSCore/Transport/PetrelPlatformTransport.swift`: `PlatformTransport` + `PushFetchTransport`. Sends `blue.catbird.chat.*` straight to the home `mls-ds` with a `getServiceAuth` token (never through Nest), retries idempotent `GET` requests once with a freshly minted `getServiceAuth` token when the server returns HTTP 401 `ReplayDetected` (`#88`), forwards `Atproto-Space-Mac`, `Atproto-Space-Credential`, and `catbird-space-read-cap+jwt` headers verbatim to PDSes / `#atproto_spaces`, routes `#labyrinth_witness` and `#labyrinth_recovery` XRPCs, and blocks redirects.
- `Sources/CatbirdMLSCore/Service/`: `MLSOutboundHTTPValidator`, `MLSPublicAddressPolicy`, `MLSWebSocketAddressGuard`, `MLSPublicPDSReader`, `MLSChatCapabilityResolver`, `MLSQrRendezvousClient` (`#94` P2 stateless QR Partridge handoff), `BlobCrypto`, `CircleCrypto`.
- `Sources/CatbirdMLSCore/Models/`, `Extensions/`: `MLSMessagePayload`, `MLSReplyReference` (`#90` quoted replies), `MLSMessageReaction`, `MLSPresentationTypes`, `LabyrinthErasureCapability`, hex helpers.

## Shared app and NSE database

- **One file per account.** `MLSAppGroupStorage.databaseURL` is `<container of group.blue.catbird.shared>/catbird-mls/<accountDidHash>.db`, where the hash is of the canonicalized DID (`I8`). Raw DIDs never appear in paths or Keychain keys. `prepareStorageRoot` wipes pre-cutover `.sqlite`, `.lease` and `accounts.json` files and applies excluded-from-backup and complete-until-first-auth protection.
- **Both processes write it.** The app (`MLSClientCoordinator`) and the NSE (`MLSPushExtensionProcessor.process`/`processAsync`, which call Rust `processPushNotification`) open the same file. Rust's `MlsAccountDb::write_tx` checks `PRAGMA data_version` inside `BEGIN IMMEDIATE` and reloads cached groups when the other process committed (`I7`). Under Workstream C (`#95`), NSE inline commit handling defers safely on gaps or unverified sequences so foreground `sync()` never contends on partially observed state.
- **Format gate.** Opening a non-empty database without the current storage-format row throws `MlsError.LocalStateFormatUnsupported(message:)` before coordinator state or transport work; the message names the found and required versions. There is no local format migration: the app must wipe MLS storage and re-enrol.
- **Wake-ups.** After a receipt-verified decrypt (not a fallback, unsequenced inline preview, or cache hit) the NSE posts the Darwin notification `blue.catbird.mls.nseDidCommit`. The coordinator counts it (`darwinWakeupCount`) and calls `handleDarwinPushWakeup()`; resulting change events bump `changeRevision` and call `onChangeCallback` (`I11`).
- **No OAuth in the NSE.** The NSE uses only the cached chat DPoP/service-auth token (`loadCachedChatDpopToken` returns `nil` when missing or expired) and falls back to the generic body `"New encrypted message"` within 2 s (`I10`). `decodePushWakePayload` reads Nest's APNs envelope (`aps` + `catbird`, including `wakeKind`, `DeviceAdded` push routing `#94`, and `fetchRequired`). Inline ciphertext is capped at 2,200 bytes (`I12`); unsequenced offline previews (`receiptVerified == false`) roll back their write transaction and must be labeled unconfirmed.
- **Backgrounding.** `prepareForBackground()` suspends admissions, runs `PRAGMA wal_checkpoint(PASSIVE)`, closes the connection and returns a `BackgroundCheckpointReport` (`I9`, avoids `0xdead10cc`). `resumeFromBackground()` reopens; `close()`, `retireCurrentDevice()` and `signOutAndWipe()` unregister the Darwin observer (plain account sign-out preserves the local chat identity; `retireCurrentDevice()` explicitly revokes and wipes).
- **Creation recovery.** `pendingGroupCreations`, `pendingGroupCreationStatus`, `retryPendingGroupCreation`, and `cancelPendingGroupCreation` are the public coordinator controls for a retained group creation, executing off-main via `runOffMain`.
- **Keychain.** `KeychainPlatformKeyStore` (service `blue.catbird.mls.clean-slate`) creates items with `kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly`, keyed by `sha256(normalized_did)`, in the shared access group resolved at runtime.
- **Device IDs.** Device IDs must be canonical UUIDv4. The verified native `LabyrinthSession` archive fails closed and rejects anything else.

## Spaces eligibility and OAuth scopes (`blue.catbird.partridge.*`)

Following the Partridge clean-slate cutover (`#94`, `v1.5.46`), `MLSAppGroupStorage.requiredSpacesScopes` requires the explicit **`blue.catbird.partridge.*`** grants:

- `atproto`
- `blob:*/*`
- `repo:blue.catbird.partridge.mailboxKeys`
- `repo:blue.catbird.chat.device`
- `space:blue.catbird.partridge.mailbox?action=create&action=delete&action=read&action=update&collection=blue.catbird.partridge.attachmentManifest&collection=blue.catbird.partridge.circleOwnerState&collection=blue.catbird.partridge.device&collection=blue.catbird.partridge.epoch&collection=blue.catbird.partridge.epochMember&collection=blue.catbird.partridge.otcSession&collection=blue.catbird.partridge.ownerBatch&collection=blue.catbird.partridge.readState&collection=blue.catbird.partridge.virtualDevice&manage=create&manage=delete`
- `space:blue.catbird.partridge.conversation?action=create&action=delete&action=read&action=update&authority=*&collection=blue.catbird.partridge.attachmentManifest&collection=blue.catbird.partridge.authorRedaction&collection=blue.catbird.partridge.batch&collection=blue.catbird.partridge.mek`

*(Verify exact collection parameters in `MLSAppGroupStorage.requiredSpacesScopes` / `catbird_mls::REQUIRED_LABYRINTH_OAUTH_SCOPES` whenever adding a collection; keep Swift, Rust, Nest, Android, and `catmos` synchronized.)*

`MLSClientCoordinator.evaluateEligibility(...)` and `checkSpacesEligibility(grantedScopes:)` report any gap as `.missingOAuthScopes(missingScopes:)`. Any session holding retired `blue.catbird.labyrinth.*` scopes or default-action `space:...?manage=create&manage=delete` / `space:...?authority=*` forms is ineligible and must re-authorize (`/auth/upgrade` on Nest).

## Outbound request rules

`MLSOutboundHTTPValidator` (backed by `CatbirdNetGuard`) allows XRPC calls under `blue.catbird.chat.`, `blue.catbird.mlsChat.`, `blue.catbird.mls.`, `blue.catbird.partridge.`, `blue.catbird.push.`, and `com.atproto.space.`, plus `com.atproto.identity.resolveDid` (against the signed-in account's own PDS), `com.atproto.sync.getRecord`, and `com.atproto.repo.{uploadBlob,putRecord,getRecord,listRecords,deleteRecord}` (`deleteRecord` restricted to `blue.catbird.partridge.mailboxKeys` `self` or 12-digit epoch purges with non-empty `swapRecord` on the account's own PDS). DID-derived endpoints must be public HTTPS on port 443; loopback is allowed only under explicit test exemptions (`MLSAddressPolicyExemption`).

## FFI workflow

1. Change Rust in `../catbird-mls`, `../catbird-atproto` or `../labyrinth`, then commit or checkpoint it; the receipt records published commits, not dirty working copies.
2. Run `CTL_AGENT=<agent> CMAKE_POLICY_VERSION_MINIMUM=3.5 ~/.cargo/bin/ctl run --slot xcode -- ./Scripts/rebuild-ffi.sh` to build all seven Apple targets with `CATBIRD_MLS_FEATURES=labyrinth` (it refuses a build without `labyrinth`). It preserves the previous framework and interface under `_trash/ffi-rebuild/<UTC>/`, installs `Sources/CatbirdMLSFFI.xcframework` and `Sources/CatbirdMLS/CatbirdMLS.swift`, and writes `labyrinth-space-protocol.json` only after proving `catbird-mls`, `catbird-atproto` and the complete `labyrinth` workspace stayed unchanged.
3. Regenerate and verify `DevelopmentIntegration/spaces-apple-artifact-manifest.json` (commands in [DevelopmentIntegration/README.md](DevelopmentIntegration/README.md)).
4. Run tests through `DevelopmentIntegration/run-local.sh` inside `ctl run --slot xcode`.

`Package.swift` selects the FFI in this order: `CATBIRD_MLS_FFI_PATH` (must name a marker-verified local or simulator framework, otherwise evaluation stops), then a marker-verified `Sources/CatbirdMLSFFI.xcframework`, then a marker-verified `Sources/CatbirdMLSFFISimulator.xcframework`, then the published binary pinned in `Scripts/ffi-release-inputs.json`. `CATBIRD_MLS_LOCAL_INTEGRATION=0` skips sibling packages and automatic local-framework selection. The **`v1.5.48`** binary matches the checked-in `CatbirdMLS.swift` (`Scripts/ffi-release-inputs.json` records its generated Swift SHA-256, archive checksum `36492e8a88a1a55c7aa52722a43a87bba7a44986fc80da1f2620c52eb7f721ba`, and exact source commits, and `Package.swift` enforces them). Any interface change requires a new immutable release built with it, gated by CI Swift tests (`#91`) and Josh's approval.

## Deterministic coverage (`catbird-sim`)

Cross-process and crash cases that XCTest cannot reach run in `../catbird-sim` (the Hydrostatic Pressure Tank). Its full-stack harness runs two real delivery services (`ds-a`, `did:web`; `ds-b`, `did:plc`) with strict-home clients and S2S routers, decoupled Space hosts (`atproto-spacesd`), `#labyrinth_witness`, `#labyrinth_recovery`, an NSE twin (`alice_nse`) sharing `alice_app`'s exact `.db` file, and `catbird-crash-vfs` / `TornWriteVfs` cutting power mid-WAL-write beneath SQLCipher.

```bash
cargo run --offline --release --bin catbird-sim -- replay --seed <N> --full-stack [--steps <M>] [--shrink] [--traces]
cargo run --offline --release --bin catbird-sim -- batch --start <N> --count <C> --full-stack [--steps <M>]
```

## Tests

`Tests/CatbirdMLSCoreTests/` and `Tests/CatbirdNetGuardTests/`: `AppGroupAndKeychainInvariantsTests`, `PushExtensionIntegrationTests` (`I10`/`I11`/`I12`), `PartridgeHardeningAndQRTests` (`#94`–`#96` Partridge cutover, S4 security events, `DeviceAdded` push routing, QR rendezvous, Workstream D), `MLSLabyrinthOutboxAndRestoreE2ETests`, `PetrelPlatformTransportBoundAccountTests` & `ForegroundReadServiceAuthWarmTests` (including 401 `ReplayDetected` single GET retry `#88`), `MLSConcurrencyFaultLineTests`, `MLSMessagePayloadTests` (`MLSReplyReference` `#90`), `CircleCryptoTests`, `CatbirdNetGuardAddressTests`, and `CatbirdNetGuardSessionTests`.

## Security notes

- Never commit secrets, tokens or keys. SQLCipher and device keys stay in the Keychain.
- Never log ciphertext, keys or raw DIDs.
- Red holds: no production deploys, production DB migrations, or pushes/merges to `main` without Josh's explicit approval.
