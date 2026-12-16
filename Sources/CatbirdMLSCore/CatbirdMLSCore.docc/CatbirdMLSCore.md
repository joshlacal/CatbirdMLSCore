# ``CatbirdMLSCore``

Use Messaging Layer Security (MLS) in an Apple app and its Notification Service Extension.

## Overview

The Rust client manages encrypted groups, synchronization, the per-account SQLCipher database, Circles cryptography and Partridge history backup. CatbirdMLSCore connects that client to Apple storage, networking and app lifecycle APIs.

### Coordinate the app and notification extension

`MLSClientCoordinator` runs Rust operations off the main actor. `MLSAppGroupStorage` locates the shared database using a hash of the account’s decentralized identifier. Check `requiredSpacesScopes` for the OAuth grants needed for backup. Call `prepareForBackground()` to checkpoint the write-ahead log before suspension.

`MLSPushExtensionProcessor` opens the shared database in push-extension mode without refreshing OAuth tokens. It defers unverified inline commits. After a verified commit, the extension posts `blue.catbird.mls.nseDidCommit` so the foreground app can reload shared state.

### Route chat and backup requests

`PetrelPlatformTransport` sends chat requests to the account’s home delivery service. An idempotent GET that receives HTTP 401 with `ReplayDetected` gets one retry with a fresh service token. `CatbirdNetGuard` and `MLSOutboundHTTPValidator` check outbound requests.

The transport forwards Space credentials and read capabilities to the account’s data server or Spaces host. Partridge uses the `blue.catbird.partridge.*` namespace for encrypted history. Witness and recovery services can be separate, with a verified home-service fallback. `MLSQrRendezvousClient` supports device handoff after sign-in.

### Match the Swift interface to the native framework

Use `Package.swift` at the package revision your app resolves to identify the `CatbirdMLSFFI` archive and remote Petrel and PetrelCatbird revisions. `Package.resolved` records the Swift dependency graph. The release receipt in `Scripts/ffi-release-inputs.json` pairs the archive with the generated `CatbirdMLS` Swift interface and identifies the native sources. Follow the [package build instructions](https://github.com/joshlacal/CatbirdMLSCore#building) to select remote dependencies or verify local checkouts.
