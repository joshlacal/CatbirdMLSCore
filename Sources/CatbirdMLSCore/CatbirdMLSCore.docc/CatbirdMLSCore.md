# ``CatbirdMLSCore``

Apple host framework bridging Catbird apps and Notification Service Extensions (NSEs) to the Rust `catbird-mls` SDK (`CatbirdMLSFFI` `v1.5.48`, OpenMLS `0.10.0-rc.1` hybrid post-quantum ciphersuite `0x0010` `MLKEM768X25519`).

## Overview

Rust owns MLS group state, the per-account SQLCipher database, ordered synchronization, Circles cryptography, and 5-plane decoupled Partridge (`labyrinth` crate, wire namespace `blue.catbird.partridge.*`, `CB-44`–`CB-48`) message-history backup. `CatbirdMLSCore` supplies the Apple platform integrations:

- **Coordinator & Lifecycle (`MLSClientCoordinator`, `MLSAppGroupStorage`):** `@MainActor @Observable` coordinator running Rust operations off the main actor, managing canonicalized DID database paths (`<App Group>/catbird-mls/<sha256(did)>.db`), required `blue.catbird.partridge.*` OAuth scope checks, `prepareForBackground()` WAL checkpointing (`I9`), and explicit `retireCurrentDevice()` wipe flows.
- **NSE Background Decryption (`MLSPushExtensionProcessor`):** Opens the shared App Group SQLCipher file in low-memory `OpenMode::PushExtension` without refreshing OAuth tokens (`I10`), reconciles cross-process writes through `PRAGMA data_version` inside `BEGIN IMMEDIATE` (`I7`), defers safely on unverified inline commits, and posts `blue.catbird.mls.nseDidCommit` (`I11`) after verified commits so the foreground app reloads immediately.
- **Transport & Network Hardening (`PetrelPlatformTransport`, `CatbirdNetGuard`, `MLSOutboundHTTPValidator`):** Built on `Petrel` (`3.3.0`, `5e67a9da`) and `PetrelCatbird` (`619743d7`). Routes `blue.catbird.chat.*` directly to the home `mls-ds` (retrying idempotent `GET` requests once with fresh `getServiceAuth` on HTTP 401 `ReplayDetected`), forwards Space MAC/credential/`catbird-space-read-cap+jwt` headers verbatim to PDSes / `#atproto_spaces`, reaches `#labyrinth_witness` and `#labyrinth_recovery`, and enforces SSRF, DNS, and redirect blocks via `CatbirdNetGuard`.
- **Partridge Hardening & Device Handoff (`MLSQrRendezvousClient`):** Supports Workstream D (`0xFF02` MLS leaf epoch-floor rollback defense, v6 MLS-bound `AES-256-DNDK-GCM` archive AAD, explicit Hard Shred), Workstream C (`generation+1` sequencer migration & control-seq markers), and post-OAuth stateless QR Partridge device handoff.

The `CatbirdMLS` target contains the UniFFI-generated Swift bindings (`Sources/CatbirdMLS/CatbirdMLS.swift`, rebuilt via `ctl run --slot xcode -- ./Scripts/rebuild-ffi.sh`). To build or test locally against sibling checkouts, see the [package build instructions](https://github.com/joshlacal/CatbirdMLSCore#building).
