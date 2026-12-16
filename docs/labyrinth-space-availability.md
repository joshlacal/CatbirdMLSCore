# Partridge (`labyrinth`) Space availability

Partridge (implemented in the `labyrinth` crate using the active **`blue.catbird.partridge.*`** wire and lexicon namespace) provides encrypted message-history backup through the Rust MLS client (`catbird-mls`). On native platforms it runs inside `CatbirdMlsClient` as the verified `LabyrinthSession` archive, sending every Space, PDS, `#labyrinth_witness`, and `#labyrinth_recovery` request through the platform's `PlatformTransport`. There is no separate Space callback for a platform to implement or advertise.

The target design separates Space hosting, witnessing and recovery from delivery. The native client can fall back to its verified home delivery service, which still exposes compatibility routes. Check which endpoints the account actually uses before diagnosing an outage.
- Personal mailboxes live in `at:space/{did}/blue.catbird.partridge.mailbox/self` on the account's PDS or `#atproto_spaces` sidecar (`atproto-spacesd`).
- Conversation archives live in each writer's **owner-authority conversation shard** (`at:space/{writerDid}/blue.catbird.partridge.conversation/{conversationId}-{generation}`, `CB-45`–`CB-46`), read directly from each writer's PDS or `atproto-spacesd` via deterministic Ed25519 `catbird-space-read-cap+jwt` capability proofs.
- Epoch heads and `RecoveryCustodianBinding` records are witnessed on standalone `#labyrinth_witness` (`labyrinth-witness`, `CB-47`) and reinforced in MLS trees by the `0xFF02` leaf capability floor (`Workstream D`, `#96`).
- Version-3 erasable recovery shares live on standalone `#labyrinth_recovery` (`labyrinth-recovery`, `CB-48`).

A failed required host never silently moves existing history to another backend; unreachable peer shards during restore surface in `missingReceiptSeqs` and merge verified `ownerBatch` checkpoints (`CB-45`).

For the Apple package build and its source revisions, see the [sibling integration guide](../DevelopmentIntegration/README.md).

## Eligibility

A client offers Spaces-backed history only when the account's PDS (or `#atproto_spaces` declaration) supports Spaces and the OAuth session holds every required `blue.catbird.partridge.*` scope (`checkSpacesEligibility`; on Apple `MLSAppGroupStorage.requiredSpacesScopes`, listed in [CLAUDE.md](../CLAUDE.md#spaces-eligibility-and-oauth-scopes-bluecatbirdpartridge)). Any session granted only retired `blue.catbird.labyrinth.*` scopes or default-action `space:...?manage=create&manage=delete` / `space:...?authority=*` forms is reported as `.missingOAuthScopes` and must re-authorize before backup or restore runs. Plain Bluesky DMs stay separate and never silently cross-route with encrypted MLS chat.

| Platform | Source capability on `main` | Qualification boundary |
| --- | --- | --- |
| Catbird iOS, iPadOS and macOS (`CatbirdMLSCore` `v1.5.48`) | Native archive through `PetrelPlatformTransport`: owner mailbox, owner-authority conversation shards (`catbird-space-read-cap+jwt`), v6 MLS-bound AAD, `0xFF02` floor, control-seq markers, Hard Shred, kick rescue, QR handoff (`MLSQrRendezvousClient`) | Rebuilt framework verification (`spaces-apple-artifact-manifest.json`), app install, and live multi-host Space qualification remain separate release checks. |
| Android | Same native Rust archive through `AndroidPlatformTransport`; Spaces gate and Partridge backup/restore in `MlsSdkManager` | Instrumented tests use local fixtures; live multi-device qualification remains a separate check. |
| `catmos` desktop, `catmos-cli` | Desktop wraps `CatbirdMlsClient` with `TauriTransport`; `catmos-cli` supplies `CliPlatformTransport` (including CLI OTC & QR flows) | Live multi-host Space qualification is tracked separately. |
| Browser / WASM (`catbird-mls-web`) | `WasmMlsClient` implements `blue.catbird.partridge.*` eligibility, transport-sender archive flush, dual-proof recovery (`recoveryChainProof`), PDS CAR × `#labyrinth_witness` cross-check, and QR exports (`#26`) | Browser worker uses OPFS `sqlite3mc` and non-enrolled transport MEK sender flush rather than `CatbirdMlsClient`. |

## Native artifacts

Remote mode (`CATBIRD_MLS_LOCAL_INTEGRATION=0`) resolves the `CatbirdMLSFFI` `v1.5.48` binary pinned in `Package.swift` whose `spaces-apple-artifact-manifest.json` and `Scripts/ffi-release-inputs.json` receipts match `CatbirdMLS.swift`. When iterating on unmerged Rust changes, rebuild locally via `ctl run --slot xcode -- ./Scripts/rebuild-ffi.sh` (with `CMAKE_POLICY_VERSION_MINIMUM=3.5`), which writes `labyrinth-space-protocol.json` only after a complete 7-target build and source-fingerprint verification across `catbird-mls`, `catbird-atproto`, and the full `labyrinth` workspace (`labyrinth`, `labyrinth-protocol`, `labyrinth-witness`, `labyrinth-recovery`). Receipts omitting `labyrinth` are rejected. Publishing a new binary and updating `Package.swift` remain release gates requiring approval.

Account deletion journals remote intent before local erasure. If required Space inventory, `#labyrinth_witness` floor purge, or owner cleanup cannot be completed, deletion remains durably pending for retry; local sign-out never claims remote deletion.
