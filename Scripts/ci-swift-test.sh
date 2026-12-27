#!/usr/bin/env bash
# Runs the package's Swift tests against either the published CatbirdMLSFFI
# release (default: CATBIRD_MLS_LOCAL_INTEGRATION=0, used by PR CI) or a
# locally built release XCFramework (CATBIRD_MLS_LOCAL_INTEGRATION=1, used by
# build-ffi.yml), skipping only Golden50, the 19 synthetic-`did:plc` fixture
# tests, and the Circle story round trips. Daily automated CI coverage of the
# 19 fixture tests and Circle story round trips is owned by
# `.github/workflows/nightly-local-ffi.yml`; developers can also run the archive
# fixture suite locally via `DevelopmentIntegration/run-native-archive-tests.sh`.
#
# Usage: Scripts/ci-swift-test.sh [LOG_FILE]
set -euo pipefail

cd "$(dirname "$0")/.."
log="${1:-.build/ci-swift-test.log}"
mkdir -p "$(dirname "$log")"
export CATBIRD_MLS_LOCAL_INTEGRATION="${CATBIRD_MLS_LOCAL_INTEGRATION:-0}"

# Synthetic-`did:plc` archive-fixture exclusions. Production/release XCFrameworks
# (both published releases and locally built release frameworks from
# `rebuild-ffi.sh` / `build-ffi.yml`) deliberately omit
# `--cfg catbird_mls_xctest_fixture` so release binaries never accept in-process
# mock PLC DID documents. These 19 tests therefore resolve synthetic `did:plc:*`
# identities against public PLC and fail with HTTP 404 unless run via
# `DevelopmentIntegration/run-native-archive-tests.sh` against the separate
# debug fixture archive.
remote_mode_failures=(
  AppGroupAndKeychainInvariantsTests/testI9PrepareForBackgroundClosesSqliteHandleAndResumesCleanly
  AppGroupAndKeychainInvariantsTests/testMissingReplyIsRecoverableThroughTheGeneratedTransportCallback
  MLSConcurrencyFaultLineTests/testFaultLine4CoordinatorConcurrentOperationsKeepMainActorResponsiveAndAvoidLockInversion
  MLSLabyrinthOutboxAndRestoreE2ETests/testAutomaticBackgroundOutboxDrainAndOfflineRestartResumeSurvival
  MLSLabyrinthOutboxAndRestoreE2ETests/testColdLaunchCheckSpacesEligibilityAutomaticallyDrainsWithoutReEnroll
  MLSLabyrinthOutboxAndRestoreE2ETests/testColdStartEnrollDrainsOfflineQueueConcurrentBurstCoalescesAndClosedHandleRejects
  MLSLabyrinthOutboxAndRestoreE2ETests/testCoordinatorCanInspectRetryAndCancelPendingGroupCreationOffMain
  MLSLabyrinthOutboxAndRestoreE2ETests/testDeleteMessageForMeErasesPeerMessageLocallyAndSyncDoesNotResurrectIt
  MLSLabyrinthOutboxAndRestoreE2ETests/testHonestFlushReportAndPrepareLabyrinthArchiveOutcomeTracking
  MLSLabyrinthOutboxAndRestoreE2ETests/testInventoryBackoffStillDeliversMessagesFromAnAuthorizedRoom
  MLSLabyrinthOutboxAndRestoreE2ETests/testKick403FallbackRescueConversationAndFreshRemovedDeviceArchiveRestoreBlockedWithoutDeletionInventory
  MLSLabyrinthOutboxAndRestoreE2ETests/testMainActorOpenWithRetainedCreationJournalPerformsNoTransport
  MLSLabyrinthOutboxAndRestoreE2ETests/testMultiConversationHeadOfLineIsolationAndThreeDeviceMultiEpochRecoveryEndToEnd
  MLSLabyrinthOutboxAndRestoreE2ETests/testRestoreAllArchivedHistoryUnionsActiveAndArchivedThreadsAndAggregatesPartialErrors
  MLSLabyrinthOutboxAndRestoreE2ETests/testSyncIncompleteNamesOnlyTheFailedConversationWhileHealthyOnesApplyAndDrain
  MLSLabyrinthOutboxAndRestoreE2ETests/testZeroHexOtcPairingDiscoveryAndNonDestructivePollThroughCoordinator
  MLSPerformanceBenchmarksTests/testBench1_SQLCipherLifecycleProtectionAndBatchMessageRead
  MLSPerformanceBenchmarksTests/testBench2_SendPipelinePostSendRefreshAndSyncContention
  MLSPerformanceBenchmarksTests/testBench6_WP4SendServiceAuthPrewarmOneRttLatencyAndZeroJtiReuse
)

skip_args=(
  # Golden50 replays a qualified corpus and throws without CATBIRD_GOLDEN_50_DIR
  # (Scripts/qualify-golden-50.sh); it is a release gate, not a PR check.
  --skip CatbirdMLSGolden50Tests
  # Every test in this class needs a library built with the `fixture-public-reads`
  # Cargo feature and skips itself without one. nightly-local-ffi.yml builds that
  # library and runs them.
  --skip "CatbirdMLSCoreTests\\.CircleStoryRoundTripTests/"
)
for test_id in "${remote_mode_failures[@]}"; do
  # Anchor each entry so it skips exactly that test, not a name sharing its prefix.
  skip_args+=(--skip "CatbirdMLSCoreTests\\.${test_id}\$")
done

set +e
xcrun swift test "${skip_args[@]}" 2>&1 | tee "$log"
status=${PIPESTATUS[0]}
set -e
if [[ "$status" -ne 0 ]]; then
  echo "swift test failed with status $status" >&2
  exit "$status"
fi

# Guard against a run that silently discovers nothing: every XCTest bundle
# summary must report zero failures and both frameworks must have run tests.
if grep -Eq "Executed [0-9]+ tests?, with ([0-9]+ tests? skipped and )?[1-9][0-9]* failures?" "$log"; then
  echo "An XCTest bundle reported failures" >&2
  exit 1
fi
if [[ "${CATBIRD_REQUIRE_SIGNED_WAKE_FIXTURE:-0}" = "1" ]] \
  && grep -Eq "Executed [0-9]+ tests?, with [1-9][0-9]* tests? skipped" "$log"; then
  echo "An XCTest bundle reported skipped tests while CATBIRD_REQUIRE_SIGNED_WAKE_FIXTURE=1" >&2
  exit 1
fi
if ! grep -Eq "Executed [1-9][0-9]* tests?, with" "$log"; then
  echo "No XCTest cases ran" >&2
  exit 1
fi
if ! grep -Eq "Test run with [1-9][0-9]* tests? in [0-9]+ suites? passed" "$log"; then
  echo "No passing Swift Testing run was reported" >&2
  exit 1
fi
echo "Swift tests passed with ${#remote_mode_failures[@]} xctest-fixture exclusions, Golden50 and the Circle story round trips skipped"
