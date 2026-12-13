#!/usr/bin/env bash
# Runs the package's Swift tests the way pull-request CI does: against the
# published CatbirdMLSFFI release and the Package.swift revisions of Petrel and
# PetrelCatbird (CATBIRD_MLS_LOCAL_INTEGRATION=0), skipping only the cases that
# cannot pass in that mode. Any other failure fails the run.
#
# Usage: Scripts/ci-swift-test.sh [LOG_FILE]
set -euo pipefail

cd "$(dirname "$0")/.."
log="${1:-.build/ci-swift-test.log}"
mkdir -p "$(dirname "$log")"
export CATBIRD_MLS_LOCAL_INTEGRATION=0

# Remote-mode exclusions. With the published v1.5.44 framework these tests
# resolve their synthetic did:plc identities over the network and fail with
# "DID document fetch for did:plc:... failed with HTTP 404" (or the same error
# wrapped as "native_space_did_document"), on main as well as on any change.
# They pass against a locally built framework (.github/workflows/nightly-local-ffi.yml,
# .github/workflows/build-ffi.yml, and DevelopmentIntegration/run-local.sh).
# Remove an entry once it passes here.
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
if ! grep -Eq "Executed [1-9][0-9]* tests?, with" "$log"; then
  echo "No XCTest cases ran" >&2
  exit 1
fi
if ! grep -Eq "Test run with [1-9][0-9]* tests? in [0-9]+ suites? passed" "$log"; then
  echo "No passing Swift Testing run was reported" >&2
  exit 1
fi
echo "Swift tests passed with ${#remote_mode_failures[@]} remote-mode exclusions and Golden50 skipped"
