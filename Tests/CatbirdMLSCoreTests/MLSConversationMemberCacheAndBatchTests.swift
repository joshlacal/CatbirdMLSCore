import CatbirdMLS
@testable import CatbirdMLSCore
import Foundation
import XCTest

final class MLSConversationMemberCacheAndBatchTests: XCTestCase {
  private struct ConcurrencySnapshot {
    let maxActive: Int
    let startedCount: Int
    let ranOffMainThreadCount: Int
  }

  private final class ConcurrencyTracker: @unchecked Sendable {
    private let lock = NSLock()
    private var currentActive = 0
    private var maxActive = 0
    private var startedCount = 0
    private var ranOffMainThreadCount = 0

    func enter(isMainThread: Bool) {
      lock.lock()
      currentActive += 1
      startedCount += 1
      if !isMainThread {
        ranOffMainThreadCount += 1
      }
      if currentActive > maxActive {
        maxActive = currentActive
      }
      lock.unlock()
    }

    func exit() {
      lock.lock()
      currentActive -= 1
      lock.unlock()
    }

    func snapshot() -> ConcurrencySnapshot {
      lock.lock()
      defer { lock.unlock() }
      return ConcurrencySnapshot(
        maxActive: maxActive,
        startedCount: startedCount,
        ranOffMainThreadCount: ranOffMainThreadCount
      )
    }
  }

  @MainActor
  func testMemberCacheVersioningAndPeerLookupIndex() {
    let selfDID = "did:plc:selfuser000000000001"
    let peerA = "did:plc:peera000000000000002"
    let peerB = "did:plc:peerb000000000000003"
    let cache = MLSConversationMemberCache(accountDID: selfDID)

    let version1 = MLSConversationMemberCache.MemberVersion(
      groupID: Data([0x01, 0x02]),
      epoch: 3,
      generation: 1
    )
    cache.setMembers(["\(selfDID)#dev-1", "\(peerA)#dev-2"], for: "convo-1", version: version1)

    XCTAssertEqual(cache.members(for: "convo-1", version: version1), ["\(selfDID)#dev-1", "\(peerA)#dev-2"])
    XCTAssertEqual(cache.conversationIDs(forPeerDID: peerA), ["convo-1"])
    XCTAssertEqual(cache.conversationIDs(forPeerDID: peerA.uppercased()), ["convo-1"])
    XCTAssertTrue(cache.conversationIDs(forPeerDID: selfDID).isEmpty)

    // Epoch/generation/groupID mismatch returns nil.
    let vEpoch2 = MLSConversationMemberCache.MemberVersion(groupID: Data([0x01, 0x02]), epoch: 4, generation: 1)
    let vGen2 = MLSConversationMemberCache.MemberVersion(groupID: Data([0x01, 0x02]), epoch: 3, generation: 2)
    let vRotated = MLSConversationMemberCache.MemberVersion(groupID: Data([0x99, 0x02]), epoch: 3, generation: 1)
    XCTAssertNil(cache.members(for: "convo-1", version: vEpoch2))
    XCTAssertNil(cache.members(for: "convo-1", version: vGen2))
    XCTAssertNil(cache.members(for: "convo-1", version: vRotated))

    // Updating members replaces peer index entries cleanly.
    cache.setMembers([selfDID, peerB], for: "convo-1", version: vEpoch2)
    XCTAssertTrue(cache.conversationIDs(forPeerDID: peerA).isEmpty)
    XCTAssertEqual(cache.conversationIDs(forPeerDID: peerB), ["convo-1"])

    // Empty member list is never frozen.
    cache.setMembers([], for: "convo-empty", version: version1)
    XCTAssertNil(cache.members(for: "convo-empty", version: version1))
  }

  @MainActor
  func testPlatformChangeEventInvalidation() {
    let selfDID = "did:plc:selfevent00000000001"
    let peerDID = "did:plc:peerevent00000000002"
    let cache = MLSConversationMemberCache(accountDID: selfDID)

    let memberV = MLSConversationMemberCache.MemberVersion(groupID: Data([0x10]), epoch: 1, generation: 0)
    let senderV = MLSConversationMemberCache.RecentSendersVersion(
      groupID: Data([0x10]),
      updatedAtMs: 1000,
      lastSeq: 5,
      epoch: 1,
      generation: 0
    )

    cache.setMembers([selfDID, peerDID], for: "convo-a", version: memberV)
    cache.setMembers([selfDID, peerDID], for: "convo-b", version: memberV)
    cache.setRecentSenders([peerDID], for: "convo-a", version: senderV, coveredLimit: 20, isComplete: true)
    cache.setRecentSenders([peerDID], for: "convo-b", version: senderV, coveredLimit: 20, isComplete: true)

    // .messagesUpdated invalidates recent senders for convo-a only; members remain valid.
    cache.handlePlatformChange(.messagesUpdated(conversationId: "convo-a"))
    XCTAssertNil(cache.recentSenders(for: "convo-a", version: senderV))
    XCTAssertNotNil(cache.members(for: "convo-a", version: memberV))
    XCTAssertNotNil(cache.recentSenders(for: "convo-b", version: senderV))

    // .groupMetadataUpdated invalidates both members and recent senders for convo-a only.
    cache.handlePlatformChange(.groupMetadataUpdated(conversationId: "convo-a"))
    XCTAssertNil(cache.members(for: "convo-a", version: memberV))
    XCTAssertEqual(cache.conversationIDs(forPeerDID: peerDID), ["convo-b"])
    XCTAssertNotNil(cache.members(for: "convo-b", version: memberV))

    // .conversationsUpdated clears all entries.
    cache.handlePlatformChange(.conversationsUpdated)
    XCTAssertNil(cache.members(for: "convo-b", version: memberV))
    XCTAssertNil(cache.recentSenders(for: "convo-b", version: senderV))
    XCTAssertTrue(cache.conversationIDs(forPeerDID: peerDID).isEmpty)
  }

  @MainActor
  func testAccountIsolationOnAccountSwitch() {
    let accountA = "did:plc:accounta000000000001"
    let accountB = "did:plc:accountb000000000002"
    let peerDID = "did:plc:sharedpeer0000000003"
    let cache = MLSConversationMemberCache(accountDID: accountA)

    let memberV = MLSConversationMemberCache.MemberVersion(groupID: Data([0x20]), epoch: 2, generation: 1)
    let senderV = MLSConversationMemberCache.RecentSendersVersion(
      groupID: Data([0x20]),
      updatedAtMs: 2000,
      lastSeq: 10,
      epoch: 2,
      generation: 1
    )

    cache.setMembers([accountA, peerDID], for: "convo-1", version: memberV)
    cache.setRecentSenders([peerDID], for: "convo-1", version: senderV, coveredLimit: 50, isComplete: false)

    // Same account (case-insensitive) preserves cache.
    cache.resetIfNeeded(for: accountA.uppercased())
    XCTAssertNotNil(cache.members(for: "convo-1", version: memberV))
    XCTAssertNotNil(cache.recentSenders(for: "convo-1", version: senderV))

    // Switching to account B clears everything so nothing leaks across accounts.
    cache.resetIfNeeded(for: accountB)
    XCTAssertNil(cache.members(for: "convo-1", version: memberV))
    XCTAssertNil(cache.recentSenders(for: "convo-1", version: senderV))
    XCTAssertTrue(cache.conversationIDs(forPeerDID: peerDID).isEmpty)
    XCTAssertEqual(cache.accountDID, accountB)
  }

  @MainActor
  func testRecentSendersCoveragePreservesDeeperOrCompleteScan() {
    let peerDID = "did:plc:senderpeer0000000001"
    let cache = MLSConversationMemberCache(accountDID: "did:plc:self0000000000000001")
    let version = MLSConversationMemberCache.RecentSendersVersion(
      groupID: Data([0x30]),
      updatedAtMs: 3000,
      lastSeq: 40,
      epoch: 1,
      generation: 0
    )

    cache.setRecentSenders([peerDID], for: "convo-1", version: version, coveredLimit: 50, isComplete: false)
    let initial = cache.recentSenders(for: "convo-1", version: version)
    XCTAssertEqual(initial?.coveredLimit, 50)
    XCTAssertTrue(initial?.covers(limit: 50) == true)
    XCTAssertTrue(initial?.containsSender(peerDID) == true)

    // A shallower non-complete scan at the same version does not downgrade the 50-message scan.
    cache.setRecentSenders([], for: "convo-1", version: version, coveredLimit: 20, isComplete: false)
    XCTAssertEqual(cache.recentSenders(for: "convo-1", version: version)?.coveredLimit, 50)
  }

  private static func isCurrentlyOnMainThread() -> Bool {
    Thread.isMainThread
  }

  func testRunBoundedBatchEnforcesWorkerCapAndRunsOffMainActor() async {
    let keys = (0 ..< 40).map { "convo-\($0)" }
    let tracker = ConcurrencyTracker()
    let cap = 4

    let results = await MLSClientCoordinator.runBoundedBatch(
      keys: keys,
      maxConcurrent: cap
    ) { key -> String? in
      tracker.enter(isMainThread: Self.isCurrentlyOnMainThread())
      try? await Task.sleep(nanoseconds: 5_000_000)
      tracker.exit()
      return "value-\(key)"
    }

    let stats = tracker.snapshot()
    XCTAssertEqual(results.count, keys.count)
    for key in keys {
      XCTAssertEqual(results[key], "value-\(key)")
    }
    XCTAssertGreaterThan(stats.maxActive, 1)
    XCTAssertLessThanOrEqual(stats.maxActive, cap)
    XCTAssertEqual(stats.ranOffMainThreadCount, keys.count)
  }

  func testRunBoundedBatchRespectsTaskCancellation() async {
    let keys = (0 ..< 100).map { "convo-\($0)" }
    let tracker = ConcurrencyTracker()

    let task = Task {
      await MLSClientCoordinator.runBoundedBatch(
        keys: keys,
        maxConcurrent: 4
      ) { key -> String? in
        tracker.enter(isMainThread: Self.isCurrentlyOnMainThread())
        defer { tracker.exit() }
        try? await Task.sleep(nanoseconds: 30_000_000)
        guard !Task.isCancelled else { return nil }
        return key
      }
    }

    try? await Task.sleep(nanoseconds: 15_000_000)
    task.cancel()
    let results = await task.value

    let stats = tracker.snapshot()
    XCTAssertLessThan(stats.startedCount, keys.count)
    XCTAssertLessThan(results.count, keys.count)
  }
}
