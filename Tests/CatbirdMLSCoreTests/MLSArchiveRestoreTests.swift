import CatbirdMLS
@testable import CatbirdMLSCore
import Foundation
import XCTest

final class MLSArchiveRestoreTests: XCTestCase {
  private struct ExecutionSnapshot {
    let maxActive: Int
    let startedCount: Int
  }

  private final class ExecutionTracker: @unchecked Sendable {
    private let lock = NSLock()
    private var currentActive = 0
    private var maxActive = 0
    private var startedCount = 0

    func enter() {
      lock.lock()
      currentActive += 1
      startedCount += 1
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

    func activeCount() -> Int {
      lock.lock()
      defer { lock.unlock() }
      return currentActive
    }

    func snapshot() -> ExecutionSnapshot {
      lock.lock()
      defer { lock.unlock() }
      return ExecutionSnapshot(
        maxActive: maxActive,
        startedCount: startedCount
      )
    }
  }

  private final class ProtectionPassTracker: @unchecked Sendable {
    private let lock = NSLock()
    private var passCount = 0
    private var activeAtPass: [Int] = []

    func record(activeWorkers: Int) {
      lock.lock()
      passCount += 1
      activeAtPass.append(activeWorkers)
      lock.unlock()
    }

    func snapshot() -> (passCount: Int, activeAtPass: [Int]) {
      lock.lock()
      defer { lock.unlock() }
      return (passCount, activeAtPass)
    }
  }

  private enum StubArchiveRestoreError: Error, CustomStringConvertible, Sendable {
    case failed(String)

    var description: String {
      switch self {
      case let .failed(reason):
        reason
      }
    }
  }

  func testArchiveRestoreThrowsCancellationErrorAfterProtectingPartialWork() async throws {
    let activeIds = (0 ..< 10).map { "convo-\($0)" }
    let tracker = ExecutionTracker()
    let protection = ProtectionPassTracker()

    let task = Task<RestoreAllHistoryReport, Error> {
      let archived = ArchivedThreadList(threads: [], incompleteSequencerDids: [])
      return try await MLSClientCoordinator.aggregateArchivedHistoryRestore(
        activeConversationIds: activeIds,
        archivedThreads: archived,
        onCompletedWithRestoredMessages: {
          protection.record(activeWorkers: tracker.activeCount())
        },
        restoreConversation: { cid in
          tracker.enter()
          defer { tracker.exit() }
          if cid == "convo-0" {
            return 2
          }
          try await Task.sleep(nanoseconds: 500_000_000)
          try Task.checkCancellation()
          return 1
        }
      )
    }

    while tracker.snapshot().startedCount < 2 {
      await Task.yield()
    }
    task.cancel()

    do {
      _ = try await task.value
      XCTFail("Expected CancellationError when archive restore task is cancelled")
    } catch is CancellationError {
      // Expected
    }

    let stats = tracker.snapshot()
    let protectionStats = protection.snapshot()
    XCTAssertEqual(stats.startedCount, 2)
    XCTAssertEqual(stats.maxActive, 1)
    XCTAssertEqual(protectionStats.passCount, 1)
    XCTAssertEqual(protectionStats.activeAtPass, [0])
  }

  func testArchiveRestoreRunsSingleProtectionPassOnlyWhenMessagesRestored() async throws {
    let tracker = ExecutionTracker()
    let restoredProtection = ProtectionPassTracker()
    let archived = ArchivedThreadList(
      threads: ["convo-2", "convo-3"].map {
        ArchivedThreadSummary(conversationId: $0, senderHistory: false, ownerArchive: true)
      },
      incompleteSequencerDids: []
    )

    let report = try await MLSClientCoordinator.aggregateArchivedHistoryRestore(
      activeConversationIds: ["convo-0", "convo-1"],
      archivedThreads: archived,
      onCompletedWithRestoredMessages: {
        restoredProtection.record(activeWorkers: tracker.activeCount())
      },
      restoreConversation: { cid in
        tracker.enter()
        defer { tracker.exit() }
        switch cid {
        case "convo-0": return 3
        case "convo-1": return 0
        case "convo-2": return 4
        default: throw StubArchiveRestoreError.failed("missing")
        }
      }
    )

    XCTAssertEqual(tracker.snapshot().maxActive, 1)
    XCTAssertEqual(report.restoredConversations, 2)
    XCTAssertEqual(report.restoredMessages, 7)
    XCTAssertEqual(report.failedConversations, ["convo-3": "missing"])
    let restoredProtectionStats = restoredProtection.snapshot()
    XCTAssertEqual(restoredProtectionStats.passCount, 1)
    XCTAssertEqual(restoredProtectionStats.activeAtPass, [0])
  }

  func testArchiveRestoreSkipsProtectionPassWhenNoMessagesRestored() async throws {
    let emptyProtection = ProtectionPassTracker()
    let emptyReport = try await MLSClientCoordinator.aggregateArchivedHistoryRestore(
      activeConversationIds: ["convo-zero", "convo-err"],
      archivedThreads: ArchivedThreadList(threads: [], incompleteSequencerDids: []),
      onCompletedWithRestoredMessages: {
        emptyProtection.record(activeWorkers: 0)
      },
      restoreConversation: { cid in
        if cid == "convo-err" {
          throw StubArchiveRestoreError.failed("error")
        }
        return 0
      }
    )

    XCTAssertEqual(emptyReport.restoredMessages, 0)
    XCTAssertEqual(emptyProtection.snapshot().passCount, 0)
  }
}
