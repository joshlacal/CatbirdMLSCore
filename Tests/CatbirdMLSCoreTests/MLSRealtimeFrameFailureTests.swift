import CatbirdMLS
@testable import CatbirdMLSCore
import Foundation
import Testing

@Suite("MLS Realtime Frame Failures")
@MainActor
struct MLSRealtimeFrameFailureTests {
  /// Frames are identified by their first byte; a listed frame throws, any other applies one event.
  private actor FrameScript {
    private let failures: [UInt8: CatbirdMLS.MlsError]

    init(failures: [UInt8: CatbirdMLS.MlsError]) {
      self.failures = failures
    }

    func apply(_ bytes: Data) throws -> UInt32 {
      if let first = bytes.first, let error = failures[first] {
        throw error
      }
      return 1
    }
  }

  @MainActor
  private final class ControllerHarness {
    var frameFailures: [Error] = []
    var appliedCounts: [UInt32] = []

    func makeController(failures: [UInt8: CatbirdMLS.MlsError]) -> MLSRealtimeStreamController {
      let script = FrameScript(failures: failures)
      return MLSRealtimeStreamController(
        prepareTicket: { "" },
        applyFrame: { try await script.apply($0) },
        isHandleClosed: { false },
        onAppliedEvents: { self.appliedCounts.append($0) },
        onConnectionStateChanged: { _ in },
        onFrameFailure: { self.frameFailures.append($0) }
      )
    }
  }

  @MainActor
  private final class SchedulerHarness {
    var delays: [Duration] = []
    var syncCount = 0
    var syncErrors: [CatbirdMLS.MlsError] = []
    /// Keeps sleepers suspended until cleared or cancelled.
    var holdsSleeps = false
    /// Sync passes, numbered from 1, that stay running until removed.
    var heldSyncs: Set<Int> = []
    var runningSyncs = 0
    var mostRunningSyncs = 0

    func makeScheduler() -> MLSRealtimeRepairScheduler {
      MLSRealtimeRepairScheduler(
        sync: {
          self.syncCount += 1
          let pass = self.syncCount
          self.runningSyncs += 1
          self.mostRunningSyncs = max(self.mostRunningSyncs, self.runningSyncs)
          defer { self.runningSyncs -= 1 }
          while self.heldSyncs.contains(pass) {
            await Task.yield()
          }
          if !self.syncErrors.isEmpty {
            throw self.syncErrors.removeFirst()
          }
        },
        sleep: { delay in
          self.delays.append(delay)
          repeat {
            await Task.yield()
          } while self.holdsSleeps && !Task.isCancelled
          try Task.checkCancellation()
        }
      )
    }
  }

  private let syncIncomplete = CatbirdMLS.MlsError.SyncIncomplete(message: "one conversation failed")
  private let rateLimited = CatbirdMLS.MlsError.InvalidInput(message: "HTTP 429 RateLimited")

  /// The fake sleep only yields, so a scheduled repair finishes well within these turns.
  private func drain() async {
    for _ in 0 ..< 50 {
      await Task.yield()
    }
  }

  @Test("A frame that fails to apply keeps the connection and reports the failure once")
  func failedFrameKeepsConnection() async throws {
    let harness = ControllerHarness()
    let controller = harness.makeController(failures: [1: syncIncomplete])

    #expect(try await controller.processFrame(Data([1])) == false)
    #expect(try await controller.processFrame(Data([2])) == true)
    #expect(harness.frameFailures.count == 1)
    #expect(harness.appliedCounts == [1])
  }

  @Test("Server error frames and a closed context still end the connection")
  func connectionEndingFailuresAreRethrown() async {
    let harness = ControllerHarness()
    let cursorExpired: CatbirdMLS.MlsError =
      .InvalidState(message: "SubscriptionStreamError:CursorExpired")
    let closed: CatbirdMLS.MlsError = .ContextClosed(message: "closed")
    let controller = harness.makeController(failures: [1: cursorExpired, 2: closed])

    await #expect(throws: CatbirdMLS.MlsError.self) {
      _ = try await controller.processFrame(Data([1]))
    }
    await #expect(throws: CatbirdMLS.MlsError.self) {
      _ = try await controller.processFrame(Data([2]))
    }
    #expect(harness.frameFailures.isEmpty)
    #expect(harness.appliedCounts.isEmpty)
  }

  @Test("Only cancellation, a closed context and server error frames end the connection")
  func frameFailureClassification() {
    let closed: Error = CatbirdMLS.MlsError.ContextClosed(message: "")
    let uninitialized: Error = CatbirdMLS.MlsError.ContextNotInitialized(message: "")
    let badTicket: Error =
      CatbirdMLS.MlsError.InvalidState(message: "SubscriptionStreamError:InvalidTicket")
    let rawFfiStreamError: Error =
      CatbirdMLS.MlsFfiError.Internal(message: "Invalid state: SubscriptionStreamError:CursorExpired")
    let notReady: Error = CatbirdMLS.MlsError.InvalidState(message: "group is not ready")
    let badTag: Error = CatbirdMLS.MlsError.Cryptography(message: "bad tag")
    let ending = [CancellationError(), closed, uninitialized, badTicket, rawFfiStreamError]
    let surviving = [syncIncomplete, rateLimited, notReady, badTag]

    for error in ending {
      #expect(MLSRealtimeStreamController.frameFailureEndsConnection(error))
    }
    for error in surviving {
      #expect(!MLSRealtimeStreamController.frameFailureEndsConnection(error))
    }

    let pdsRateLimit = CatbirdMLS.MlsError.Internal(
      message: "Internal error: Transport error (status 429, retryable=true): RateLimitExceeded"
    )
    let raw429 = CatbirdMLS.MlsFfiError.Transport(status: 429, retryable: true, message: "Too Many Requests")
    let channel429 = CatbirdMLS.MlsFfiError.ChannelAuthRateLimited(
      channelSpaceUri: "at:space/did:plc:x/blue.catbird.chat.channels/default",
      retryAfterSeconds: 30,
      reason: "slow down"
    )
    #expect(MLSRealtimeStreamController.isRateLimitedError(pdsRateLimit))
    #expect(MLSRealtimeStreamController.isRateLimitedError(raw429))
    #expect(MLSRealtimeStreamController.isRateLimitedError(channel429))
    #expect(!MLSRealtimeStreamController.isRateLimitedError(badTag))
  }

  @Test("A burst of frame failures runs one repair sync")
  func burstSchedulesOneSync() async {
    let harness = SchedulerHarness()
    let scheduler = harness.makeScheduler()

    for _ in 0 ..< 5 {
      scheduler.schedule(after: syncIncomplete)
    }
    await drain()

    #expect(harness.syncCount == 1)
    #expect(harness.delays == [.seconds(5)])

    scheduler.schedule(after: syncIncomplete)
    await drain()
    #expect(harness.syncCount == 2)
  }

  @Test("A rate-limited repair sync moves to the next delay")
  func rateLimitedSyncAdvances() async {
    let harness = SchedulerHarness()
    harness.syncErrors = [rateLimited, rateLimited]
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()

    #expect(harness.syncCount == 3)
    #expect(harness.delays == [.seconds(5), .seconds(60), .seconds(960)])
  }

  @Test("A rate-limited frame failure skips the shortest delay")
  func rateLimitedFailureSkipsShortDelay() async {
    let harness = SchedulerHarness()
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: rateLimited)
    await drain()

    #expect(harness.syncCount == 1)
    #expect(harness.delays == [.seconds(60)])
  }

  @Test("A repair sync that fails for another reason recovers on the second delay")
  func otherSyncErrorRetries() async {
    let harness = SchedulerHarness()
    harness.syncErrors = [syncIncomplete]
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()

    #expect(harness.syncCount == 2)
    #expect(harness.delays == [.seconds(5), .seconds(60)])
  }

  @Test("A persistent failure that is not a rate limit stops before the longest delay")
  func persistentSyncErrorStops() async {
    let harness = SchedulerHarness()
    harness.syncErrors = [syncIncomplete, syncIncomplete, syncIncomplete]
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()

    #expect(harness.syncCount == 2)
    #expect(harness.delays == [.seconds(5), .seconds(60)])
  }

  @Test("A repair sync that finds the context closed is not retried")
  func closedContextStops() async {
    let harness = SchedulerHarness()
    harness.syncErrors = [.ContextClosed(message: "closed")]
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()

    #expect(harness.syncCount == 1)
    #expect(harness.delays == [.seconds(5)])
  }

  @Test("Cancel drops the pending repair and leaves the scheduler usable")
  func cancelPreventsSync() async {
    let harness = SchedulerHarness()
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    scheduler.cancel()
    await drain()
    #expect(harness.syncCount == 0)

    // A cancelled task that finishes late must not forget the repair that replaced it.
    harness.holdsSleeps = true
    scheduler.schedule(after: syncIncomplete)
    await drain()
    scheduler.cancel()
    scheduler.schedule(after: syncIncomplete)
    await drain()
    scheduler.schedule(after: syncIncomplete)
    harness.holdsSleeps = false
    await drain()
    #expect(harness.syncCount == 1)
  }
}

/// Failures that arrive while a repair sync is already running.
extension MLSRealtimeFrameFailureTests {
  @Test("Failures during a running repair sync cause one follow-up pass after it")
  func failureDuringSyncRunsOneFollowUp() async {
    let harness = SchedulerHarness()
    harness.heldSyncs = [1]
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()
    for _ in 0 ..< 5 {
      scheduler.schedule(after: syncIncomplete)
    }
    await drain()
    #expect(harness.syncCount == 1)

    harness.heldSyncs = []
    await drain()
    #expect(harness.syncCount == 2)
    #expect(harness.delays == [.seconds(5), .seconds(5)])
    #expect(harness.mostRunningSyncs == 1)

    scheduler.schedule(after: syncIncomplete)
    await drain()
    #expect(harness.syncCount == 3)
  }

  @Test("A rate-limited failure during a running repair sync delays the follow-up longer")
  func rateLimitedFailureDuringSyncDelaysFollowUp() async {
    let harness = SchedulerHarness()
    harness.heldSyncs = [1]
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()
    scheduler.schedule(after: rateLimited)
    scheduler.schedule(after: syncIncomplete)
    harness.heldSyncs = []
    await drain()

    #expect(harness.syncCount == 2)
    #expect(harness.delays == [.seconds(5), .seconds(60)])
  }

  @Test("The retry of a failed pass covers a failure that arrived during it")
  func retryCoversFailureDuringFailedPass() async {
    let harness = SchedulerHarness()
    harness.heldSyncs = [1]
    harness.syncErrors = [syncIncomplete]
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()
    scheduler.schedule(after: syncIncomplete)
    harness.heldSyncs = []
    await drain()

    #expect(harness.syncCount == 2)
    #expect(harness.delays == [.seconds(5), .seconds(60)])
  }

  @Test("A failure during the last failing pass gets one new repair, then the ladder stops")
  func failureDuringLastPassGetsNewRepair() async {
    let harness = SchedulerHarness()
    harness.heldSyncs = [2]
    harness.syncErrors = Array(repeating: syncIncomplete, count: 8)
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()
    scheduler.schedule(after: syncIncomplete)
    harness.heldSyncs = []
    await drain()

    #expect(harness.syncCount == 4)
    #expect(harness.delays == [.seconds(5), .seconds(60), .seconds(5), .seconds(60)])
  }

  @Test("A repair that follows a rate-limited last pass skips the shortest delay")
  func followUpAfterRateLimitedLastPass() async {
    let harness = SchedulerHarness()
    harness.heldSyncs = [3]
    harness.syncErrors = [rateLimited, rateLimited, rateLimited]
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()
    scheduler.schedule(after: syncIncomplete)
    harness.heldSyncs = []
    await drain()

    #expect(harness.syncCount == 4)
    #expect(harness.delays == [.seconds(5), .seconds(60), .seconds(960), .seconds(60)])
  }

  @Test("Cancel during a running repair sync drops the follow-up")
  func cancelDuringSyncDropsFollowUp() async {
    let harness = SchedulerHarness()
    harness.heldSyncs = [1]
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()
    scheduler.schedule(after: syncIncomplete)
    scheduler.cancel()
    harness.heldSyncs = []
    await drain()

    #expect(harness.syncCount == 1)
    #expect(harness.delays == [.seconds(5)])
  }

  @Test("A closed context drops the follow-up")
  func closedContextDropsFollowUp() async {
    let harness = SchedulerHarness()
    harness.heldSyncs = [1]
    harness.syncErrors = [.ContextClosed(message: "closed")]
    let scheduler = harness.makeScheduler()

    scheduler.schedule(after: syncIncomplete)
    await drain()
    scheduler.schedule(after: syncIncomplete)
    harness.heldSyncs = []
    await drain()

    #expect(harness.syncCount == 1)
    #expect(harness.delays == [.seconds(5)])
  }
}
