import CatbirdMLS
import Foundation
import os
import Testing
@testable import CatbirdMLSCore

@Suite("MLS Realtime Stream & Coordinator Helpers")
struct MLSRealtimeStreamAndCoordinatorTests {
  @Test("Parses prebuilt wss:// wsUrl ticket JSON")
  func parsesPrebuiltWsURL() throws {
    let json = """
      {
        "wsUrl": "wss://chat.catbird.blue/xrpc/blue.catbird.chat.subscribeEvents?ticket=tok-123&cursor=42",
        "endpoint": "wss://chat.catbird.blue/xrpc/blue.catbird.chat.subscribeEvents",
        "ticket": "tok-123",
        "cursor": "42",
        "expiresAt": "2026-12-06T23:59:59Z"
      }
      """
    let parsed = try MLSRealtimeSubscriptionTicket.parse(fromJSON: json)
    #expect(parsed.wsURL.scheme == "wss")
    #expect(parsed.wsURL.host == "chat.catbird.blue")
    #expect(parsed.wsURL.query?.contains("ticket=tok-123") == true)
    #expect(parsed.wsURL.query?.contains("cursor=42") == true)
    #expect(parsed.cursor == "42")
    #expect(parsed.expiresAt == "2026-12-06T23:59:59Z")
  }

  @Test("Assembles wss:// URL from endpoint, ticket, and cursor when wsUrl is absent")
  func assemblesFromEndpointAndTicket() throws {
    let json = """
      {
        "endpoint": "wss://chat.catbird.blue/xrpc/blue.catbird.chat.subscribeEvents",
        "ticket": "one-use-xyz",
        "cursor": "99"
      }
      """
    let parsed = try MLSRealtimeSubscriptionTicket.parse(fromJSON: json)
    let components = try #require(URLComponents(url: parsed.wsURL, resolvingAgainstBaseURL: false))
    let items = Dictionary(
      uniqueKeysWithValues: (components.queryItems ?? []).compactMap { item in
        item.value.map { (item.name, $0) }
      }
    )
    #expect(components.scheme == "wss")
    #expect(items["ticket"] == "one-use-xyz")
    #expect(items["cursor"] == "99")
  }

  @Test("Rejects plaintext ws:// and non-websocket schemes unless loopback is explicitly permitted")
  func enforcesWebSocketTransportPolicy() throws {
    let remotePlaintext = """
      {"wsUrl": "ws://chat.catbird.blue/xrpc/blue.catbird.chat.subscribeEvents?ticket=abc"}
      """
    #expect(throws: Error.self) {
      _ = try MLSRealtimeSubscriptionTicket.parse(fromJSON: remotePlaintext, allowLoopbackPlaintext: true)
    }

    let loopbackPlaintext = """
      {"wsUrl": "ws://127.0.0.1:3001/xrpc/blue.catbird.chat.subscribeEvents?ticket=abc"}
      """
    #expect(throws: Error.self) {
      _ = try MLSRealtimeSubscriptionTicket.parse(fromJSON: loopbackPlaintext, allowLoopbackPlaintext: false)
    }
    let allowed = try MLSRealtimeSubscriptionTicket.parse(fromJSON: loopbackPlaintext, allowLoopbackPlaintext: true)
    #expect(allowed.wsURL.host == "127.0.0.1")

    let httpScheme = """
      {"wsUrl": "https://chat.catbird.blue/xrpc/blue.catbird.chat.subscribeEvents?ticket=abc"}
      """
    #expect(throws: Error.self) {
      _ = try MLSRealtimeSubscriptionTicket.parse(fromJSON: httpScheme, allowLoopbackPlaintext: true)
    }
  }

  @Test("Reconnect backoff caps exponentially and backs off 30s immediately on RateLimited")
  @MainActor
  func reconnectDelaySchedule() {
    #expect(MLSRealtimeStreamController.reconnectDelay(consecutiveFailures: 1, isRateLimited: false) == .seconds(1))
    #expect(MLSRealtimeStreamController.reconnectDelay(consecutiveFailures: 2, isRateLimited: false) == .seconds(2))
    #expect(MLSRealtimeStreamController.reconnectDelay(consecutiveFailures: 3, isRateLimited: false) == .seconds(4))
    #expect(MLSRealtimeStreamController.reconnectDelay(consecutiveFailures: 4, isRateLimited: false) == .seconds(8))
    #expect(MLSRealtimeStreamController.reconnectDelay(consecutiveFailures: 5, isRateLimited: false) == .seconds(16))
    #expect(MLSRealtimeStreamController.reconnectDelay(consecutiveFailures: 6, isRateLimited: false) == .seconds(30))
    #expect(MLSRealtimeStreamController.reconnectDelay(consecutiveFailures: 20, isRateLimited: false) == .seconds(30))
    #expect(MLSRealtimeStreamController.reconnectDelay(consecutiveFailures: 1, isRateLimited: true) == .seconds(30))
  }

  @Test("Immediate first-frame failures back off exponentially without resetting on socket open")
  func immediateFirstFrameFailuresBackOffExponentially() {
    var backoff = MLSRealtimeReconnectBackoff()

    // Socket connects, then first frame fails decode after 0.4s -> must escalate 1s -> 2s -> 4s -> 8s -> 16s -> 30s.
    let expected: [Duration] = [.seconds(1), .seconds(2), .seconds(4), .seconds(8), .seconds(16), .seconds(30), .seconds(30)]
    for (idx, expectedDelay) in expected.enumerated() {
      let delay = backoff.recordFailure(connectedFor: .milliseconds(400), isRateLimited: false)
      #expect(delay == expectedDelay)
      #expect(backoff.consecutiveFailures == idx + 1)
    }

    // A frame that decodes & applies cleanly resets the backoff counter.
    backoff.recordHealthyFrame()
    #expect(backoff.consecutiveFailures == 0)
    #expect(backoff.recordFailure(connectedFor: .milliseconds(200), isRateLimited: false) == .seconds(1))

    // Escalate again, then stay cleanly open for >= 10s before an unrelated network drop -> resets to 1s.
    #expect(backoff.recordFailure(connectedFor: .milliseconds(200), isRateLimited: false) == .seconds(2))
    #expect(backoff.recordFailure(connectedFor: .milliseconds(200), isRateLimited: false) == .seconds(4))
    #expect(backoff.recordFailure(connectedFor: .seconds(12), isRateLimited: false) == .seconds(1))
    #expect(backoff.consecutiveFailures == 1)
  }

  @Test("OutboxDrainCoalescer suppresses repeated drains during missing #atproto_kem cooldown")
  func missingAtprotoKemCooldownSuppression() {
    let coalescer = OutboxDrainCoalescer()
    let t0: UInt64 = 10_000_000_000
    #expect(!coalescer.isMissingAtprotoKemSuppressed(nowUptimeNs: t0))

    coalescer.suppressMissingAtprotoKem(forSeconds: 600, nowUptimeNs: t0)
    #expect(coalescer.isMissingAtprotoKemSuppressed(nowUptimeNs: t0 + 1_000_000_000))
    #expect(coalescer.isMissingAtprotoKemSuppressed(nowUptimeNs: t0 + 599_000_000_000))
    #expect(!coalescer.isMissingAtprotoKemSuppressed(nowUptimeNs: t0 + 600_000_000_000))

    coalescer.suppressMissingAtprotoKem(forSeconds: 600, nowUptimeNs: t0)
    coalescer.clearMissingAtprotoKemSuppression()
    #expect(!coalescer.isMissingAtprotoKemSuppressed(nowUptimeNs: t0 + 1))

    #expect(MLSClientCoordinator.isMissingAtprotoKemError(
      CatbirdMLS.MlsError.OperationNotSupported(message: "Operation not supported: LabyrinthMissingAtprotoKem")
    ))
    #expect(MLSClientCoordinator.isMissingAtprotoKemMessage("native_space_writer_missing_atproto_kem"))
    #expect(!MLSClientCoordinator.isMissingAtprotoKemMessage("RateLimited"))
  }

  @Test("MLSKeyPackageReplenishmentPolicy sizes automatic and forced batches within server limits")
  func keyPackageReplenishmentPolicySizing() {
    // Exhausted or low-water devices top up to default target (20).
    #expect(MLSKeyPackageReplenishmentPolicy.uploadCount(available: 0) == 20)
    #expect(MLSKeyPackageReplenishmentPolicy.uploadCount(available: 4) == 16)
    #expect(MLSKeyPackageReplenishmentPolicy.uploadCount(available: 9) == 11)

    // At or above low-water threshold (10) -> automatic pass uploads 0.
    #expect(MLSKeyPackageReplenishmentPolicy.uploadCount(available: 10) == 0)
    #expect(MLSKeyPackageReplenishmentPolicy.uploadCount(available: 25) == 0)

    // Forced pass tops up to custom target and honors minimum fresh batch when already full.
    #expect(MLSKeyPackageReplenishmentPolicy.uploadCount(
      available: 4,
      lowWaterThreshold: 25,
      targetCount: 25,
      force: true,
      minimumUploadCountWhenForced: 4
    ) == 21)
    #expect(MLSKeyPackageReplenishmentPolicy.uploadCount(
      available: 25,
      lowWaterThreshold: 25,
      targetCount: 25,
      force: true,
      minimumUploadCountWhenForced: 4
    ) == 4)

    // Batch size never exceeds Rust's single-request cap (32).
    #expect(MLSKeyPackageReplenishmentPolicy.uploadCount(
      available: 0,
      lowWaterThreshold: 50,
      targetCount: 50,
      force: true,
      minimumUploadCountWhenForced: 4
    ) == 32)
  }

  @Test("MLSKeyPackageReplenishmentCoalescer coalesces bursts, enforces cooldown, and lets forced passes bypass cooldown")
  @MainActor
  func keyPackageReplenishmentCoalescingAndCooldown() async throws {
    @MainActor
    final class FakeHarness {
      var clockNow = ContinuousClock.now
      var serverCount: UInt64 = 0
      var fetchCalls = 0
      var uploadCalls: [UInt32] = []
    }
    let state = FakeHarness()
    let coalescer = MLSKeyPackageReplenishmentCoalescer(now: { state.clockNow })

    // 1. Two concurrent non-forced callers coalesce into a single upload pass.
    let firstTask = Task { @MainActor in
      try await coalescer.ensureReplenished(
        lowWaterThreshold: 10,
        targetCount: 20,
        cooldown: .seconds(60),
        force: false,
        minimumUploadCountWhenForced: 0,
        isPendingApproval: { false },
        fetchAvailableCount: {
          state.fetchCalls += 1
          try? await Task.sleep(for: .milliseconds(20))
          return state.serverCount
        },
        replenish: { count in
          state.uploadCalls.append(count)
          state.serverCount += UInt64(count)
          return count
        }
      )
    }
    let secondTask = Task { @MainActor in
      try await coalescer.ensureReplenished(
        lowWaterThreshold: 10,
        targetCount: 20,
        cooldown: .seconds(60),
        force: false,
        minimumUploadCountWhenForced: 0,
        isPendingApproval: { false },
        fetchAvailableCount: {
          state.fetchCalls += 1
          return state.serverCount
        },
        replenish: { count in
          state.uploadCalls.append(count)
          state.serverCount += UInt64(count)
          return count
        }
      )
    }

    let r1 = try await firstTask.value
    let r2 = try await secondTask.value
    #expect(r1 == r2)
    #expect(r1 == MLSKeyPackageReplenishmentResult(
      availableBefore: 0,
      uploadedCount: 20,
      availableAfter: 20,
      skippedByCooldown: false
    ))
    #expect(state.uploadCalls == [20])
    #expect(state.fetchCalls == 2) // 1 before + 1 after

    // 2. Immediate follow-up automatic call within cooldown skips network completely.
    state.clockNow = state.clockNow.advanced(by: .seconds(15))
    let cooled = try await coalescer.ensureReplenished(
      lowWaterThreshold: 10,
      targetCount: 20,
      cooldown: .seconds(60),
      force: false,
      minimumUploadCountWhenForced: 0,
      isPendingApproval: { false },
      fetchAvailableCount: {
        state.fetchCalls += 1
        return state.serverCount
      },
      replenish: { count in
        state.uploadCalls.append(count)
        return count
      }
    )
    #expect(cooled.skippedByCooldown)
    #expect(cooled.availableAfter == 20)
    #expect(state.fetchCalls == 2)
    #expect(state.uploadCalls == [20])

    // 3. Forced call bypasses cooldown and uploads a fresh batch.
    state.serverCount = 4
    let forced = try await coalescer.ensureReplenished(
      lowWaterThreshold: 25,
      targetCount: 25,
      cooldown: .seconds(60),
      force: true,
      minimumUploadCountWhenForced: 4,
      isPendingApproval: { false },
      fetchAvailableCount: {
        state.fetchCalls += 1
        return state.serverCount
      },
      replenish: { count in
        state.uploadCalls.append(count)
        state.serverCount += UInt64(count)
        return count
      }
    )
    #expect(!forced.skippedByCooldown)
    #expect(forced.availableBefore == 4)
    #expect(forced.uploadedCount == 21)
    #expect(forced.availableAfter == 25)
    #expect(state.uploadCalls == [20, 21])

    // 4. After cooldown elapses and inventory drops below low-water again, automatic pass replenishes.
    state.clockNow = state.clockNow.advanced(by: .seconds(61))
    state.serverCount = 2
    let afterCooldown = try await coalescer.ensureReplenished(
      lowWaterThreshold: 10,
      targetCount: 20,
      cooldown: .seconds(60),
      force: false,
      minimumUploadCountWhenForced: 0,
      isPendingApproval: { false },
      fetchAvailableCount: {
        state.fetchCalls += 1
        return state.serverCount
      },
      replenish: { count in
        state.uploadCalls.append(count)
        state.serverCount += UInt64(count)
        return count
      }
    )
    #expect(!afterCooldown.skippedByCooldown)
    #expect(afterCooldown.availableBefore == 2)
    #expect(afterCooldown.uploadedCount == 18)
    #expect(afterCooldown.availableAfter == 20)
    #expect(state.uploadCalls == [20, 21, 18])

    // 5. Pending-approval device skips upload cleanly without calling replenish.
    state.clockNow = state.clockNow.advanced(by: .seconds(61))
    let pending = try await coalescer.ensureReplenished(
      lowWaterThreshold: 10,
      targetCount: 20,
      cooldown: .seconds(60),
      force: false,
      minimumUploadCountWhenForced: 0,
      isPendingApproval: { true },
      fetchAvailableCount: {
        state.fetchCalls += 1
        return 0
      },
      replenish: { count in
        state.uploadCalls.append(count)
        return count
      }
    )
    #expect(pending.uploadedCount == 0)
    #expect(state.uploadCalls == [20, 21, 18])
  }

  @Test("awaitOneShotPing absorbs duplicate URLSession sendPing callbacks without crashing")
  func awaitOneShotPingAbsorbsDuplicateCallbacks() async {
    // 1. Synchronous double-callback (error then nil): returns first outcome (true), never traps.
    let failedResult = await MLSRealtimeStreamController.awaitOneShotPing { completion in
      completion(URLError(.networkConnectionLost))
      completion(nil)
      completion(URLError(.cancelled))
    }
    #expect(failedResult == true)

    // 2. Async double-callback (nil then delayed error, matching socket close mid-pong).
    let captured = OSAllocatedUnfairLock<(@Sendable (Error?) -> Void)?>(initialState: nil)
    let okResult = await MLSRealtimeStreamController.awaitOneShotPing { completion in
      captured.withLock { $0 = completion }
      DispatchQueue.global().async {
        completion(nil)
        completion(URLError(.cancelled))
      }
    }
    #expect(okResult == false)

    // Even a late third invocation after awaitOneShotPing has returned is a safe no-op.
    captured.withLock { $0 }?(URLError(.timedOut))
  }

  @Test("awaitOneShotPing terminates cleanly on task cancellation without leaking continuation")
  func awaitOneShotPingHandlesCancellationWithoutLeak() async {
    let captured = OSAllocatedUnfairLock<(@Sendable (Error?) -> Void)?>(initialState: nil)
    let pingStarted = OSAllocatedUnfairLock(initialState: false)

    // 1. Mid-flight cancellation when sendPing never invokes its handler (and fires late after cancel).
    let inFlightTask = Task {
      await MLSRealtimeStreamController.awaitOneShotPing { completion in
        captured.withLock { $0 = completion }
        pingStarted.withLock { $0 = true }
      }
    }

    while !pingStarted.withLock({ $0 }) {
      try? await Task.sleep(for: .milliseconds(5))
    }
    inFlightTask.cancel()
    let cancelledResult = await inFlightTask.value
    #expect(cancelledResult == true)

    // Late duplicate callbacks arriving after cancellation must be absorbed without crashing.
    if let lateCompletion = captured.withLock({ $0 }) {
      lateCompletion(URLError(.cancelled))
      lateCompletion(nil)
    }

    // 2. Pre-cancelled task resolves immediately without invoking `send` or leaking.
    let sendInvoked = OSAllocatedUnfairLock(initialState: false)
    let preCancelledTask = Task {
      try? await Task.sleep(for: .milliseconds(50))
      return await MLSRealtimeStreamController.awaitOneShotPing { completion in
        sendInvoked.withLock { $0 = true }
        completion(nil)
      }
    }
    preCancelledTask.cancel()
    let preCancelledResult = await preCancelledTask.value
    #expect(preCancelledResult == true)
    let didInvokeSend = sendInvoked.withLock { $0 }
    #expect(!didInvokeSend)
  }
}
