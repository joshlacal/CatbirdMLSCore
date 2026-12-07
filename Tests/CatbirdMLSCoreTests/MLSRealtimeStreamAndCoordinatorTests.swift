import CatbirdMLS
import Foundation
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
}
