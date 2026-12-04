import Foundation
import Testing

@testable import CatbirdMLSCore

/// Regression coverage for the TestFlight 1.0 (343) `0xdead10cc` kill: a background outbox
/// drain was blocked on a network read inside `flushLabyrinthQueueReport` when iOS suspended
/// the app, then committed to the shared SQLCipher database while suspended.
@Suite("Outbox drain stops writing when suspension arrives")
struct OutboxDrainSuspensionTests {
  @Test("A drain in flight when the assertion expires does not write afterwards")
  func inFlightDrainDoesNotWriteAfterExpiry() throws {
    let db = FakeAccountDb()
    let assertions = FakeAssertionProvider()
    let coalescer = OutboxDrainCoalescer()
    let networkReadStarted = DispatchSemaphore(value: 0)
    let networkReadFinishes = DispatchSemaphore(value: 0)
    let passFinished = DispatchSemaphore(value: 0)
    let outcome = LockedBox<OutboxDrainPass.Outcome?>(nil)
    let cutShortSeen = LockedBox(false)

    DispatchQueue.global().async {
      let result = OutboxDrainPass.run(
        assertions: assertions,
        coalescer: coalescer,
        closeStorage: { db.prepareForBackground() }
      ) { wasCutShort in
        // Same shape as the crash: a slow DID / directory read, then a commit of the result.
        networkReadStarted.signal()
        networkReadFinishes.wait()
        db.writeTransaction()
        cutShortSeen.set(wasCutShort())
      }
      outcome.set(result)
      passFinished.signal()
    }

    #expect(networkReadStarted.wait(timeout: .now() + 5) == .success)
    // iOS is about to suspend the app while the drain is still waiting on the network.
    try assertions.expireCurrent()
    #expect(db.isSuspended)
    networkReadFinishes.signal()
    #expect(passFinished.wait(timeout: .now() + 5) == .success)

    #expect(db.committedWrites == 0, "the drain committed to the database after suspension")
    #expect(db.refusedWrites == 1)
    #expect(outcome.value == .expired)
    #expect(cutShortSeen.value)
    #expect(assertions.endCount == 1)
    // No further pass may start until the app resumes.
    #expect(coalescer.requestDrain(isHandleClosed: { false }) == false)
  }

  @Test("A drain that finishes before expiry writes and releases its assertion")
  func completedDrainReleasesAssertion() {
    let db = FakeAccountDb()
    let assertions = FakeAssertionProvider()
    let coalescer = OutboxDrainCoalescer()

    let outcome = OutboxDrainPass.run(
      assertions: assertions,
      coalescer: coalescer,
      closeStorage: { db.prepareForBackground() }
    ) { _ in
      #expect(assertions.activeCount == 1)
      db.writeTransaction()
    }

    #expect(outcome == .completed)
    #expect(db.committedWrites == 1)
    #expect(!db.isSuspended)
    #expect(assertions.endCount == 1)
    #expect(assertions.activeCount == 0)
  }

  @Test("No drain runs when the system refuses the assertion")
  func refusedAssertionSkipsDrain() {
    let db = FakeAccountDb()
    let assertions = FakeAssertionProvider(grants: false)
    var ran = false

    let outcome = OutboxDrainPass.run(
      assertions: assertions,
      coalescer: OutboxDrainCoalescer(),
      closeStorage: { db.prepareForBackground() }
    ) { _ in
      ran = true
      db.writeTransaction()
    }

    #expect(outcome == .notStarted)
    #expect(!ran)
    #expect(db.committedWrites == 0)
  }

  @Test("The ProcessInfo provider grants and releases an assertion without blocking")
  func processInfoProviderRoundTrip() throws {
    let provider = ProcessInfoBackgroundAssertionProvider(grantTimeout: .seconds(5))
    let assertion = try #require(provider.begin(reason: "CatbirdMLSCoreTests") {})
    assertion.end()
    assertion.end()
  }
}

// MARK: - Fakes

/// Models the part of Rust `MlsAccountDb` the fix relies on: `prepare_for_background` sets
/// `suspended` before it takes the connection lock, and `write_tx` refuses once it is set.
private final class FakeAccountDb: @unchecked Sendable {
  private let lock = NSLock()
  private var suspended = false
  private var committed = 0
  private var refused = 0

  var isSuspended: Bool { lock.withLock { suspended } }
  var committedWrites: Int { lock.withLock { committed } }
  var refusedWrites: Int { lock.withLock { refused } }

  func prepareForBackground() {
    lock.withLock { suspended = true }
  }

  func writeTransaction() {
    lock.withLock {
      if suspended {
        refused += 1
      } else {
        committed += 1
      }
    }
  }
}

private final class FakeAssertionProvider: MLSBackgroundAssertionProviding, @unchecked Sendable {
  private let lock = NSLock()
  private let grants: Bool
  private var handlers: [ObjectIdentifier: @Sendable () -> Void] = [:]
  private var current: FakeAssertion?
  private var ended = 0

  init(grants: Bool = true) {
    self.grants = grants
  }

  var endCount: Int { lock.withLock { ended } }
  var activeCount: Int { lock.withLock { handlers.count } }

  func begin(
    reason: String,
    expirationHandler: @escaping @Sendable () -> Void
  ) -> (any MLSBackgroundAssertion)? {
    guard grants else { return nil }
    let assertion = FakeAssertion { [weak self] assertion in self?.didEnd(assertion) }
    lock.withLock {
      handlers[ObjectIdentifier(assertion)] = expirationHandler
      current = assertion
    }
    return assertion
  }

  /// Simulates the system's expiration callback for the most recent assertion.
  func expireCurrent() throws {
    let handler: (@Sendable () -> Void)? = lock.withLock {
      guard let current else { return nil }
      return handlers[ObjectIdentifier(current)]
    }
    try #require(handler != nil, "no assertion was held while the drain ran")
    handler?()
  }

  private func didEnd(_ assertion: FakeAssertion) {
    lock.withLock {
      ended += 1
      handlers[ObjectIdentifier(assertion)] = nil
    }
  }
}

private final class FakeAssertion: MLSBackgroundAssertion, @unchecked Sendable {
  private let lock = NSLock()
  private var isEnded = false
  private let onEnd: (FakeAssertion) -> Void

  init(onEnd: @escaping (FakeAssertion) -> Void) {
    self.onEnd = onEnd
  }

  func end() {
    let first = lock.withLock { () -> Bool in
      defer { isEnded = true }
      return !isEnded
    }
    if first { onEnd(self) }
  }
}

private final class LockedBox<Value>: @unchecked Sendable {
  private let lock = NSLock()
  private var stored: Value

  init(_ value: Value) {
    stored = value
  }

  var value: Value { lock.withLock { stored } }

  func set(_ value: Value) {
    lock.withLock { stored = value }
  }
}
