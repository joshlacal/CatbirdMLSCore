import Foundation

/// A held request that keeps the process running while background work finishes.
/// `end()` may be called more than once; only the first call releases it.
public protocol MLSBackgroundAssertion: AnyObject, Sendable {
  func end()
}

/// Takes background-execution assertions for MLS storage work.
///
/// iOS suspends an app soon after it leaves the foreground. A suspended process that still
/// holds a SQLite lock in the shared app-group container is killed with `0xdead10cc`, so any
/// work that may write the account database must hold an assertion while it runs and must stop
/// writing when the assertion expires.
public protocol MLSBackgroundAssertionProviding: Sendable {
  /// Returns `nil` when no assertion can be taken (the process is already being suspended).
  /// `expirationHandler` runs at most once, on an arbitrary thread, when the system is about to
  /// suspend the process. The assertion is released after it returns, so it must leave storage
  /// in a state that is safe to suspend with.
  func begin(
    reason: String,
    expirationHandler: @escaping @Sendable () -> Void
  ) -> (any MLSBackgroundAssertion)?
}

/// Default provider: `ProcessInfo.performExpiringActivity`, which works in apps and app
/// extensions on iOS (unlike `UIApplication.beginBackgroundTask`). On macOS, where processes
/// are not suspended this way and the API is unavailable, it grants an assertion that never
/// expires.
public struct ProcessInfoBackgroundAssertionProvider: MLSBackgroundAssertionProviding {
  /// How long `begin` waits for the system to grant or refuse the assertion.
  private let grantTimeout: DispatchTimeInterval

  public init(grantTimeout: DispatchTimeInterval = .seconds(5)) {
    self.grantTimeout = grantTimeout
  }

  public func begin(
    reason: String,
    expirationHandler: @escaping @Sendable () -> Void
  ) -> (any MLSBackgroundAssertion)? {
    #if os(macOS)
    // macOS does not suspend apps with locks held (no `0xdead10cc`), and the API is
    // unavailable there: hold nothing and never expire.
    return NoSuspensionAssertion()
    #else
    let assertion = ExpiringActivityAssertion()
    ProcessInfo.processInfo.performExpiringActivity(withReason: reason) { expired in
      if !expired {
        guard assertion.markGranted() else { return }
        // Returning from this block releases the assertion, so hold it until `end()`.
        assertion.waitUntilEnded()
        return
      }
      // Either the system refused the assertion, or it is about to suspend the process.
      guard assertion.markExpired() else { return }
      expirationHandler()
      assertion.end()
    }
    guard assertion.waitForDecision(timeout: grantTimeout) else {
      assertion.end()
      return nil
    }
    return assertion
    #endif
  }
}

#if os(macOS)
private final class NoSuspensionAssertion: MLSBackgroundAssertion {
  func end() {}
}
#endif

#if !os(macOS)
/// State shared between `performExpiringActivity`'s two callbacks and the caller.
private final class ExpiringActivityAssertion: MLSBackgroundAssertion, @unchecked Sendable {
  private enum State {
    case pending
    case granted
    case refused
    case expired
    case ended
  }

  private let lock = NSLock()
  private var state = State.pending
  private let decided = DispatchSemaphore(value: 0)
  private let released = DispatchSemaphore(value: 0)

  /// Returns `true` when the grant arrived while the caller was still waiting for it.
  func markGranted() -> Bool {
    lock.lock()
    defer { lock.unlock() }
    guard state == .pending else { return false }
    state = .granted
    decided.signal()
    return true
  }

  /// Returns `true` when the expiration handler should run (the assertion was held and not
  /// yet ended). A refusal before any grant wakes the caller with `nil` instead.
  func markExpired() -> Bool {
    lock.lock()
    defer { lock.unlock() }
    switch state {
    case .pending:
      state = .refused
      decided.signal()
      return false
    case .granted:
      state = .expired
      return true
    case .refused, .expired, .ended:
      return false
    }
  }

  func waitForDecision(timeout: DispatchTimeInterval) -> Bool {
    if decided.wait(timeout: .now() + timeout) == .timedOut {
      lock.lock()
      if state == .pending { state = .refused }
      lock.unlock()
    }
    lock.lock()
    defer { lock.unlock() }
    return state == .granted || state == .expired
  }

  func waitUntilEnded() {
    released.wait()
  }

  func end() {
    lock.lock()
    let wasEnded = state == .ended
    state = .ended
    lock.unlock()
    if !wasEnded { released.signal() }
  }
}
#endif

/// Runs one background outbox drain pass so that it cannot write the account database after
/// the process is suspended.
///
/// The drain is one blocking Rust call (`flushLabyrinthQueueReport`). It can spend seconds on
/// network reads (opening a Labyrinth session resolves DID documents and reads the mls-ds
/// directory) and then commit what it learned. `OutboxDrainCoalescer.setSuspended(true)` only
/// stops *new* passes, so without an assertion a pass that started in the foreground, or in a
/// short background window, kept running into suspension and was killed mid-commit
/// (`RUNNINGBOARD 0xdead10cc`, TestFlight 1.0 (343), 2026-12-04).
///
/// The pass now holds a background assertion. When it expires, the handler stops further passes
/// and closes storage (`CatbirdMlsClient.prepareForBackground()`), which first marks the Rust
/// database suspended, so every later write in the pass fails with `ContextClosed`, then waits
/// for any commit already in progress and closes the SQLite handle. Only then is the assertion
/// released.
enum OutboxDrainPass {
  enum Outcome: Equatable {
    /// The drain ran to the end while the assertion was held.
    case completed
    /// No assertion could be taken, so the drain did not run.
    case notStarted
    /// The assertion expired while the drain was running; storage was closed.
    case expired
  }

  static let assertionReason = "CatbirdMLSOutboxDrain"

  /// - Parameters:
  ///   - closeStorage: Suspends and closes the account database. Must return only once no
  ///     write is in progress.
  ///   - drain: The pass itself. Its argument reports whether the assertion has expired, so the
  ///     caller can tell a cut-short pass from a real failure.
  @discardableResult
  static func run(
    assertions: any MLSBackgroundAssertionProviding,
    coalescer: OutboxDrainCoalescer,
    closeStorage: @escaping @Sendable () -> Void,
    drain: (_ wasCutShort: () -> Bool) -> Void
  ) -> Outcome {
    let expired = ExpiryFlag()
    let assertion = assertions.begin(reason: assertionReason) {
      expired.set()
      coalescer.setSuspended(true)
      closeStorage()
    }
    guard let assertion else {
      return .notStarted
    }
    defer { assertion.end() }
    drain { expired.isSet }
    return expired.isSet ? .expired : .completed
  }
}

private final class ExpiryFlag: @unchecked Sendable {
  private let lock = NSLock()
  private var value = false

  var isSet: Bool {
    lock.lock()
    defer { lock.unlock() }
    return value
  }

  func set() {
    lock.lock()
    value = true
    lock.unlock()
  }
}
