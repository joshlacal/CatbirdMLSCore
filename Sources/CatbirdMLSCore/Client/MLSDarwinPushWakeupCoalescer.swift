import CatbirdMLS
import Foundation
import OSLog

/// Coalesces bursts of `blue.catbird.mls.nseDidCommit` Darwin push wakeups into a single-flight
/// background sync with at most one trailing pass, logging any failure via `OSLog`.
///
/// Each full `CatbirdMlsClient.handleDarwinPushWakeup()` pass opens a conversation-inventory
/// session on `mls-ds` (capped at 8 per 15 minutes per device). Unbounded concurrent dispatches
/// during push bursts previously exhausted that budget and triggered 15-minute `RateLimited`
/// lockouts while `try?` silently discarded errors.
final class MLSDarwinPushWakeupCoalescer: @unchecked Sendable {
  private let lock = NSLock()
  private let logger = Logger(subsystem: "blue.catbird", category: "MLSDarwinWakeup")
  private let onFailureObserver: (@Sendable (Error) -> Void)?
  private var isRunning = false
  private var hasTrailingPass = false
  private var isSuspended = false

  init(onFailureObserver: (@Sendable (Error) -> Void)? = nil) {
    self.onFailureObserver = onFailureObserver
  }

  func setSuspended(_ suspended: Bool) {
    lock.lock()
    isSuspended = suspended
    if suspended {
      hasTrailingPass = false
    }
    lock.unlock()
  }

  func schedule(
    on queue: DispatchQueue,
    isHandleClosed: @escaping @Sendable () -> Bool,
    perform: @escaping @Sendable () throws -> Void
  ) {
    let shouldLaunch: Bool = lock.withLock {
      guard !isSuspended, !isHandleClosed() else {
        return false
      }
      if isRunning {
        hasTrailingPass = true
        return false
      }
      isRunning = true
      hasTrailingPass = false
      return true
    }
    guard shouldLaunch else { return }

    queue.async { [self] in
      self.drainPasses(isHandleClosed: isHandleClosed, perform: perform)
    }
  }

  private func drainPasses(
    isHandleClosed: () -> Bool,
    perform: () throws -> Void
  ) {
    while beginPassIfActive(isHandleClosed: isHandleClosed) {
      do {
        try perform()
      } catch {
        recordFailure(error, isHandleClosed: isHandleClosed)
      }
      if !finishPassAndShouldRunTrailing(isHandleClosed: isHandleClosed) {
        return
      }
    }
  }

  private func beginPassIfActive(isHandleClosed: () -> Bool) -> Bool {
    lock.withLock {
      if isSuspended || isHandleClosed() {
        isRunning = false
        hasTrailingPass = false
        return false
      }
      // Wakeups posted before this pass starts are already committed in SQLite.
      hasTrailingPass = false
      return true
    }
  }

  private func finishPassAndShouldRunTrailing(isHandleClosed: () -> Bool) -> Bool {
    lock.withLock {
      if isSuspended || isHandleClosed() || !hasTrailingPass {
        isRunning = false
        hasTrailingPass = false
        return false
      }
      hasTrailingPass = false
      return true
    }
  }

  private func recordFailure(_ error: Error, isHandleClosed: () -> Bool) {
    onFailureObserver?(error)
    let caseName = Self.errorCaseName(error)
    if isHandleClosed() || MLSRealtimeStreamController.isContextClosedError(error) {
      logger.debug(
        "Darwin push wakeup stopped on closed context (case=\(caseName, privacy: .public))"
      )
      return
    }
    let rateLimited = MLSRealtimeStreamController.isRateLimitedError(error)
    let failedConversations = (error as? CatbirdMLS.MlsError)?
      .syncIncompleteConversationIDs?
      .count ?? 0
    logger.error(
      "Darwin push wakeup sync failed (case=\(caseName, privacy: .public), rateLimited=\(rateLimited, privacy: .public), failedConversations=\(failedConversations, privacy: .public)): \(String(describing: error), privacy: .private)"
    )
  }

  static func errorCaseName(_ error: Error) -> String {
    let mirror = Mirror(reflecting: error)
    if mirror.displayStyle == .enum, let label = mirror.children.first?.label {
      return label
    }
    return String(describing: type(of: error))
  }
}
