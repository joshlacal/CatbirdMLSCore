import Foundation

/// Runs a repair sync after a realtime frame could not be applied, so the affected conversation
/// catches up without dropping the socket. At most one repair is pending or running at a time.
@MainActor
final class MLSRealtimeRepairScheduler {
  /// Outlasts the 15-minute maximum inventory deferral in Rust. Only a rate limit is worth it.
  private static let rateLimitDelay: Duration = .seconds(960)
  private static let delays: [Duration] = [.seconds(5), .seconds(60), rateLimitDelay]

  /// State of one scheduled repair. A cancelled repair only ever touches its own.
  private final class Repair {
    var task: Task<Void, Never>?
    var isSyncing = false
    /// A failure arrived during a pass, which may have read past it already.
    var needsFollowUp = false
    var followUpRateLimited = false
  }

  private enum LadderResult {
    case stopped
    case finished(rateLimited: Bool)
  }

  private let sync: @MainActor () async throws -> Void
  private let sleep: (Duration) async throws -> Void
  private var current: Repair?

  init(
    sync: @escaping @MainActor () async throws -> Void,
    sleep: @escaping (Duration) async throws -> Void = { try await Task.sleep(for: $0) }
  ) {
    self.sync = sync
    self.sleep = sleep
  }

  /// Schedules a repair. A pending delay already covers the failure; a running pass may not, so
  /// it is followed by one more repair. A rate-limited failure skips the shortest delay.
  func schedule(after error: Error) {
    let rateLimited = MLSRealtimeStreamController.isRateLimitedError(error)
    if let current {
      if current.isSyncing {
        current.needsFollowUp = true
        current.followUpRateLimited = current.followUpRateLimited || rateLimited
      }
      return
    }
    let repair = Repair()
    current = repair
    repair.task = Task {
      await run(repair, rateLimited: rateLimited)
      // A cancelled task must not clear the one that replaced it.
      if current === repair {
        current = nil
      }
    }
  }

  func cancel() {
    current?.task?.cancel()
    current = nil
  }

  /// Runs the ladder again only if a failure is still uncovered when it ends. Every ladder starts
  /// with a delay, so frames that keep failing cannot cause a tight retry.
  private func run(_ repair: Repair, rateLimited: Bool) async {
    var skipsShortest = rateLimited
    while true {
      let result = await runLadder(repair, Self.delays.dropFirst(skipsShortest ? 1 : 0))
      guard case let .finished(lastRateLimited) = result, repair.needsFollowUp else { return }
      skipsShortest = lastRateLimited || repair.followUpRateLimited
    }
  }

  /// Retries any failed pass once the next short delay has passed, so a brief outage does not
  /// leave the update missing. The longest delay follows only a rate-limited pass.
  private func runLadder(_ repair: Repair, _ delays: ArraySlice<Duration>) async -> LadderResult {
    var rateLimited = false
    for delay in delays {
      if delay == Self.rateLimitDelay, !rateLimited {
        break
      }
      do {
        try await sleep(delay)
        try Task.checkCancellation()
        // This pass covers every failure reported before it starts.
        repair.needsFollowUp = false
        repair.followUpRateLimited = false
        repair.isSyncing = true
        defer { repair.isSyncing = false }
        try await sync()
        try Task.checkCancellation()
        return .finished(rateLimited: false)
      } catch {
        if error is CancellationError || MLSRealtimeStreamController.isContextClosedError(error) {
          return .stopped
        }
        rateLimited = MLSRealtimeStreamController.isRateLimitedError(error)
      }
    }
    return .finished(rateLimited: rateLimited)
  }
}
