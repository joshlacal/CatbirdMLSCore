import Foundation

/// Runs a repair sync after a realtime frame could not be applied, so the affected conversation
/// catches up without dropping the socket. At most one repair is pending at a time.
@MainActor
final class MLSRealtimeRepairScheduler {
  /// Outlasts the 15-minute maximum inventory deferral in Rust. Only a rate limit is worth it.
  private static let rateLimitDelay: Duration = .seconds(960)
  private static let delays: [Duration] = [.seconds(5), .seconds(60), rateLimitDelay]

  private let sync: @MainActor () async throws -> Void
  private let sleep: (Duration) async throws -> Void
  private var task: Task<Void, Never>?
  private var generation = 0

  init(
    sync: @escaping @MainActor () async throws -> Void,
    sleep: @escaping (Duration) async throws -> Void = { try await Task.sleep(for: $0) }
  ) {
    self.sync = sync
    self.sleep = sleep
  }

  /// Schedules a repair unless one is already pending. A rate-limited failure skips the shortest
  /// delay.
  func schedule(after error: Error) {
    guard task == nil else { return }
    let skipped = MLSRealtimeStreamController.isRateLimitedError(error) ? 1 : 0
    let delays = Self.delays.dropFirst(skipped)
    generation += 1
    let scheduled = generation
    task = Task {
      await run(delays)
      // A cancelled task must not clear the one that replaced it.
      if scheduled == generation {
        task = nil
      }
    }
  }

  func cancel() {
    task?.cancel()
    task = nil
  }

  /// Retries any failed pass once the next short delay has passed, so a brief outage does not
  /// leave the update missing. The longest delay follows only a rate-limited pass.
  private func run(_ delays: ArraySlice<Duration>) async {
    var rateLimited = false
    for delay in delays {
      if delay == Self.rateLimitDelay, !rateLimited { return }
      do {
        try await sleep(delay)
        try Task.checkCancellation()
        try await sync()
        return
      } catch {
        if error is CancellationError || MLSRealtimeStreamController.isContextClosedError(error) {
          return
        }
        rateLimited = MLSRealtimeStreamController.isRateLimitedError(error)
      }
    }
  }
}
