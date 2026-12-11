import Foundation

/// Runs a blocking FFI callback on its own OS thread, the way Rust (through UniFFI) calls
/// `PetrelPlatformTransport` in production, and returns its result to async test code.
///
/// Do not block a Swift task (`Task.detached`, a task-group child) or a GCD worker on a
/// synchronous transport call instead. The cooperative pool has one thread per CPU core and GCD
/// caps constrained workers at five per core, while the transport completes its call on those
/// same pools (the auth bridge `Task`, the `URLSession` delegate queue). Enough blocked callers
/// then starve the work they wait for, so the test passes or times out depending on the host's
/// core count: green on a 16-core Mac, `503`/"timed out" on a 3-core CI runner.
func callFromForeignThread<T: Sendable>(_ body: @escaping @Sendable () throws -> T) async throws -> T {
  try await withCheckedThrowingContinuation { continuation in
    Thread {
      continuation.resume(with: Result { try body() })
    }.start()
  }
}
