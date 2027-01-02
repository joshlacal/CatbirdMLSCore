import CatbirdNetGuard
import Dispatch
import Foundation
import Testing
#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

@Suite("CatbirdNetGuard Session Invalidation Safety", .serialized)
struct CatbirdNetGuardInvalidationTests {
  private final class AtomicCounter: @unchecked Sendable {
    private let lock = NSLock()
    private var count = 0

    @discardableResult
    func increment() -> Int {
      lock.withLock {
        count += 1
        return count
      }
    }

    var value: Int {
      lock.withLock { count }
    }
  }

  private actor FirstChunkGate {
    private var opened = false
    private var waiter: CheckedContinuation<Void, Never>?

    func open() {
      opened = true
      waiter?.resume()
      waiter = nil
    }

    func wait() async {
      if opened {
        return
      }
      await withCheckedContinuation { continuation in
        if opened {
          continuation.resume()
        } else {
          waiter = continuation
        }
      }
    }
  }

  @Test("Invalidated session fails fast with URLError.cancelled before running DNS resolution")
  func invalidatedSessionSkipsDNSAndIsIdempotent() async throws {
    let resolverCalls = AtomicCounter()
    let guards = NetGuardSessionGuards(
      resolver: .sync { _ in
        resolverCalls.increment()
        return [.v4(NetGuardIPv4Address(bytes: [93, 184, 216, 34]))]
      },
      peerObserver: { _ in [NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "93.184.216.34")] },
      metricsTimeout: 0.5
    )
    let session = NetGuardBoundedSession(protocolClasses: [NetGuardStubProtocol.self], guards: guards)
    session.invalidateAndCancel()
    // Second call must be a safe no-op.
    session.invalidateAndCancel()

    let request = try URLRequest(url: #require(URL(string: "https://never-resolved.example/data")))
    let policy = NetGuardHTTPRequestPolicy(maximumBytes: 1024)

    do {
      _ = try await session.perform(request, policy: policy)
      Issue.record("Expected cancelled error on async perform")
    } catch let NetGuardHTTPFetchError.underlying(error) {
      #expect((error as? URLError)?.code == .cancelled)
    }

    let syncResult: Result<NetGuardHTTPResponse, any Error> = await withCheckedContinuation { continuation in
      DispatchQueue.global().async {
        continuation.resume(returning: Result {
          try session.performSync(request, policy: policy, timeoutSeconds: 2)
        })
      }
    }
    do {
      _ = try syncResult.get()
      Issue.record("Expected cancelled error on performSync")
    } catch let NetGuardHTTPFetchError.underlying(error) {
      #expect((error as? URLError)?.code == .cancelled)
    }

    #expect(resolverCalls.value == 0)
  }

  private func executeAsyncOrCancelled(
    session: NetGuardBoundedSession,
    request: URLRequest,
    policy: NetGuardHTTPRequestPolicy
  ) async -> Bool {
    do {
      let response = try await session.perform(request, policy: policy)
      return response.response.statusCode == 200
    } catch let NetGuardHTTPFetchError.underlying(error) {
      return (error as? URLError)?.code == .cancelled
    } catch {
      return false
    }
  }

  private func executeSyncOrCancelled(
    session: NetGuardBoundedSession,
    request: URLRequest,
    policy: NetGuardHTTPRequestPolicy
  ) async -> Bool {
    await withCheckedContinuation { continuation in
      DispatchQueue.global().async {
        do {
          let response = try session.performSync(request, policy: policy, timeoutSeconds: 2)
          continuation.resume(returning: response.response.statusCode == 200)
        } catch let NetGuardHTTPFetchError.underlying(error) {
          continuation.resume(returning: (error as? URLError)?.code == .cancelled)
        } catch {
          continuation.resume(returning: false)
        }
      }
    }
  }

  @Test("Concurrent perform and performSync racing invalidateAndCancel never hang or throw ObjC exceptions")
  func concurrentRequestsRacingInvalidationCompleteOrCancelCleanly() async throws {
    NetGuardStubProtocol.install(
      host: "race-invalidation.example",
      route: .body(mime: "application/json", chunks: [Data("{\"ok\":true}".utf8)])
    )
    let guards = NetGuardSessionGuards(
      resolver: .sync { _ in [.v4(NetGuardIPv4Address(bytes: [93, 184, 216, 34]))] },
      peerObserver: { _ in [NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "93.184.216.34")] },
      metricsTimeout: 0.2
    )
    let request = try URLRequest(url: #require(URL(string: "https://race-invalidation.example/ping")))
    let policy = NetGuardHTTPRequestPolicy(maximumBytes: 1024, totalTimeout: 2)

    for _ in 0 ..< 8 {
      let session = NetGuardBoundedSession(protocolClasses: [NetGuardStubProtocol.self], guards: guards)
      await withTaskGroup(of: Bool.self) { group in
        for index in 0 ..< 16 {
          if index == 6 {
            group.addTask {
              session.invalidateAndCancel()
              return true
            }
          }
          if index.isMultiple(of: 2) {
            group.addTask { await executeAsyncOrCancelled(session: session, request: request, policy: policy) }
          } else {
            group.addTask { await executeSyncOrCancelled(session: session, request: request, policy: policy) }
          }
        }
        for await cleanOutcome in group {
          #expect(cleanOutcome)
        }
      }
    }
  }

  @Test("Direct underlyingSession invalidation drains stalled requests and rejects subsequent tasks")
  func directUnderlyingSessionInvalidationMarksBoundedSessionInvalid() async throws {
    let gate = FirstChunkGate()
    NetGuardStubProtocol.install(
      host: "direct-invalidate.example",
      route: .stalledAfterFirstChunk(
        mime: "application/octet-stream",
        firstChunk: Data([1, 2, 3, 4]),
        onFirstChunk: { Task { await gate.open() } }
      )
    )
    let guards = NetGuardSessionGuards(
      resolver: .sync { _ in [.v4(NetGuardIPv4Address(bytes: [93, 184, 216, 34]))] },
      peerObserver: { _ in [NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "93.184.216.34")] },
      metricsTimeout: 0.2
    )
    let session = NetGuardBoundedSession(protocolClasses: [NetGuardStubProtocol.self], guards: guards)
    let request = try URLRequest(url: #require(URL(string: "https://direct-invalidate.example/stream")))
    let policy = NetGuardHTTPRequestPolicy(maximumBytes: 1024)

    let stalledTask = Task {
      try await session.perform(request, policy: policy)
    }

    await gate.wait()
    session.underlyingSession.invalidateAndCancel()

    do {
      _ = try await stalledTask.value
      Issue.record("Expected in-flight task to fail with cancelled error")
    } catch let NetGuardHTTPFetchError.underlying(error) {
      #expect((error as? URLError)?.code == .cancelled)
    }

    // Wait briefly for didBecomeInvalidWithError delegate callback to mark session invalid.
    #if canImport(Darwin)
      _ = await session.underlyingSession.allTasks
    #endif
    try await Task.sleep(for: .milliseconds(25))

    do {
      _ = try await session.perform(request, policy: policy)
      Issue.record("Expected subsequent perform after underlying invalidation to throw cancelled")
    } catch let NetGuardHTTPFetchError.underlying(error) {
      #expect((error as? URLError)?.code == .cancelled)
    }
  }
}
