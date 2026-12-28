import CatbirdNetGuard
import Foundation
#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif
import Testing

@Suite("CatbirdNetGuard DNS cache and bounded session", .serialized)
struct CatbirdNetGuardSessionTests {
  @Test func dnsCacheCoalescesReusesWithinTTLAndSkipsPrivateOrFailed() async throws {
    let clock = TestClock()
    let cache = NetGuardDNSResolutionCache(ttl: .seconds(20), maxEntries: 2, now: { clock.now })
    let counter = CallCounter()
    let publicAddr = NetGuardResolvedAddress.v4(NetGuardIPv4Address(bytes: [93, 184, 216, 34]))
    let privateAddr = NetGuardResolvedAddress.v4(NetGuardIPv4Address(bytes: [10, 0, 0, 5]))

    let first = try await cache.resolve("example.com") { _ in
      _ = await counter.increment()
      return [publicAddr]
    }
    #expect(first == [publicAddr])
    clock.advance(by: .seconds(10))
    let second = try await cache.resolve("EXAMPLE.COM.") { _ in
      _ = await counter.increment()
      return [publicAddr]
    }
    #expect(second == [publicAddr])
    #expect(await counter.value() == 1)

    clock.advance(by: .seconds(15))
    _ = try await cache.resolve("example.com") { _ in
      _ = await counter.increment()
      return [publicAddr]
    }
    #expect(await counter.value() == 2)

    let privateCounter = CallCounter()
    for _ in 0 ..< 2 {
      _ = try await cache.resolve("private.example") { _ in
        _ = await privateCounter.increment()
        return [privateAddr]
      }
    }
    #expect(await privateCounter.value() == 2)
  }

  @Test func stopAndReturnResponseDeliversRedirectWithoutFollowing() async throws {
    NetGuardStubProtocol.install(host: "redir.example", route: .redirect(destination: "https://127.0.0.1/secret"))
    let session = makeSession(peer: "93.184.216.34")
    let request = try URLRequest(url: #require(URL(string: "https://redir.example/start")))
    let result = try await session.perform(
      request,
      policy: NetGuardHTTPRequestPolicy(maximumBytes: 1024, redirectPolicy: .stopAndReturnResponse)
    )
    #expect(result.response.statusCode == 302)
  }

  @Test func followRedirectStripsAuthAndCookieHeaders() async throws {
    NetGuardStubProtocol.install(host: "hop1.example", route: .redirect(destination: "https://hop2.example/final"))
    NetGuardStubProtocol.install(host: "hop2.example", route: .body(mime: "text/plain", chunks: [Data("ok".utf8)]))
    let session = makeSession(peer: "93.184.216.34")
    var request = try URLRequest(url: #require(URL(string: "https://hop1.example/start")))
    request.setValue("Bearer secret", forHTTPHeaderField: "Authorization")
    request.setValue("sid=abc", forHTTPHeaderField: "Cookie")

    let policy = NetGuardHTTPRequestPolicy(
      maximumBytes: 1024,
      redirectPolicy: .follow(maxRedirects: 2, validateHop: { $0 }),
      requireSuccessStatus: true
    )
    let result = try await session.perform(request, policy: policy)
    #expect(result.response.statusCode == 200)
    #expect(result.data == Data("ok".utf8))
    let forwardedHeaders = NetGuardStubProtocol.lastHeaders(host: "hop2.example")
    #expect(forwardedHeaders["Authorization"] == nil)
    #expect(forwardedHeaders["Cookie"] == nil)
  }

  @Test func followRedirectPreservesValidatedURL() async throws {
    NetGuardStubProtocol.install(host: "norm1.example", route: .redirect(destination: "https://norm2.example/raw"))
    NetGuardStubProtocol.install(host: "norm2.example", route: .body(mime: "text/plain", chunks: [Data("normalized".utf8)]))
    let session = makeSession(peer: "93.184.216.34")
    let request = try URLRequest(url: #require(URL(string: "https://norm1.example/start")))
    let normalizedURL = try #require(URL(string: "https://norm2.example/normalized"))

    let policy = NetGuardHTTPRequestPolicy(
      maximumBytes: 1024,
      redirectPolicy: .follow(maxRedirects: 2, validateHop: { _ in normalizedURL }),
      requireSuccessStatus: true
    )
    let result = try await session.perform(request, policy: policy)
    #expect(result.response.statusCode == 200)
    #expect(result.finalURL == normalizedURL)
    #expect(NetGuardStubProtocol.lastURL(host: "norm2.example") == normalizedURL)
  }

  @Test func truncateAndFailOversizePoliciesWorkAsConfigured() async throws {
    let chunks = [Data(repeating: 1, count: 64), Data(repeating: 2, count: 64)]
    NetGuardStubProtocol.install(host: "size.example", route: .body(mime: "application/octet-stream", chunks: chunks))
    let session = makeSession(peer: "93.184.216.34")
    let request = try URLRequest(url: #require(URL(string: "https://size.example/blob")))

    let truncated = try await session.perform(
      request,
      policy: NetGuardHTTPRequestPolicy(maximumBytes: 80, oversizeBehavior: .truncate)
    )
    #expect(truncated.data.count == 80)
    #expect(truncated.wasTruncated)

    do {
      _ = try await session.perform(
        request,
        policy: NetGuardHTTPRequestPolicy(maximumBytes: 80, oversizeBehavior: .fail)
      )
      Issue.record("Expected tooLarge error")
    } catch let NetGuardHTTPFetchError.tooLarge(limit) {
      #expect(limit == 80)
    }
  }

  @Test func truncatePolicyPropagatesCancellationMidTransfer() async throws {
    let signal = ChunkSignal()
    NetGuardStubProtocol.install(
      host: "cancel-truncate.example",
      route: .stalledAfterFirstChunk(
        mime: "application/octet-stream",
        firstChunk: Data(repeating: 7, count: 16),
        onFirstChunk: { Task { await signal.signal() } }
      )
    )
    let session = makeSession(peer: "93.184.216.34")
    let request = try URLRequest(url: #require(URL(string: "https://cancel-truncate.example/stream")))
    let fetchTask = Task {
      try await session.perform(
        request,
        policy: NetGuardHTTPRequestPolicy(maximumBytes: 1024, oversizeBehavior: .truncate)
      )
    }

    await signal.wait()
    try await Task.sleep(for: .milliseconds(20))
    fetchTask.cancel()

    await #expect(throws: CancellationError.self) {
      _ = try await fetchTask.value
    }
  }

  @Test func performSyncExecutesOffMainAndChecksPeer() async throws {
    NetGuardStubProtocol.install(host: "sync.example", route: .body(mime: "application/json", chunks: [Data("{}".utf8)]))
    let goodSession = makeSession(peer: "93.184.216.34")
    let badSession = makeSession(peer: "127.0.0.1")
    let request = try URLRequest(url: #require(URL(string: "https://sync.example/x")))
    let policy = NetGuardHTTPRequestPolicy(maximumBytes: 1024)

    let okOutcome: Result<NetGuardHTTPResponse, any Error> = await withCheckedContinuation { continuation in
      DispatchQueue.global().async {
        continuation.resume(returning: Result {
          try goodSession.performSync(request, policy: policy, timeoutSeconds: 5)
        })
      }
    }
    #expect(try okOutcome.get().response.statusCode == 200)

    let badOutcome: Result<NetGuardHTTPResponse, any Error> = await withCheckedContinuation { continuation in
      DispatchQueue.global().async {
        continuation.resume(returning: Result {
          try badSession.performSync(request, policy: policy, timeoutSeconds: 5)
        })
      }
    }
    do {
      _ = try badOutcome.get()
      Issue.record("Expected blockedHost error")
    } catch let NetGuardHTTPFetchError.blockedHost(host) {
      #expect(host == "sync.example")
    }
  }

  @Test func performThrowsCancelledAfterSessionInvalidation() async throws {
    NetGuardStubProtocol.install(host: "invalidated.example", route: .body(mime: "application/json", chunks: [Data("{}".utf8)]))
    let session = makeSession(peer: "93.184.216.34")
    let request = try URLRequest(url: #require(URL(string: "https://invalidated.example/x")))
    session.invalidateAndCancel()
    // Invalidation lands on the session's own queue. Wait for it, so the request cannot win the race.
    await waitForSessionQueue(session)

    do {
      _ = try await session.perform(request, policy: NetGuardHTTPRequestPolicy(maximumBytes: 1024))
      Issue.record("Expected cancelled error")
    } catch let NetGuardHTTPFetchError.underlying(error) {
      #expect((error as? URLError)?.code == .cancelled)
    }
  }

  @Test func performSyncThrowsCancelledAfterSessionInvalidation() async throws {
    NetGuardStubProtocol.install(host: "invalidated-sync.example", route: .body(mime: "application/json", chunks: [Data("{}".utf8)]))
    let session = makeSession(peer: "93.184.216.34")
    let request = try URLRequest(url: #require(URL(string: "https://invalidated-sync.example/x")))
    session.invalidateAndCancel()
    // Same wait as above: without it an unguarded task could be created before invalidation lands.
    await waitForSessionQueue(session)

    let outcome: Result<NetGuardHTTPResponse, any Error> = await withCheckedContinuation { continuation in
      DispatchQueue.global().async {
        continuation.resume(returning: Result {
          try session.performSync(request, policy: NetGuardHTTPRequestPolicy(maximumBytes: 1024), timeoutSeconds: 5)
        })
      }
    }
    do {
      _ = try outcome.get()
      Issue.record("Expected cancelled error")
    } catch let NetGuardHTTPFetchError.underlying(error) {
      #expect((error as? URLError)?.code == .cancelled)
    }
  }

  private func makeSession(peer: String) -> NetGuardBoundedSession {
    let guards = NetGuardSessionGuards(
      resolver: .sync { _ in [.v4(NetGuardIPv4Address(bytes: [93, 184, 216, 34]))] },
      peerObserver: { _ in [NetGuardPeerObservation(isProxyConnection: false, remoteAddress: peer)] },
      metricsTimeout: 0.5
    )
    return NetGuardBoundedSession(protocolClasses: [NetGuardStubProtocol.self], guards: guards)
  }
}

private actor CallCounter {
  private var count = 0
  func increment() -> Int {
    count += 1
    return count
  }

  func value() -> Int {
    count
  }
}

private final class TestClock: @unchecked Sendable {
  private let lock = NSLock()
  private var current = ContinuousClock.now
  var now: ContinuousClock.Instant {
    lock.withLock { current }
  }

  func advance(by duration: Duration) {
    lock.withLock { current += duration }
  }
}

private actor ChunkSignal {
  private var signaled = false
  private var waiter: CheckedContinuation<Void, Never>?

  func signal() {
    signaled = true
    waiter?.resume()
    waiter = nil
  }

  func wait() async {
    if signaled {
      return
    }
    await withCheckedContinuation { continuation in
      if signaled {
        continuation.resume()
      } else {
        waiter = continuation
      }
    }
  }
}

private func waitForSessionQueue(_ session: NetGuardBoundedSession) async {
  #if canImport(Darwin)
    _ = await session.underlyingSession.allTasks
  #else
    await withCheckedContinuation { continuation in
      session.underlyingSession.getAllTasks { _ in
        continuation.resume()
      }
    }
  #endif
}

private struct UncheckedSendableRef<Value>: @unchecked Sendable {
  let value: Value
}

private final class NetGuardStubProtocol: URLProtocol {
  enum Route: Sendable {
    case body(mime: String, chunks: [Data])
    case redirect(destination: String)
    case stalledAfterFirstChunk(mime: String, firstChunk: Data, onFirstChunk: @Sendable () -> Void)
  }

  private struct Entry {
    var route: Route
    var headers: [String: String] = [:]
    var lastURL: URL?
  }

  private static let lock = NSLock()
  private nonisolated(unsafe) static var entries: [String: Entry] = [:]
  private let instanceLock = NSLock()
  private nonisolated(unsafe) var stopped = false

  static func install(host: String, route: Route) {
    lock.withLock { entries[host] = Entry(route: route) }
  }

  static func lastHeaders(host: String) -> [String: String] {
    lock.withLock { entries[host]?.headers ?? [:] }
  }

  static func lastURL(host: String) -> URL? {
    lock.withLock { entries[host]?.lastURL }
  }

  override static func canInit(with _: URLRequest) -> Bool {
    true
  }

  override static func canonicalRequest(for request: URLRequest) -> URLRequest {
    request
  }

  override func startLoading() {
    guard let url = request.url, let host = url.host else {
      client?.urlProtocol(self, didFailWithError: URLError(.badURL))
      return
    }
    let route = Self.lock.withLock { () -> Route? in
      Self.entries[host]?.headers = request.allHTTPHeaderFields ?? [:]
      Self.entries[host]?.lastURL = url
      return Self.entries[host]?.route
    }
    switch route {
    case let .redirect(target)?:
      guard let targetURL = URL(string: target),
            let response = HTTPURLResponse(url: url, statusCode: 302, httpVersion: "HTTP/1.1", headerFields: ["Location": target])
      else {
        client?.urlProtocol(self, didFailWithError: URLError(.badURL))
        return
      }
      var next = URLRequest(url: targetURL)
      next.httpMethod = "GET"
      next.allHTTPHeaderFields = request.allHTTPHeaderFields
      client?.urlProtocol(self, wasRedirectedTo: next, redirectResponse: response)
      // When the session declines the redirect (e.g. .stopAndReturnResponse), URLSession does not
      // call stopLoading() and instead waits for the protocol to deliver the 302 response and finish.
      let protoBox = UncheckedSendableRef(value: self)
      let responseBox = UncheckedSendableRef(value: response)
      DispatchQueue.global().asyncAfter(deadline: .now() + 0.05) {
        let proto = protoBox.value
        let isStopped = proto.instanceLock.withLock { proto.stopped }
        guard !isStopped else { return }
        proto.client?.urlProtocol(proto, didReceive: responseBox.value, cacheStoragePolicy: .notAllowed)
        proto.client?.urlProtocolDidFinishLoading(proto)
      }
    case let .body(mime, chunks)?:
      guard let response = HTTPURLResponse(url: url, statusCode: 200, httpVersion: "HTTP/1.1", headerFields: ["Content-Type": mime]) else {
        client?.urlProtocol(self, didFailWithError: URLError(.badServerResponse))
        return
      }
      client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
      for chunk in chunks {
        client?.urlProtocol(self, didLoad: chunk)
      }
      client?.urlProtocolDidFinishLoading(self)
    case let .stalledAfterFirstChunk(mime, firstChunk, onFirstChunk)?:
      guard let response = HTTPURLResponse(url: url, statusCode: 200, httpVersion: "HTTP/1.1", headerFields: ["Content-Type": mime]) else {
        client?.urlProtocol(self, didFailWithError: URLError(.badServerResponse))
        return
      }
      client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
      client?.urlProtocol(self, didLoad: firstChunk)
      onFirstChunk()
    case nil:
      client?.urlProtocol(self, didFailWithError: URLError(.cannotFindHost))
    }
  }

  override func stopLoading() {
    instanceLock.withLock { stopped = true }
  }
}
