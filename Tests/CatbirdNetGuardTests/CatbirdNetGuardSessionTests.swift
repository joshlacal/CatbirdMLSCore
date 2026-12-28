import CatbirdNetGuard
import Foundation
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
    _ = await session.underlyingSession.allTasks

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
    _ = await session.underlyingSession.allTasks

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
    makeSession(
      resolver: .sync { _ in [.v4(NetGuardIPv4Address(bytes: [93, 184, 216, 34]))] },
      peerObserver: { _ in [NetGuardPeerObservation(isProxyConnection: false, remoteAddress: peer)] }
    )
  }

  private func makeSession(
    resolver: NetGuardSessionGuards.ResolverKind = .sync { _ in [.v4(NetGuardIPv4Address(bytes: [93, 184, 216, 34]))] },
    peerObserver: @escaping NetGuardPeerObserver
  ) -> NetGuardBoundedSession {
    let guards = NetGuardSessionGuards(
      resolver: resolver,
      peerObserver: peerObserver,
      metricsTimeout: 0.5
    )
    return NetGuardBoundedSession(protocolClasses: [NetGuardStubProtocol.self], guards: guards)
  }
}

extension CatbirdNetGuardSessionTests {
  @Test func exemptToNonExemptRedirectBlocksNonPublicPeerAndReportsRedirectHost() async throws {
    let sourceURL = try #require(URL(string: "https://exempt-rebind-src.example/start"))
    let targetURL = try #require(URL(string: "https://rebind-target.example/final"))
    NetGuardStubProtocol.install(host: "exempt-rebind-src.example", route: .redirect(destination: targetURL.absoluteString))
    NetGuardStubProtocol.install(host: "rebind-target.example", route: .body(mime: "text/plain", chunks: [Data("secret".utf8)]))

    let exemptPeer = NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "10.0.0.1", requestURL: sourceURL)
    let reboundPeer = NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "127.0.0.1", requestURL: targetURL)
    let attributedSession = makeSession(peerObserver: { _ in [exemptPeer, reboundPeer] })
    let policy = NetGuardHTTPRequestPolicy(
      maximumBytes: 1024,
      redirectPolicy: .follow(maxRedirects: 2, validateHop: { $0 }),
      exemptHosts: ["exempt-rebind-src.example"]
    )

    do {
      _ = try await attributedSession.perform(URLRequest(url: sourceURL), policy: policy)
      Issue.record("Expected blockedHost error for DNS-rebound redirect target")
    } catch let NetGuardHTTPFetchError.blockedHost(host) {
      #expect(host == "rebind-target.example")
    }

    let unattributedSession = makeSession(peerObserver: { _ in
      [NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "127.0.0.1")]
    })
    do {
      _ = try await unattributedSession.perform(URLRequest(url: sourceURL), policy: policy)
      Issue.record("Expected fail-closed blockedHost error when requestURL is nil")
    } catch let NetGuardHTTPFetchError.blockedHost(host) {
      #expect(host == "rebind-target.example")
    }
  }

  @Test func exemptPrivatePeerRedirectingToNonExemptPublicPeerSucceeds() async throws {
    let sourceURL = try #require(URL(string: "https://exempt-priv-src.example/start"))
    let targetURL = try #require(URL(string: "https://public-target.example/final"))
    NetGuardStubProtocol.install(host: "exempt-priv-src.example", route: .redirect(destination: targetURL.absoluteString))
    NetGuardStubProtocol.install(host: "public-target.example", route: .body(mime: "text/plain", chunks: [Data("public-ok".utf8)]))

    let exemptPeer = NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "10.0.0.1", requestURL: sourceURL)
    let publicPeer = NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "93.184.216.34", requestURL: targetURL)
    let session = makeSession(peerObserver: { _ in [exemptPeer, publicPeer] })
    let policy = NetGuardHTTPRequestPolicy(
      maximumBytes: 1024,
      redirectPolicy: .follow(maxRedirects: 2, validateHop: { $0 }),
      requireSuccessStatus: true,
      exemptHosts: ["exempt-priv-src.example"]
    )

    let result = try await session.perform(URLRequest(url: sourceURL), policy: policy)
    #expect(result.response.statusCode == 200)
    #expect(result.data == Data("public-ok".utf8))
    #expect(result.finalURL == targetURL)
  }

  @Test func exemptToNonExemptRedirectValidatesDNSBeforeConnecting() async throws {
    NetGuardStubProtocol.install(host: "exempt-dns-src.example", route: .redirect(destination: "https://private-dns-target.example/secret"))
    NetGuardStubProtocol.install(host: "private-dns-target.example", route: .body(mime: "text/plain", chunks: [Data("secret".utf8)]))

    let session = makeSession(
      resolver: .sync { host in
        if host == "private-dns-target.example" {
          return [.v4(NetGuardIPv4Address(bytes: [10, 0, 0, 5]))]
        }
        return [.v4(NetGuardIPv4Address(bytes: [93, 184, 216, 34]))]
      },
      peerObserver: { _ in [NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "93.184.216.34")] }
    )
    let request = try URLRequest(url: #require(URL(string: "https://exempt-dns-src.example/start")))
    let policy = NetGuardHTTPRequestPolicy(
      maximumBytes: 1024,
      redirectPolicy: .follow(maxRedirects: 2, validateHop: { $0 }),
      exemptHosts: ["exempt-dns-src.example"]
    )

    do {
      _ = try await session.perform(request, policy: policy)
      Issue.record("Expected blockedHost error before connecting to private redirect target")
    } catch let NetGuardHTTPFetchError.blockedHost(host) {
      #expect(host == "private-dns-target.example")
    }
    #expect(NetGuardStubProtocol.lastURL(host: "private-dns-target.example") == nil)
  }

  @Test func followRedirectAutomaticallyEnforcesHostValidationAndMapsGuardErrors() async throws {
    NetGuardStubProtocol.install(host: "public-src.example", route: .redirect(destination: "https://private-hop.example/internal"))
    NetGuardStubProtocol.install(host: "private-hop.example", route: .body(mime: "text/plain", chunks: [Data("nope".utf8)]))
    NetGuardStubProtocol.install(host: "public-src-unres.example", route: .redirect(destination: "https://unresolvable-hop.example/x"))
    NetGuardStubProtocol.install(host: "unresolvable-hop.example", route: .body(mime: "text/plain", chunks: [Data("nope".utf8)]))

    let session = makeSession(
      resolver: .sync { host in
        switch host {
        case "private-hop.example":
          return [.v4(NetGuardIPv4Address(bytes: [127, 0, 0, 1]))]
        case "unresolvable-hop.example":
          throw NetGuardError.unresolvableHost
        default:
          return [.v4(NetGuardIPv4Address(bytes: [93, 184, 216, 34]))]
        }
      },
      peerObserver: { _ in [NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "93.184.216.34")] }
    )
    let policy = NetGuardHTTPRequestPolicy(
      maximumBytes: 1024,
      redirectPolicy: .follow(maxRedirects: 2, validateHop: { $0 })
    )

    do {
      let request = try URLRequest(url: #require(URL(string: "https://public-src.example/start")))
      _ = try await session.perform(request, policy: policy)
      Issue.record("Expected blockedHost error from automatic redirect DNS validation")
    } catch let NetGuardHTTPFetchError.blockedHost(host) {
      #expect(host == "private-hop.example")
    }
    #expect(NetGuardStubProtocol.lastURL(host: "private-hop.example") == nil)

    do {
      let request = try URLRequest(url: #require(URL(string: "https://public-src-unres.example/start")))
      _ = try await session.perform(request, policy: policy)
      Issue.record("Expected unresolvableHost error from automatic redirect DNS validation")
    } catch NetGuardHTTPFetchError.unresolvableHost {
      // Expected mapped NetGuardError.unresolvableHost
    }
    #expect(NetGuardStubProtocol.lastURL(host: "unresolvable-hop.example") == nil)
  }

  @Test func followRedirectStripsCredentialHeadersCaseInsensitively() async throws {
    NetGuardStubProtocol.install(host: "cred-hop1.example", route: .redirect(destination: "https://cred-hop2.example/final"))
    NetGuardStubProtocol.install(host: "cred-hop2.example", route: .body(mime: "text/plain", chunks: [Data("ok".utf8)]))
    let session = makeSession(peer: "93.184.216.34")
    var request = try URLRequest(url: #require(URL(string: "https://cred-hop1.example/start")))
    request.setValue("Bearer secret", forHTTPHeaderField: "aUtHoRiZaTiOn")
    request.setValue("sid=abc", forHTTPHeaderField: "cOoKiE")
    request.setValue("proof-jwt", forHTTPHeaderField: "dpop")
    request.setValue("Basic cHJveHk=", forHTTPHeaderField: "proxy-authorization")
    request.setValue("text/plain", forHTTPHeaderField: "Accept")

    let policy = NetGuardHTTPRequestPolicy(
      maximumBytes: 1024,
      redirectPolicy: .follow(maxRedirects: 2, validateHop: { $0 }),
      requireSuccessStatus: true
    )
    let result = try await session.perform(request, policy: policy)
    #expect(result.response.statusCode == 200)

    let forwardedKeys = Set(NetGuardStubProtocol.lastHeaders(host: "cred-hop2.example").keys.map { $0.lowercased() })
    #expect(!forwardedKeys.contains("authorization"))
    #expect(!forwardedKeys.contains("cookie"))
    #expect(!forwardedKeys.contains("dpop"))
    #expect(!forwardedKeys.contains("proxy-authorization"))
    #expect(forwardedKeys.contains("accept"))
  }

  @Test func exemptToNonExemptRedirectFailsClosedWhenOnlyExemptPeerObserved() async throws {
    let sourceURL = try #require(URL(string: "https://exempt-only-src.example/start"))
    let targetURL = try #require(URL(string: "https://missing-peer-target.example/final"))
    NetGuardStubProtocol.install(host: "exempt-only-src.example", route: .redirect(destination: targetURL.absoluteString))
    NetGuardStubProtocol.install(host: "missing-peer-target.example", route: .body(mime: "text/plain", chunks: [Data("ok".utf8)]))

    let session = makeSession(peerObserver: { _ in
      [NetGuardPeerObservation(isProxyConnection: false, remoteAddress: "10.0.0.1", requestURL: sourceURL)]
    })
    let policy = NetGuardHTTPRequestPolicy(
      maximumBytes: 1024,
      redirectPolicy: .follow(maxRedirects: 2, validateHop: { $0 }),
      exemptHosts: ["exempt-only-src.example"]
    )

    do {
      _ = try await session.perform(URLRequest(url: sourceURL), policy: policy)
      Issue.record("Expected blockedHost when no non-exempt peer observation is present")
    } catch let NetGuardHTTPFetchError.blockedHost(host) {
      #expect(host == "missing-peer-target.example")
    }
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

private final class NetGuardStubProtocol: URLProtocol, @unchecked Sendable {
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
      DispatchQueue.global().asyncAfter(deadline: .now() + 0.05) { [self] in
        let isStopped = instanceLock.withLock { stopped }
        guard !isStopped else { return }
        client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
        client?.urlProtocolDidFinishLoading(self)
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
