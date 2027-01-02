import CatbirdNetGuard
import Foundation
#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

func waitForSessionQueue(_ session: NetGuardBoundedSession) async {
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

final class NetGuardStubProtocol: URLProtocol {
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
      deliverRedirect(from: url, to: target)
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

  private func deliverRedirect(from url: URL, to target: String) {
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
  }
}
