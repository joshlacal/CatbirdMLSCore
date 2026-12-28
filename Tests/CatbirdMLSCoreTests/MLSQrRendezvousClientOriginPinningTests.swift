@testable import CatbirdMLSCore
import Foundation
import Testing

@Suite("MLSQrRendezvousClient Same-Origin Pinning & Path Validation Tests", .serialized)
struct MLSQrRendezvousClientOriginPinningTests {
  private static let trustedRelay = URL(string: "https://chat.catbird.blue")!
  private static let channelID = "0123456789abcdef0123456789abcdef"

  private static func makeStubSession() -> URLSession {
    let config = URLSessionConfiguration.ephemeral
    config.protocolClasses = [RelayOriginStubURLProtocol.self]
    return URLSession(configuration: config)
  }

  private static func createResponseJSON(id: String, url: String) -> Data {
    let payload = #"{"id":"\#(id)","url":"\#(url)","expires_in":180,"etag":"\"1\""}"#
    return Data(payload.utf8)
  }

  @Test("createChannel rejects cross-origin host, scheme, port, protocol-relative, bad path, traversal, query, and fragment URLs")
  func createChannelRejectsUntrustedOrMalformedChannelURLs() async throws {
    let session = Self.makeStubSession()
    defer { session.invalidateAndCancel() }
    let client = MLSQrRendezvousClient(session: session)

    let rejectedURLs = """
    https://evil.example/rendezvous/\(Self.channelID)
    http://chat.catbird.blue/rendezvous/\(Self.channelID)
    https://chat.catbird.blue:8443/rendezvous/\(Self.channelID)
    //evil.example/rendezvous/\(Self.channelID)
    https://chat.catbird.blue/other/\(Self.channelID)
    /api/rendezvous/\(Self.channelID)
    https://chat.catbird.blue/rendezvous/differentid
    /rendezvous/../rendezvous/\(Self.channelID)
    /rendezvous/\(Self.channelID)/extra
    /rendezvous/\(Self.channelID)?leak=1
    /rendezvous/\(Self.channelID)#frag
    https://user:pass@chat.catbird.blue/rendezvous/\(Self.channelID)
    """
    .split(separator: "\n")
    .map(String.init)

    for rawURL in rejectedURLs {
      RelayOriginStubURLProtocol.configure(
        statusCode: 201,
        body: Self.createResponseJSON(id: Self.channelID, url: rawURL)
      )
      do {
        _ = try await client.createChannel(
          relayBaseURL: Self.trustedRelay,
          offerBytes: Data("opaque-offer".utf8)
        )
        Issue.record("Expected invalidRelayURL for returned channel URL: \(rawURL)")
      } catch let error as MLSQrRendezvousClient.RelayError {
        if case .invalidRelayURL = error {
          // expected
        } else {
          Issue.record("Expected invalidRelayURL for \(rawURL), got \(error)")
        }
      } catch {
        Issue.record("Unexpected error for \(rawURL): \(error)")
      }
    }
  }

  @Test("createChannel accepts relative /rendezvous/<id> and same-origin absolute URLs")
  func createChannelAcceptsSameOriginChannelURLs() async throws {
    let session = Self.makeStubSession()
    defer { session.invalidateAndCancel() }

    let client = MLSQrRendezvousClient(session: session)
    let acceptedURLs = ["/rendezvous/\(Self.channelID)", "https://chat.catbird.blue/rendezvous/\(Self.channelID)"]
    for rawURL in acceptedURLs {
      RelayOriginStubURLProtocol.configure(
        statusCode: 201,
        body: Self.createResponseJSON(id: Self.channelID, url: rawURL)
      )
      let created = try await client.createChannel(
        relayBaseURL: Self.trustedRelay,
        offerBytes: Data("opaque-offer".utf8)
      )
      #expect(created.id == Self.channelID)
      #expect(created.url.absoluteString == "https://chat.catbird.blue/rendezvous/\(Self.channelID)")
    }
  }

  @Test("createChannel enforces loopback same-origin port pinning in testing mode")
  func createChannelEnforcesLoopbackOriginPinning() async throws {
    let session = Self.makeStubSession()
    defer { session.invalidateAndCancel() }

    let loopbackBase = try #require(URL(string: "http://127.0.0.1:8080"))
    let loopbackClient = MLSQrRendezvousClient(session: session, allowLoopbackForTesting: true)
    RelayOriginStubURLProtocol.configure(
      statusCode: 201,
      body: Self.createResponseJSON(
        id: Self.channelID,
        url: "http://127.0.0.1:8080/rendezvous/\(Self.channelID)"
      )
    )
    let loopbackCreated = try await loopbackClient.createChannel(
      relayBaseURL: loopbackBase,
      offerBytes: Data("opaque-offer".utf8)
    )
    #expect(loopbackCreated.url.absoluteString == "http://127.0.0.1:8080/rendezvous/\(Self.channelID)")

    RelayOriginStubURLProtocol.configure(
      statusCode: 201,
      body: Self.createResponseJSON(
        id: Self.channelID,
        url: "http://127.0.0.1:9090/rendezvous/\(Self.channelID)"
      )
    )
    do {
      _ = try await loopbackClient.createChannel(
        relayBaseURL: loopbackBase,
        offerBytes: Data("opaque-offer".utf8)
      )
      Issue.record("Expected invalidRelayURL for different loopback port")
    } catch let error as MLSQrRendezvousClient.RelayError {
      if case .invalidRelayURL = error {
        // expected
      } else {
        Issue.record("Expected invalidRelayURL, got \(error)")
      }
    }
  }

  @Test("fetchChannel, putChannel, and deleteChannel reject cross-origin and invalid-path URLs before issuing requests")
  func channelOperationsEnforceAllowedRelayOriginsBeforeNetwork() async throws {
    let session = Self.makeStubSession()
    defer { session.invalidateAndCancel() }
    let pinnedClient = MLSQrRendezvousClient(
      session: session,
      allowedRelayOrigins: [Self.trustedRelay]
    )
    let unpinnedClient = MLSQrRendezvousClient(session: session)

    let foreignChannel = try #require(URL(string: "https://evil.example/rendezvous/\(Self.channelID)"))
    let badPathChannel = try #require(URL(string: "https://chat.catbird.blue/not-rendezvous/\(Self.channelID)"))

    RelayOriginStubURLProtocol.configure(statusCode: 200, body: Data("ok".utf8))

    for badURL in [foreignChannel, badPathChannel] {
      do {
        _ = try await pinnedClient.fetchChannel(url: badURL)
        Issue.record("Expected fetchChannel to reject \(badURL)")
      } catch let error as MLSQrRendezvousClient.RelayError {
        if case .invalidRelayURL = error {
          // expected
        } else {
          Issue.record("Expected invalidRelayURL, got \(error)")
        }
      }

      do {
        _ = try await pinnedClient.putChannel(url: badURL, payload: Data("frame".utf8))
        Issue.record("Expected putChannel to reject \(badURL)")
      } catch let error as MLSQrRendezvousClient.RelayError {
        if case .invalidRelayURL = error {
          // expected
        } else {
          Issue.record("Expected invalidRelayURL, got \(error)")
        }
      }

      await pinnedClient.deleteChannel(url: badURL)
    }

    do {
      _ = try await unpinnedClient.fetchChannel(
        url: foreignChannel,
        allowedRelayOrigins: [Self.trustedRelay]
      )
      Issue.record("Expected per-call allowedRelayOrigins to reject foreign host")
    } catch let error as MLSQrRendezvousClient.RelayError {
      if case .invalidRelayURL = error {
        // expected
      } else {
        Issue.record("Expected invalidRelayURL, got \(error)")
      }
    }

    #expect(RelayOriginStubURLProtocol.requestCount == 0)
  }
}

private final class RelayOriginStubURLProtocol: URLProtocol, @unchecked Sendable {
  private static let lock = NSLock()
  private nonisolated(unsafe) static var statusCode = 200
  private nonisolated(unsafe) static var body = Data()
  private nonisolated(unsafe) static var count = 0

  static var requestCount: Int {
    lock.withLock { count }
  }

  static func configure(statusCode: Int, body: Data) {
    lock.withLock {
      self.statusCode = statusCode
      self.body = body
      self.count = 0
    }
  }

  override static func canInit(with _: URLRequest) -> Bool {
    true
  }

  override static func canonicalRequest(for request: URLRequest) -> URLRequest {
    request
  }

  override func startLoading() {
    let (status, payload) = Self.lock.withLock {
      Self.count += 1
      return (Self.statusCode, Self.body)
    }
    guard let url = request.url,
          let response = HTTPURLResponse(
            url: url,
            statusCode: status,
            httpVersion: "HTTP/1.1",
            headerFields: ["Content-Type": "application/json"]
          )
    else {
      client?.urlProtocol(self, didFailWithError: URLError(.badURL))
      return
    }
    client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
    client?.urlProtocol(self, didLoad: payload)
    client?.urlProtocolDidFinishLoading(self)
  }

  override func stopLoading() {}
}
