import CatbirdNetGuard
import Foundation
import Testing
#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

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
