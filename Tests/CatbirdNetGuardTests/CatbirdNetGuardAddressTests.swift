import CatbirdNetGuard
import Foundation
import Testing

/// Canonical public/non-public address vectors shared across Catbird and CatbirdMLSCore.
/// Each list stays on one line so SwiftFormat and SwiftLint trailing-comma rules agree.
private enum PublicAddressVectors {
  static let blockedIPv4: [String] = ["0.0.0.0", "10.1.2.3", "100.64.0.1", "100.127.255.254", "127.0.0.1", "169.254.169.254", "172.16.0.1", "172.31.255.255", "192.0.0.1", "192.0.2.1", "192.168.1.1", "198.18.0.1", "198.51.100.7", "203.0.113.9", "224.0.0.1", "255.255.255.255"]
  static let blockedIPv6: [String] = ["::", "::1", "::7f00:1", "::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254", "::ffff:0:10.0.0.1", "64:ff9b::a00:1", "64:ff9b::a9fe:a9fe", "2002:c0a8:101::1", "fc00::1", "fd12:3456::1", "fe80::1", "fec0::1", "ff02::1", "2001:db8::1"]
  static let blocked = blockedIPv4 + blockedIPv6
  static let allowed: [String] = ["8.8.8.8", "1.1.1.1", "93.184.216.34", "100.128.0.1", "172.32.0.1", "2606:4700:4700::1111", "2001:4860:4860::8888", "64:ff9b::808:808", "::ffff:8.8.8.8", "2002:808:808::1"]
  static let nonCanonicalBlockedIPv4: [String] = ["127.1", "0x7f.1", "0x7f000001", "0177.0.0.1", "2130706433", "012.0.0.1", "10.1"]
  static let blockedEmbeddedIPv6: [String] = ["::8.8.8.8", "::7f00:1", "::ffff:0:8.8.8.8", "::ffff:0:10.0.0.1", "::ffff:127.0.0.1", "64:ff9b::a00:1", "2002:c0a8:101::1"]
  static let allowedEmbeddedIPv6: [String] = ["::ffff:8.8.8.8", "64:ff9b::808:808", "2002:808:808::1"]
  static let blockedHostNames: [String] = ["localhost", "sub.localhost", "printer.local", "metadata.internal", "pds.intranet", "service.lan", "router.home", "api.corp", "nas.home.arpa", "box.localdomain", "router", "metadata", "127.1", "0x7f.1", "0177.0.0.1", "2130706433", "[::1]", "[fe80::1]"]
}

@Suite("CatbirdNetGuard address policy")
struct CatbirdNetGuardAddressTests {
  @Test(arguments: PublicAddressVectors.blocked)
  func nonPublicAddressesAreBlocked(_ address: String) {
    #expect(!NetGuardAddressPolicy.isPublicAddressString(address))
  }

  @Test(arguments: PublicAddressVectors.allowed)
  func publicAddressesAreAllowed(_ address: String) {
    #expect(NetGuardAddressPolicy.isPublicAddressString(address))
  }

  @Test(arguments: PublicAddressVectors.nonCanonicalBlockedIPv4)
  func nonCanonicalIPv4SpellingsAreBlockedBeforeDNS(_ literal: String) {
    #expect(!NetGuardAddressPolicy.isPublicAddressString(literal))
    #expect(NetGuardAddressPolicy.isBlockedHostName(literal))
    let invoked = LockedFlag()
    #expect(throws: NetGuardError.blockedHost(literal)) {
      try NetGuardDNSResolver.validateResolvedHostSync(literal) { _ in
        invoked.set()
        return [.v4(NetGuardIPv4Address(bytes: [8, 8, 8, 8]))]
      }
    }
    #expect(!invoked.value)
  }

  @Test(arguments: PublicAddressVectors.blockedEmbeddedIPv6)
  func blockedEmbeddedIPv6AddressesAreRejected(_ address: String) {
    #expect(!NetGuardAddressPolicy.isPublicAddressString(address))
  }

  @Test(arguments: PublicAddressVectors.allowedEmbeddedIPv6)
  func allowedEmbeddedIPv6AddressesArePermitted(_ address: String) {
    #expect(NetGuardAddressPolicy.isPublicAddressString(address))
  }

  @Test(arguments: PublicAddressVectors.blockedHostNames)
  func localAndSingleLabelHostsAreBlocked(_ host: String) {
    #expect(NetGuardAddressPolicy.isBlockedHostName(host))
  }

  @Test(arguments: ["example.com", "news.example.org.", "93.184.216.34", "[2606:4700:4700::1111]"])
  func publicHostNamesAreAllowed(_ host: String) {
    #expect(!NetGuardAddressPolicy.isBlockedHostName(host))
  }

  @Test func zoneSuffixAndGarbageAreNotPublic() {
    #expect(!NetGuardAddressPolicy.isPublicAddressString("fe80::1%en0"))
    #expect(!NetGuardAddressPolicy.isPublicAddressString("pds.example.com"))
    #expect(!NetGuardAddressPolicy.isPublicAddressString(""))
  }

  @Test(arguments: ["192.88.99.1", "3fff::1", "2001::1", "64:ff9b:1::1", "100::1", "::ffff:0:8.8.8.8"])
  func newlyAlignedSpecialPurposeCIDRsAreBlocked(_ address: String) {
    #expect(!NetGuardAddressPolicy.isPublicAddressString(address))
  }

  @Test func peerVerdictNeedsAConnectionAndPublicPeers() {
    #expect(!NetGuardPeerObservation.allPublic([]))
    #expect(NetGuardPeerObservation.allPublic([.init(isProxyConnection: false, remoteAddress: "8.8.8.8")]))
    #expect(!NetGuardPeerObservation.allPublic([.init(isProxyConnection: false, remoteAddress: nil)]))
    #expect(!NetGuardPeerObservation.allPublic([.init(isProxyConnection: false, remoteAddress: "10.0.0.1")]))
    #expect(NetGuardPeerObservation.allPublic([.init(isProxyConnection: true, remoteAddress: "10.0.0.1")]))
  }

  @Test func firstPartyExemptionCoversOnlyHTTPSAndWSSDNSNames() {
    let hosts = NetGuardFirstPartyExemption.hosts(forFirstPartyOrigin: URL(string: "https://Chat.Catbird.Blue"))
    #expect(hosts == ["chat.catbird.blue"])
    #expect(NetGuardFirstPartyExemption.covers(URL(string: "https://chat.catbird.blue/xrpc/x"), hosts: hosts))
    #expect(NetGuardFirstPartyExemption.covers(URL(string: "wss://chat.catbird.blue/sub"), hosts: hosts))
    #expect(!NetGuardFirstPartyExemption.covers(URL(string: "http://chat.catbird.blue/"), hosts: hosts))
    #expect(!NetGuardFirstPartyExemption.covers(URL(string: "https://198.18.0.1/"), hosts: ["198.18.0.1"]))
    #expect(!NetGuardFirstPartyExemption.covers(URL(string: "https://localhost/"), hosts: ["localhost"]))
  }

  @Test(arguments: [(-1.0, 0.0), (0.5, 0.5), (Double.nan, 0.0), (Double.infinity, 86400.0), (1e300, 86400.0)])
  func resolutionTimeoutsAreBounded(_ input: Double, _ expected: Double) {
    #expect(NetGuardDNSResolver.boundedSeconds(input) == expected)
  }

  @Test func remainingBudgetNeverGoesNegative() {
    #expect(NetGuardDNSResolver.remainingBudget(total: 20, elapsedNanoseconds: 5_000_000_000) == 15)
    #expect(NetGuardDNSResolver.remainingBudget(total: 2, elapsedNanoseconds: 3_000_000_000) == 0)
  }
}

private final class LockedFlag: @unchecked Sendable {
  private let lock = NSLock()
  private var state = false
  var value: Bool {
    lock.withLock { state }
  }

  func set() {
    lock.withLock { state = true }
  }
}
