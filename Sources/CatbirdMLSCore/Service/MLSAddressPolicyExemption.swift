import CatbirdNetGuard
import Foundation

/// Which hosts are exempt from `MLSPublicAddressPolicy`'s resolved-DNS and connected-peer checks.
///
/// Thin adapter over `NetGuardFirstPartyExemption` for app-configured `https`/`wss` backends.
enum MLSAddressPolicyExemption {
  static func hosts(forFirstPartyOrigin origin: URL?) -> Set<String> {
    NetGuardFirstPartyExemption.hosts(forFirstPartyOrigin: origin)
  }

  static func covers(_ url: URL?, hosts: Set<String>) -> Bool {
    NetGuardFirstPartyExemption.covers(url, hosts: hosts)
  }

  static func covers(host: String?, hosts: Set<String>) -> Bool {
    NetGuardFirstPartyExemption.covers(host: host, hosts: hosts)
  }
}
