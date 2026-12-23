import Foundation

public extension MLSEnvironment {
  /// The `aud` to request from `com.atproto.server.getServiceAuth`: `<did>#atproto_mls`.
  ///
  /// An OAuth `rpc:` permission can only name a service entry (`did#service`), and account servers
  /// compare it with the requested `aud` as a whole string. Sign-ins that hold
  /// `rpc:*?aud=did:web:chat.catbird.blue%23atproto_mls` are refused a token for the bare DID.
  var serviceAuthAudience: String {
    PetrelPlatformTransport.serviceAuthAudience(forServiceDID: serviceDID)
  }
}

extension PetrelPlatformTransport {
  /// See `MLSEnvironment.serviceAuthAudience`.
  static func serviceAuthAudience(forServiceDID did: String) -> String {
    "\(stripDidFragment(did))#atproto_mls"
  }
}
