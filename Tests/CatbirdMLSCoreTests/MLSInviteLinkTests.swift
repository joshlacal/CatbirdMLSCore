import Foundation
import Testing
@testable import CatbirdMLSCore

struct MLSInviteLinkTests {
  // Golden vector `fragment-did-web` from `docs/generated-artifacts/chat-invite-link-v1/manifest.json`.
  static let goldenFragment =
    "pGFpUBEREREiIkMzhERVVVVVVVVha1ggAAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh9hc3gZZGlkOndlYjpjaGF0LmNhdGJpcmQuYmx1ZWF2AQ"
  static let goldenCanonicalUrl = "https://catbird.blue/join#\(goldenFragment)"
  static let goldenInviteLinkId = "11111111-2222-4333-8444-555555555555"
  static let goldenSequencerDid = "did:web:chat.catbird.blue"

  @Test func parsesCanonicalAndAliasInviteUrls() throws {
    let inputs = [
      Self.goldenCanonicalUrl,
      "https://catmos.catbird.blue/join#\(Self.goldenFragment)",
      "blue.catbird://join#\(Self.goldenFragment)",
      Self.goldenFragment,
    ]
    for raw in inputs {
      let parsed = try MLSClientCoordinator.parseInviteLinkUrl(raw)
      #expect(parsed.inviteLinkId == Self.goldenInviteLinkId)
      #expect(parsed.sequencerDid == Self.goldenSequencerDid)
      #expect(parsed.canonicalUrl == Self.goldenCanonicalUrl)
    }
  }

  @Test func rejectsUntrustedOriginAndMalformedFragments() {
    let badInputs = [
      "",
      "https://evil.example/join#\(Self.goldenFragment)",
      "https://catbird.blue/join",
      "https://catbird.blue/join#not-valid-cbor!!!",
      "https://catbird.blue/join?k=leak#\(Self.goldenFragment)",
    ]
    for raw in badInputs {
      #expect(throws: Error.self) {
        _ = try MLSClientCoordinator.parseInviteLinkUrl(raw)
      }
    }
  }

  @Test func requiredSpacesScopesIncludeInviteLinkSecretCollection() {
    let mailboxScope = MLSAppGroupStorage.requiredSpacesScopes.first {
      $0.hasPrefix("space:blue.catbird.labyrinth.mailbox?")
    }
    #expect(mailboxScope != nil)
    #expect(mailboxScope?.contains("collection=blue.catbird.labyrinth.inviteLinkSecret") == true)
  }
}
