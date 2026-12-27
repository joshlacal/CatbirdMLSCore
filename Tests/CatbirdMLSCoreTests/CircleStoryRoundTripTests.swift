import CatbirdMLS
@testable import CatbirdMLSCore
import CatbirdMLSTestSupport
import Foundation
import Petrel
import PetrelCatbird
import XCTest

// swiftlint:disable file_length

/// Circle stories, seal to record to open, through the Swift wrapper and the real Rust library.
/// Accounts and devices enrol for real against `NativeArchiveMockNetwork`.
///
/// Needs a native library built with the `fixture-public-reads` Cargo feature and
/// `CATBIRD_MLS_FIXTURE_PUBLIC_READS=1` (`TEST_RUNNER_`-prefixed for `xcodebuild`). Any other
/// library reads DID documents from the live `plc.directory`, so the tests are skipped.
final class CircleStoryRoundTripTests: XCTestCase { // swiftlint:disable:this type_body_length
  private struct Account {
    let did: String
    let client: MLSClientCoordinator
    let recoveryCode: String?
    let story: any CircleStoryCrypto
    let circle: any CircleOwnerCrypto
  }

  private struct Posted {
    let outcome: CircleStorySealOutcome
    /// The record as the app writes it.
    let record: String
    /// `sealed` as cut out of the record the server hands back.
    let story: SealedCircleStory
    let plaintext: Data
    let blob: BlobCrypto.EncryptedBlob
    let picture: CircleStoryPictureKey
    var createdAt: Date
    var half: Data {
      outcome.serviceHalf
    }
  }

  private enum Outcome: Equatable {
    case opened(CircleStoryPictureKey)
    case cannot
    case notOpenable, untrusted, malformed, unavailable
  }

  private static let ownerDID = "did:plc:storyowneraaaaaaaaaaaaaa"
  private static let memberDID = "did:plc:storymemberaaaaaaaaaaaaa"
  private static let outsiderDID = "did:plc:storyoutsideraaaaaaaaaaa"
  private static let laterDID = "did:plc:storylateraaaaaaaaaaaaaa"
  private static let removedDID = "did:plc:storyremovedaaaaaaaaaaaa"
  private static let circleID = "3kstorycircl2"
  private static let spaceURI = "at:space/\(ownerDID)/blue.catbird.circle.encrypted/\(circleID)"

  private let network = NativeArchiveMockNetwork.shared
  private var roots: [URL] = []
  private var clients: [MLSClientCoordinator] = []
  private var nextDevice = 0
  private var nextStory = 0

  override func setUpWithError() throws {
    try super.setUpWithError()
    try XCTSkipUnless(
      ProcessInfo.processInfo.environment["CATBIRD_MLS_FIXTURE_PUBLIC_READS"] == "1",
      "needs a library built with fixture-public-reads"
    )
    network.reset()
  }

  override func tearDown() async throws {
    XCTAssertEqual(network.contractViolations, [])
    for client in clients {
      await client.close()
    }
    clients = []
    for root in roots {
      trash(root)
    }
    roots = []
    try await super.tearDown()
  }

  // MARK: - Tests

  func testOwnerMemberAndMembersSecondDeviceOpenTheRepublishedStory() async throws {
    let (owner, member) = try await ownerAndMember()
    let posted = try await post(owner, listed: [member.did], alt: "a \"catbird\" / on the fence — 🐦")
    XCTAssertEqual(posted.outcome.recipients, [member.did])
    XCTAssertEqual(posted.outcome.unapproved.map(\.did), [])
    XCTAssertEqual(posted.outcome.missing, [])
    XCTAssertEqual(posted.outcome.excluded.map(\.did), [])
    XCTAssertEqual(posted.half.count, 32)
    XCTAssertEqual(posted.outcome.serviceHalfCommitment.count, 32)
    XCTAssertEqual(posted.outcome.authorEpochHead.count, 32)

    for account in [owner, member] {
      let opened = await open(account, posted)
      XCTAssertEqual(opened, .opened(posted.picture), account.did)
      guard case let .opened(key) = opened else { continue }
      XCTAssertEqual(key.key, posted.blob.key)
      XCTAssertEqual(key.iv, posted.blob.iv)
      XCTAssertEqual(key.sha256, posted.blob.sha256)
      XCTAssertEqual(key.mimeType, "image/jpeg")
      XCTAssertEqual(key.alt, "a \"catbird\" / on the fence — 🐦")
      XCTAssertEqual(key.width, 1080)
      XCTAssertEqual(key.height, 1920)
      XCTAssertEqual(
        try BlobCrypto.decrypt(ciphertext: posted.blob.ciphertext, key: key.key, iv: key.iv, expectedSHA256: key.sha256),
        posted.plaintext
      )
    }

    // A second device of the member, enrolled after the story was posted.
    let second = try await secondDevice(of: member)
    let onSecond = await open(second, posted)
    XCTAssertEqual(onSecond, .opened(posted.picture), "member's second device")
    let onFirst = await open(member, posted)
    XCTAssertEqual(onFirst, .opened(posted.picture), "first device after the second enrolled")

    // Optional fields absent.
    let bare = try await post(owner, listed: [member.did], alt: nil, size: false)
    for account in [member, second] {
      let opened = await open(account, bare)
      XCTAssertEqual(opened, .opened(bare.picture))
    }
  }

  func testEveryWireFormOfTheSealedObjectThatKeepsItsValuesOpens() async throws {
    let (owner, member) = try await ownerAndMember()
    let posted = try await post(owner, listed: [member.did])
    let sealed = try object(posted.outcome.sealedJSON)

    // Key order, base64 padding and whitespace are free: the signature covers the values.
    let forms: [(String, String)] = try [
      ("verbatim", posted.outcome.sealedJSON),
      ("as the server returns it", posted.story.sealedJSON),
      ("sorted keys", json(sealed, .sortedKeys)),
      ("pretty", json(sealed, [.sortedKeys, .prettyPrinted])),
      ("escaped slashes", json(sealed, escapeSlashes: true)),
      ("padded base64", json(mapBytes(sealed) { padded($0) })),
      ("unpadded base64", json(mapBytes(sealed) { unpadded($0) })), // swiftlint:disable:this trailing_comma
    ]
    for (name, form) in forms {
      let opened = await open(member, posted, sealedJSON: form)
      XCTAssertEqual(opened, .opened(posted.picture), name)
    }

    // Petrel's generic value, which re-encodes the whole record.
    let container = try JSONDecoder().decode(ATProtocolUnknown.self, from: Data(posted.record.utf8))
    let reencoded = try object(text(JSONEncoder().encode(container)))
    let viaPetrel = try json(XCTUnwrap(reencoded["sealed"] as? [String: Any]))
    let opened = await open(member, posted, sealedJSON: viaPetrel)
    XCTAssertEqual(opened, .opened(posted.picture), "Petrel ATProtocolUnknown: \(viaPetrel.prefix(200))")

    // Petrel's generated record type, decoded and encoded again.
    let typedRecord = try JSONDecoder().decode(BlueCatbirdCircleStory.self, from: Data(posted.record.utf8))
    let typedOut = try object(text(JSONEncoder().encode(typedRecord)))
    let viaTyped = try json(XCTUnwrap(typedOut["sealed"] as? [String: Any]))
    let fromTyped = await open(member, posted, sealedJSON: viaTyped)
    XCTAssertEqual(fromTyped, .opened(posted.picture), "generated record type: \(viaTyped.prefix(200))")

    // A member added anywhere inside the signed object is refused.
    var typed = sealed
    typed["$type"] = "blue.catbird.circle.story#sealed"
    var nested = sealed
    var epoch = try XCTUnwrap(sealed["authorEpoch"] as? [String: Any])
    epoch["$type"] = "blue.catbird.partridge.defs#epochPublic"
    nested["authorEpoch"] = epoch
    for (name, form) in [("$type", typed), ("nested $type", nested)] {
      let result = try await open(member, posted, sealedJSON: json(form))
      XCTAssertEqual(result, .malformed, name)
    }
    // As is a float in place of the integer.
    let number = try XCTUnwrap(epoch["epochNumber"] as? Int)
    let float = posted.story.sealedJSON.replacingOccurrences(
      of: "\"epochNumber\":\(number)", with: "\"epochNumber\":\(number).0"
    )
    XCTAssertNotEqual(float, posted.story.sealedJSON)
    let floated = await open(member, posted, sealedJSON: float)
    XCTAssertEqual(floated, .malformed, "float epochNumber")
  }

  func testWrongHalfFails() async throws {
    let (owner, member) = try await ownerAndMember()
    let posted = try await post(owner, listed: [member.did])
    let other = try await post(owner, listed: [member.did])
    let control = await open(member, posted)
    XCTAssertEqual(control, .opened(posted.picture), "positive control")

    var wrongBit = posted.half
    wrongBit[wrongBit.startIndex] ^= 1
    let wrong = [("bit flipped", wrongBit), ("zeros", Data(count: 32)), ("another story's", other.half)]
    for (name, half) in wrong {
      let result = await open(member, posted, half: half)
      XCTAssertEqual(result, .notOpenable, "half: \(name)")
    }
    let misshapen = [("missing", Data()), ("short", posted.half.prefix(31)), ("long", posted.half + Data([0]))]
    for (name, half) in misshapen {
      let result = await open(member, posted, half: half)
      XCTAssertEqual(result, .malformed, "half: \(name)")
    }
  }

  func testAlteredRecordFieldsFail() async throws {
    let (owner, member) = try await ownerAndMember()
    let posted = try await post(owner, listed: [member.did])
    let other = try await post(owner, listed: [member.did])
    let control = await open(member, posted)
    XCTAssertEqual(control, .opened(posted.picture), "positive control")

    let original = posted.story
    let stranger = "did:plc:storystrangeraaaaaaaaaaa"
    func altered(
      circleID: String? = nil, spaceURI: String? = nil, storyURI: String? = nil, authorDID: String? = nil,
      createdAt: String? = nil, expiresAt: String? = nil
    ) -> SealedCircleStory {
      SealedCircleStory(
        sealedJSON: original.sealedJSON, circleID: circleID ?? original.circleID, spaceURI: spaceURI ?? original.spaceURI,
        storyURI: storyURI ?? original.storyURI, authorDID: authorDID ?? original.authorDID,
        createdAt: createdAt ?? original.createdAt, expiresAt: expiresAt ?? original.expiresAt
      )
    }
    let created = posted.createdAt
    let changes: [(String, SealedCircleStory)] = [
      ("circleId", altered(circleID: "3kstorycircl3")),
      ("space", altered(spaceURI: original.spaceURI + "2")),
      ("uri", altered(storyURI: original.storyURI + "2")),
      ("another story's uri", altered(storyURI: other.story.storyURI)),
      ("author", altered(authorDID: member.did)),
      ("author and space", altered(
        spaceURI: original.spaceURI.replacingOccurrences(of: owner.did, with: stranger), authorDID: stranger
      )),
      ("createdAt +1ms", altered(createdAt: CircleCryptoFormat.createdAt(created.addingTimeInterval(0.001)))),
      ("createdAt -1ms", altered(createdAt: CircleCryptoFormat.createdAt(created.addingTimeInterval(-0.001)))),
      ("expiresAt -1ms", altered(expiresAt: CircleCryptoFormat.createdAt(created.addingTimeInterval(86400 - 0.001)))),
      ("expiresAt +1ms", altered(expiresAt: CircleCryptoFormat.createdAt(created.addingTimeInterval(86400 + 0.001)))),
      ("createdAt without milliseconds", altered(createdAt: String(original.createdAt.prefix(19)) + "Z")), // swiftlint:disable:this trailing_comma
    ]
    for (name, story) in changes {
      let result = await open(member, posted, story: story)
      switch result {
      case .opened: XCTFail("\(name) altered and still opened")
      case .unavailable where name != "author and space": XCTFail("\(name): refused only as unavailable")
      default: break
      }
    }
  }

  func testAlteredSealedObjectFails() async throws {
    let (owner, member) = try await ownerAndMember()
    let posted = try await post(owner, listed: [member.did])
    let other = try await post(owner, listed: [member.did])
    let control = await open(member, posted)
    XCTAssertEqual(control, .opened(posted.picture), "positive control")

    // Each signed member of the sealed object.
    let sealed = try object(posted.story.sealedJSON)
    for key in ["ciphertext", "sig", "serviceHalfCommitment", "recipients"] {
      var copy = sealed
      if key == "recipients" {
        var list = try XCTUnwrap(sealed[key] as? [[String: Any]])
        XCTAssertGreaterThan(list.count, 1)
        list.swapAt(0, list.count - 1)
        copy[key] = list
      } else {
        copy[key] = try mapBytes(XCTUnwrap(sealed[key] as? [String: Any])) { flipped($0) }
      }
      let result = try await open(member, posted, sealedJSON: json(copy))
      if case .opened = result {
        XCTFail("\(key) altered and still opened")
      }
    }
    // And of the owner's epoch inside it.
    let epoch = try XCTUnwrap(sealed["authorEpoch"] as? [String: Any])
    for key in ["authPubkey", "encryptionPubkey", "signingPubkey", "membersHash", "epochHead", "selfSig"] {
      var changed = epoch
      changed[key] = try mapBytes(XCTUnwrap(epoch[key] as? [String: Any])) { flipped($0) }
      var copy = sealed
      copy["authorEpoch"] = changed
      let result = try await open(member, posted, sealedJSON: json(copy))
      if case .opened = result {
        XCTFail("authorEpoch.\(key) altered and still opened")
      }
    }
    var swapped = sealed
    swapped["ciphertext"] = try object(other.story.sealedJSON)["ciphertext"]
    let result = try await open(member, posted, sealedJSON: json(swapped))
    if case .opened = result {
      XCTFail("another story's ciphertext opened")
    }
  }

  func testExpiryIsDecidedByTheTimePassedIn() async throws {
    let (owner, member) = try await ownerAndMember()
    let posted = try await post(owner, listed: [member.did])
    let created = posted.createdAt
    for account in [owner, member] {
      let last = await open(account, posted, now: created.addingTimeInterval(86400 - 0.002))
      XCTAssertEqual(last, .opened(posted.picture))
      let afterwards: [TimeInterval] = [86400, 86400.001, 30 * 86400]
      for later in afterwards {
        let over = await open(account, posted, now: created.addingTimeInterval(later))
        XCTAssertEqual(over, .notOpenable, "+\(later)s")
      }
      let early = await open(account, posted, now: created.addingTimeInterval(-86400))
      if case .opened = early {
        XCTFail("opened a day before it was made")
      }
    }
  }

  func testOnlyThoseApprovedWhenSealedCanOpen() async throws {
    let owner = try await enrol(Self.ownerDID)
    let member = try await enrol(Self.memberDID)
    let removed = try await enrol(Self.removedDID)
    let outsider = try await enrol(Self.outsiderDID)
    let later = try await enrol(Self.laterDID)
    try await confirm(owner, [member.did, removed.did])

    let first = try await post(owner, listed: [member.did, removed.did, outsider.did])
    XCTAssertEqual(Set(first.outcome.recipients), [member.did, removed.did])
    XCTAssertEqual(first.outcome.unapproved.map(\.did), [outsider.did])
    for account in [owner, member, removed] {
      let result = await open(account, first)
      XCTAssertEqual(result, .opened(first.picture), account.did)
    }
    let asOutsider = await open(outsider, first)
    XCTAssertEqual(asOutsider, .cannot, "non-member")

    _ = try await owner.circle.approveCircleMember(
      circleID: Self.circleID, did: later.did, includeMissedPosts: true
    )
    let asLater = await open(later, first)
    XCTAssertEqual(asLater, .cannot, "joined after the story, even with missed posts included")

    _ = try await owner.circle.removeCircleMember(circleID: Self.circleID, did: removed.did)
    let second = try await post(owner, listed: [member.did, removed.did, later.did])
    XCTAssertEqual(Set(second.outcome.recipients), [member.did, later.did])
    for account in [owner, member, later] {
      let result = await open(account, second)
      XCTAssertEqual(result, .opened(second.picture), account.did)
    }
    let afterRemoval = await open(removed, second)
    XCTAssertEqual(afterRemoval, .cannot, "removed member, new story")
    // Sealed before the removal: the library still opens it, so withholding the half is all
    // that keeps the removed member out.
    let old = await open(removed, first)
    XCTAssertEqual(old, .opened(first.picture), "removed member, old story with the half")
  }

  func testMembersRemovedDeviceCannotOpenNewStories() async throws {
    let (owner, member) = try await ownerAndMember()
    let second = try await secondDevice(of: member)
    let before = try await post(owner, listed: [member.did])
    let seen = await open(second, before)
    XCTAssertEqual(seen, .opened(before.picture))

    let key = try XCTUnwrap(network.labyrinthDeviceKeyHex(account: member.did, chatDeviceId: deviceID(nextDevice)))
    _ = try await member.client.revokeLabyrinthDevice(targetDeviceId: key)

    let after = try await post(owner, listed: [member.did])
    XCTAssertEqual(after.outcome.recipients, [member.did])
    let kept = await open(member, after)
    XCTAssertEqual(kept, .opened(after.picture), "remaining device")
    let gone = await open(second, after)
    if case .opened = gone {
      XCTFail("the removed device opened a story sealed after its removal")
    }
  }

  /// The owner's epoch moves when a device is added with the recovery code, and again when one
  /// is removed. Readers accept only the owner's latest epoch.
  func testOwnersDeviceChangesEndTheStoriesAlreadyPosted() async throws {
    let (owner, member) = try await ownerAndMember()
    let posted = try await post(owner, listed: [member.did])
    let before = await open(member, posted)
    XCTAssertEqual(before, .opened(posted.picture))

    _ = try await secondDevice(of: owner)
    let afterAdding = await open(member, posted)
    XCTAssertEqual(afterAdding, .untrusted, "after the owner added a device")
    let ownersView = await open(owner, posted)
    XCTAssertEqual(ownersView, .untrusted, "the owner too")

    let fresh = try await post(owner, listed: [member.did])
    let reopened = await open(member, fresh)
    XCTAssertEqual(reopened, .opened(fresh.picture), "the first device can still post")
  }

  // MARK: - Accounts

  private func deviceID(_ number: Int) -> String {
    String(format: "57000000-0000-4000-8000-%012d", number)
  }

  private func makeClient(_ did: String) async throws -> MLSClientCoordinator {
    nextDevice += 1
    let root = FileManager.default.temporaryDirectory
      .appendingPathComponent("CatbirdStory-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
    roots.append(root)
    let config = CatbirdMlsClientConfig(
      storageRoot: root.path,
      accountDid: did,
      deviceId: deviceID(nextDevice),
      homeDsDid: NativeArchiveMockNetwork.dsDid,
      homeDsEndpoint: NativeArchiveMockNetwork.dsEndpoint,
      pdsEndpoint: NativeArchiveMockNetwork.pdsEndpoint(for: did)
    )
    let keystore = KeychainPlatformKeyStore(
      service: "blue.catbird.mls.story.\(UUID().uuidString)", backend: RecordingKeychainBackend()
    )
    let transport = PetrelPlatformTransport(
      homeDsEndpoint: URL(string: NativeArchiveMockNetwork.dsEndpoint),
      httpOverride: { NativeArchiveMockNetwork.shared.handle($0) }
    )
    let client = try await MainActor.run {
      try MLSClientCoordinator(config: config, keystore: keystore, transport: transport)
    }
    clients.append(client)
    _ = try await client.enrollDevice(grantedScopes: MLSAppGroupStorage.requiredSpacesScopes)
    return client
  }

  private func account(_ did: String, _ client: MLSClientCoordinator, code: String?) async -> Account {
    let (story, circle) = await MainActor.run { (client.circleStoryCrypto(), client.circleCrypto()) }
    return Account(did: did, client: client, recoveryCode: code, story: story, circle: circle)
  }

  private func enrol(_ did: String) async throws -> Account {
    let client = try await makeClient(did)
    let code = try await client.setupRecoveryCode()
    return await account(did, client, code: code)
  }

  private func secondDevice(of account: Account) async throws -> Account {
    let client = try await makeClient(account.did)
    _ = try await client.restoreWithRecoveryCode(XCTUnwrap(account.recoveryCode))
    return await self.account(account.did, client, code: nil)
  }

  private func confirm(_ owner: Account, _ approved: [String]) async throws {
    _ = try await owner.circle.confirmCircleRoster(
      CircleRosterConfirmRequest(
        circleId: Self.circleID, spaceUri: Self.spaceURI, approvedDids: approved, rejectedDids: [],
        serverMemberDids: [], newMembersSeeHistory: false, serverHighestKeyVersion: 0
      )
    )
  }

  private func ownerAndMember() async throws -> (Account, Account) {
    let owner = try await enrol(Self.ownerDID)
    let member = try await enrol(Self.memberDID)
    try await confirm(owner, [member.did])
    return (owner, member)
  }

  // MARK: - Posting and reading

  private func post(_ owner: Account, listed: [String], alt: String? = "alt", size: Bool = true) async throws -> Posted {
    nextStory += 1
    let plaintext = Data((0 ..< 4096).map { UInt8(truncatingIfNeeded: $0 &* 31 &+ nextStory) })
    let blob = try BlobCrypto.encrypt(plaintext: plaintext)
    let picture = CircleStoryPictureKey(
      cid: CID.fromBlob(blob.ciphertext).string, key: blob.key, iv: blob.iv, sha256: blob.sha256,
      mimeType: "image/jpeg", alt: alt, width: size ? 1080 : nil, height: size ? 1920 : nil
    )
    let storyURI = "at://\(owner.did)/blue.catbird.circle.story/3kstory00000\(nextStory)"
    // Whole milliseconds, as the app does.
    let createdAt = Date(timeIntervalSince1970: (Date().timeIntervalSince1970 * 1000).rounded(.down) / 1000)
    let outcome = try await owner.story.sealStory(
      CircleStoryDraft(
        circleID: Self.circleID, spaceURI: Self.spaceURI, storyURI: storyURI, createdAt: createdAt,
        expiresAt: createdAt.addingTimeInterval(86400), picture: picture, serverMemberDIDs: listed,
        serverHighestKeyVersion: 0, now: createdAt
      )
    )

    // Written with `sealed` spliced in verbatim, as `CircleStoryRecord.json` does.
    let record = #"{"$type":"blue.catbird.circle.story","circleId":"\#(Self.circleID)","#
      + #""createdAt":"\#(outcome.createdAt)","expiresAt":"\#(outcome.expiresAt)","#
      + #""picture":{"$type":"blob","ref":{"$link":"\#(picture.cid)"},"mimeType":"application/octet-stream","#
      + #""size":\#(blob.ciphertext.count)},"sealed":\#(outcome.sealedJSON)}"#

    // The server keeps the value, not the bytes: keys come back sorted and `$bytes` unpadded.
    let served = try XCTUnwrap(try mapBytes(object(record)) { unpadded($0) } as? [String: Any])
    let sealed = try json(XCTUnwrap(served["sealed"] as? [String: Any]), .sortedKeys)
    let story = try SealedCircleStory(
      sealedJSON: sealed, circleID: XCTUnwrap(served["circleId"] as? String), spaceURI: Self.spaceURI,
      storyURI: storyURI, authorDID: owner.did, createdAt: XCTUnwrap(served["createdAt"] as? String),
      expiresAt: XCTUnwrap(served["expiresAt"] as? String)
    )
    return Posted(
      outcome: outcome, record: record, story: story, plaintext: plaintext, blob: blob, picture: picture,
      createdAt: createdAt
    )
  }

  private func open(
    _ account: Account, _ posted: Posted, story: SealedCircleStory? = nil, sealedJSON: String? = nil,
    half: Data? = nil, now: Date? = nil
  ) async -> Outcome {
    let base = story ?? posted.story
    let read = SealedCircleStory(
      sealedJSON: sealedJSON ?? base.sealedJSON, circleID: base.circleID, spaceURI: base.spaceURI,
      storyURI: base.storyURI, authorDID: base.authorDID, createdAt: base.createdAt, expiresAt: base.expiresAt
    )
    do {
      let key = try await account.story.openStory(
        read, serviceHalf: half ?? posted.half, now: now ?? posted.createdAt.addingTimeInterval(1)
      )
      return key.map(Outcome.opened) ?? .cannot
    } catch let error as CircleCryptoError {
      switch error {
      case .notOpenable: return .notOpenable
      case .untrusted: return .untrusted
      case .malformed: return .malformed
      case .unavailable: return .unavailable
      case .needsConfirmation, .unrecordedKeyVersion:
        XCTFail("unexpected \(error)")
        return .unavailable
      }
    } catch {
      XCTFail("not a CircleCryptoError: \(error)")
      return .unavailable
    }
  }

  // MARK: - JSON

  private func text(_ data: Data) throws -> String {
    try XCTUnwrap(String(bytes: data, encoding: .utf8))
  }

  private func object(_ text: String) throws -> [String: Any] {
    try XCTUnwrap(JSONSerialization.jsonObject(with: Data(text.utf8)) as? [String: Any])
  }

  private func json(
    _ value: Any, _ options: JSONSerialization.WritingOptions = [], escapeSlashes: Bool = false
  ) throws -> String {
    var options = options
    if !escapeSlashes {
      options.insert(.withoutEscapingSlashes)
    }
    return try text(JSONSerialization.data(withJSONObject: value, options: options))
  }

  private func mapBytes(_ value: Any, _ change: (String) -> String) -> Any {
    if let map = value as? [String: Any] {
      if map.count == 1, let text = map["$bytes"] as? String {
        return ["$bytes": change(text)]
      }
      return map.mapValues { mapBytes($0, change) }
    }
    if let list = value as? [Any] {
      return list.map { mapBytes($0, change) }
    }
    return value
  }

  private func unpadded(_ text: String) -> String {
    String(text.prefix { $0 != "=" })
  }

  private func padded(_ text: String) -> String {
    let bare = unpadded(text)
    return bare + String(repeating: "=", count: (4 - bare.count % 4) % 4)
  }

  /// One character in the middle changed, so that leading type and version bytes stay valid.
  private func flipped(_ text: String) -> String {
    let middle = text.index(text.startIndex, offsetBy: text.count / 2)
    return text[..<middle] + (text[middle] == "A" ? "B" : "A") + text[text.index(after: middle)...]
  }
}
