import Foundation
import Testing

@testable import CatbirdMLSCore

@Suite("MLSMessagePayload edit + tolerant decode")
struct MLSMessagePayloadTests {

  // MARK: - Tolerant decode of unrecognized messageType

  @Test("decoding an unrecognized messageType falls back to .unknown instead of throwing")
  func decode_unrecognizedMessageType_fallsBackToUnknown() throws {
    let json = """
      {"version":1,"messageType":"someFutureType"}
      """.data(using: .utf8)!

    let payload = try MLSMessagePayload.decodeFromJSON(json)

    #expect(payload.messageType == .unknown)
    #expect(payload.version == 1)
  }

  @Test("decoding an unrecognized messageType alongside unknown extra fields still succeeds")
  func decode_unrecognizedMessageType_withExtraFields_stillSucceeds() throws {
    let json = """
      {"version":1,"messageType":"pollVote","pollVote":{"optionId":"abc"}}
      """.data(using: .utf8)!

    // Should not throw — unknown top-level fields are simply ignored by Codable,
    // and the unrecognized messageType string falls back to .unknown.
    let payload = try MLSMessagePayload.decodeFromJSON(json)
    #expect(payload.messageType == .unknown)
  }

  @Test("recognized messageType values still decode to their real case, not .unknown")
  func decode_recognizedMessageType_doesNotFallBackToUnknown() throws {
    let json = """
      {"version":1,"messageType":"text","text":"hello"}
      """.data(using: .utf8)!

    let payload = try MLSMessagePayload.decodeFromJSON(json)

    #expect(payload.messageType == .text)
    #expect(payload.text == "hello")
  }

  // MARK: - Edit payload round-trip

  @Test("edit payload round-trips through JSON with camelCase keys")
  func edit_roundTripsWithCamelCaseKeys() throws {
    let payload = MLSMessagePayload.edit(targetMessageId: "01ARZ3NDEKTSV4RRFFQ69G5FAV", newText: "updated text")

    let data = try payload.encodeToJSON()
    let jsonString = String(data: data, encoding: .utf8)!

    // Wire format per spec: {"version":1,"messageType":"edit","edit":{"targetMessageId":"...","newText":"..."}}
    #expect(jsonString.contains("\"messageType\":\"edit\""))
    #expect(jsonString.contains("\"targetMessageId\":\"01ARZ3NDEKTSV4RRFFQ69G5FAV\""))
    #expect(jsonString.contains("\"newText\":\"updated text\""))

    let decoded = try MLSMessagePayload.decodeFromJSON(data)
    #expect(decoded.messageType == .edit)
    #expect(decoded.edit?.targetMessageId == "01ARZ3NDEKTSV4RRFFQ69G5FAV")
    #expect(decoded.edit?.newText == "updated text")
  }

  @Test("edit payload decodes from a hand-written wire-format JSON literal")
  func edit_decodesFromExplicitWireFormat() throws {
    let json = """
      {"version":1,"messageType":"edit","edit":{"targetMessageId":"01ARZ3NDEKTSV4RRFFQ69G5FAV","newText":"hi"}}
      """.data(using: .utf8)!

    let payload = try MLSMessagePayload.decodeFromJSON(json)

    #expect(payload.messageType == .edit)
    #expect(payload.edit?.targetMessageId == "01ARZ3NDEKTSV4RRFFQ69G5FAV")
    #expect(payload.edit?.newText == "hi")
  }


  // MARK: - .unknown must never be encoded

  @Test("recognized message types never encode as the unknown sentinel raw value")
  func encode_neverProducesUnknownSentinel() throws {
    let payloads: [MLSMessagePayload] = [
      .text("hi"),
      .reaction(messageId: "m1", emoji: "🎉", action: .add),
      .edit(targetMessageId: "m1", newText: "edited"),
    ]

    for payload in payloads {
      let data = try payload.encodeToJSON()
      let jsonString = String(data: data, encoding: .utf8)!
      #expect(!jsonString.contains("__unknown__"))
    }
  }

  @Test("undecryptable gap row renders as a system notice")
  func undecryptableGapRowPresentation() {
    let payload = MLSMessagePayload(messageType: .system, text: "message.undecryptable")
    #expect(MLSSystemMessagePresentation.isSystem(payload))
    #expect(MLSSystemMessagePresentation.text(payload) == "This message couldn't be decrypted on this device")
  }

  // MARK: - Reply reference payload

  @Test("replyTo text payload round-trips through JSON without duplicating original plaintext")
  func replyTo_textPayload_roundTripsThroughJSON() throws {
    let payload = MLSMessagePayload.text(
      "Saturday morning works best for me!",
      replyTo: MLSReplyReference(messageId: "01ARZ3NDEKTSV4RRFFQ69G5FAV")
    )

    let data = try payload.encodeToJSON()
    let jsonString = try #require(String(data: data, encoding: .utf8))

    #expect(jsonString.contains("\"messageType\":\"text\""))
    #expect(jsonString.contains("\"replyTo\":{\"messageId\":\"01ARZ3NDEKTSV4RRFFQ69G5FAV\"}"))

    let decoded = try MLSMessagePayload.decodeFromJSON(data)
    #expect(decoded.version == 1)
    #expect(decoded.messageType == .text)
    #expect(decoded.text == "Saturday morning works best for me!")
    #expect(decoded.embed == nil)
    #expect(decoded.replyTo == MLSReplyReference(messageId: "01ARZ3NDEKTSV4RRFFQ69G5FAV"))
  }

  @Test("replyTo payload combined with embed round-trips cleanly")
  func replyTo_withEmbed_roundTrips() throws {
    let linkEmbed = MLSLinkEmbed(url: "https://catbird.blue", title: "Catbird")
    let payload = MLSMessagePayload.text(
      "Check this out",
      embed: .link(linkEmbed),
      replyTo: MLSReplyReference(messageId: "msg-original-1")
    )

    let data = try payload.encodeToJSON()
    let decoded = try MLSMessagePayload.decodeFromJSON(data)

    #expect(decoded.messageType == .text)
    #expect(decoded.text == "Check this out")
    #expect(decoded.replyTo == MLSReplyReference(messageId: "msg-original-1"))
    if case let .link(decodedLink)? = decoded.embed {
      #expect(decodedLink.url == "https://catbird.blue")
      #expect(decodedLink.title == "Catbird")
    } else {
      Issue.record("Expected link embed to round-trip alongside replyTo")
    }
  }

  @Test("plain text payload without replyTo or embed preserves canonical fast-path wire JSON")
  func plainText_withoutReplyTo_preservesFastPathJSON() throws {
    let payload = MLSMessagePayload.text("hello world")

    let data = try payload.encodeToJSON()
    let jsonString = try #require(String(data: data, encoding: .utf8))

    #expect(jsonString == #"{"version":1,"messageType":"text","text":"hello world"}"#)

    let decoded = try MLSMessagePayload.decodeFromJSON(data)
    #expect(decoded.messageType == .text)
    #expect(decoded.text == "hello world")
    #expect(decoded.replyTo == nil)
  }

  @Test("older client decoder without replyTo key decodes reply payload as normal text")
  func replyTo_olderClientDecoder_decodesAsNormalText() throws {
    struct LegacyTextPayload: Decodable {
      let version: Int
      let messageType: String
      let text: String?
    }

    let payload = MLSMessagePayload.text(
      "Count me in!",
      replyTo: MLSReplyReference(messageId: "msg-parent-99")
    )
    let data = try payload.encodeToJSON()

    let legacyDecoded = try JSONDecoder().decode(LegacyTextPayload.self, from: data)
    #expect(legacyDecoded.version == 1)
    #expect(legacyDecoded.messageType == "text")
    #expect(legacyDecoded.text == "Count me in!")
  }

  @Test("hand-written replyTo wire JSON decodes messageId cleanly")
  func replyTo_decodesFromWireJSON() throws {
    let json = Data(
      #"{"version":1,"messageType":"text","text":"Sounds good","replyTo":{"messageId":"msg-wire-42"}}"#.utf8
    )

    let decoded = try MLSMessagePayload.decodeFromJSON(json)
    #expect(decoded.messageType == .text)
    #expect(decoded.text == "Sounds good")
    #expect(decoded.replyTo?.messageId == "msg-wire-42")
  }
}
