import CatbirdMLSCoreMacrosPlugin
import SwiftSyntaxMacros
import SwiftSyntaxMacrosTestSupport
import XCTest

final class PublicInitMacroTests: XCTestCase {
  private let testMacros: [String: any Macro.Type] = [
    "PublicInit": PublicInitMacro.self,
    "PublicInitIgnore": PublicInitIgnoreMacro.self,
    "PublicInitDefault": PublicInitDefaultMacro.self,
  ]

  func testBasicStructLetAndVar() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct MLSMessageReaction: Codable, Sendable, Hashable {
        public let messageId: String
        public let reaction: String
        public var senderDID: String
        public let reactedAt: Date
      }
      """,
      expandedSource: """
        public struct MLSMessageReaction: Codable, Sendable, Hashable {
          public let messageId: String
          public let reaction: String
          public var senderDID: String
          public let reactedAt: Date

          public init(
            messageId: String,
            reaction: String,
            senderDID: String,
            reactedAt: Date
          ) {
            self.messageId = messageId
            self.reaction = reaction
            self.senderDID = senderDID
            self.reactedAt = reactedAt
          }
        }
        """,
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testClassSupport() {
    assertMacroExpansion(
      """
      @PublicInit
      public final class Box {
        public let id: String
        public var count: Int = 0
      }
      """,
      expandedSource: """
        public final class Box {
          public let id: String
          public var count: Int = 0

          public init(
            id: String,
            count: Int = 0
          ) {
            self.id = id
            self.count = count
          }
        }
        """,
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testSkipsStaticClassLazyComputedAndInitializedLet() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct Sample {
        public static let sharedVersion = 1
        public static var globalFlag: Bool = false
        private let fixedConstant = "fixed"
        public let explicitConstant: Int = 42
        public lazy var expensive: String = "lazy"
        public let id: String
        public var label: String = "default"
        public var observerProp: Int {
          willSet { _ = newValue }
          didSet { _ = oldValue }
        }
        public var computedShorthand: String { id }
        public var computedExplicit: String {
          get { id }
          set { _ = newValue }
        }
      }
      """,
      expandedSource: """
        public struct Sample {
          public static let sharedVersion = 1
          public static var globalFlag: Bool = false
          private let fixedConstant = "fixed"
          public let explicitConstant: Int = 42
          public lazy var expensive: String = "lazy"
          public let id: String
          public var label: String = "default"
          public var observerProp: Int {
            willSet { _ = newValue }
            didSet { _ = oldValue }
          }
          public var computedShorthand: String { id }
          public var computedExplicit: String {
            get { id }
            set { _ = newValue }
          }

          public init(
            id: String,
            label: String = "default",
            observerProp: Int
          ) {
            self.id = id
            self.label = label
            self.observerProp = observerProp
          }
        }
        """,
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testVarDefaultsAndOptionalOptionFalseByDefault() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct Ticket {
        public let wsURL: URL
        public let cursor: String?
        public var retries: Int = 3
        public var expiresAt: String? = nil
      }
      """,
      expandedSource: """
        public struct Ticket {
          public let wsURL: URL
          public let cursor: String?
          public var retries: Int = 3
          public var expiresAt: String? = nil

          public init(
            wsURL: URL,
            cursor: String?,
            retries: Int = 3,
            expiresAt: String? = nil
          ) {
            self.wsURL = wsURL
            self.cursor = cursor
            self.retries = retries
            self.expiresAt = expiresAt
          }
        }
        """,
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testDefaultOptionalsToNilTrue() {
    assertMacroExpansion(
      """
      @PublicInit(defaultOptionalsToNil: true)
      public struct Payload {
        @PublicInitDefault(1)
        public let version: Int
        public let required: String
        public let title: String?
        public let explicitOptional: Optional<Int>
        public let qualifiedOptional: Swift.Optional<Bool>
        public var customVarOptional: String? = "preset"
        @PublicInitDefault("named")
        public let customLetOptional: String?
      }
      """,
      expandedSource: """
        public struct Payload {
          public let version: Int
          public let required: String
          public let title: String?
          public let explicitOptional: Optional<Int>
          public let qualifiedOptional: Swift.Optional<Bool>
          public var customVarOptional: String? = "preset"
          public let customLetOptional: String?

          public init(
            version: Int = 1,
            required: String,
            title: String? = nil,
            explicitOptional: Optional<Int> = nil,
            qualifiedOptional: Swift.Optional<Bool> = nil,
            customVarOptional: String? = "preset",
            customLetOptional: String? = "named"
          ) {
            self.version = version
            self.required = required
            self.title = title
            self.explicitOptional = explicitOptional
            self.qualifiedOptional = qualifiedOptional
            self.customVarOptional = customVarOptional
            self.customLetOptional = customLetOptional
          }
        }
        """,
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testPublicInitIgnoreAndDefault() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct Config {
        @PublicInitDefault(24 * 60 * 60)
        public let cleanupInterval: TimeInterval
        @PublicInitDefault(Date())
        public let occurredAt: Date
        @PublicInitIgnore
        private var cache: [String: Int] = [:]
        public let name: String
      }
      """,
      expandedSource: """
        public struct Config {
          public let cleanupInterval: TimeInterval
          public let occurredAt: Date
          private var cache: [String: Int] = [:]
          public let name: String

          public init(
            cleanupInterval: TimeInterval = 24 * 60 * 60,
            occurredAt: Date = Date(),
            name: String
          ) {
            self.cleanupInterval = cleanupInterval
            self.occurredAt = occurredAt
            self.name = name
          }
        }
        """,
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testClosureEscapingAndConcurrencyAttributes() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct Callbacks {
        public let simple: () -> Void
        public let asyncThrowing: (Data) async throws -> UInt32
        public let sendable: @Sendable () -> Date
        public let mainActor: @MainActor (UInt32) -> Void
        public let combined: @MainActor @Sendable (Data) async throws -> UInt32
        public let parenthesized: (() -> Void)
        public let parenthesizedSendable: (@Sendable () -> Void)
        public let optionalClosure: (() -> Void)?
        public let optionalSendable: (@Sendable () -> Void)?
        public let genericOptionalClosure: Optional<() -> Void>
        public let closureArray: [() -> Void]
        public var defaultedClosure: @Sendable () -> Date = { Date() }
      }
      """,
      expandedSource: """
        public struct Callbacks {
          public let simple: () -> Void
          public let asyncThrowing: (Data) async throws -> UInt32
          public let sendable: @Sendable () -> Date
          public let mainActor: @MainActor (UInt32) -> Void
          public let combined: @MainActor @Sendable (Data) async throws -> UInt32
          public let parenthesized: (() -> Void)
          public let parenthesizedSendable: (@Sendable () -> Void)
          public let optionalClosure: (() -> Void)?
          public let optionalSendable: (@Sendable () -> Void)?
          public let genericOptionalClosure: Optional<() -> Void>
          public let closureArray: [() -> Void]
          public var defaultedClosure: @Sendable () -> Date = { Date() }

          public init(
            simple: @escaping () -> Void,
            asyncThrowing: @escaping (Data) async throws -> UInt32,
            sendable: @escaping @Sendable () -> Date,
            mainActor: @escaping @MainActor (UInt32) -> Void,
            combined: @escaping @MainActor @Sendable (Data) async throws -> UInt32,
            parenthesized: @escaping () -> Void,
            parenthesizedSendable: @escaping @Sendable () -> Void,
            optionalClosure: (() -> Void)?,
            optionalSendable: (@Sendable () -> Void)?,
            genericOptionalClosure: Optional<() -> Void>,
            closureArray: [() -> Void],
            defaultedClosure: @escaping @Sendable () -> Date = {
              Date()
            }
          ) {
            self.simple = simple
            self.asyncThrowing = asyncThrowing
            self.sendable = sendable
            self.mainActor = mainActor
            self.combined = combined
            self.parenthesized = parenthesized
            self.parenthesizedSendable = parenthesizedSendable
            self.optionalClosure = optionalClosure
            self.optionalSendable = optionalSendable
            self.genericOptionalClosure = genericOptionalClosure
            self.closureArray = closureArray
            self.defaultedClosure = defaultedClosure
          }
        }
        """,
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testComplexTypesAndBacktickedIdentifiers() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct Outcome {
        public let `default`: String
        public let excluded: [(did: String, reason: String)]
        public let source: any SomeProtocol
      }
      """,
      expandedSource: """
        public struct Outcome {
          public let `default`: String
          public let excluded: [(did: String, reason: String)]
          public let source: any SomeProtocol

          public init(
            `default`: String,
            excluded: [(did: String, reason: String)],
            source: any SomeProtocol
          ) {
            self.`default` = `default`
            self.excluded = excluded
            self.source = source
          }
        }
        """,
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testEmptyStructSynthesizesZeroArgInit() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct EmptyMarker {
        public static let version = 1
        public var computed: Int { 0 }
      }
      """,
      expandedSource: """
        public struct EmptyMarker {
          public static let version = 1
          public var computed: Int { 0 }

          public init() {
          }
        }
        """,
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  // MARK: - Diagnostics

  func testDiagnosticOnEnum() {
    assertMacroExpansion(
      """
      @PublicInit
      public enum NotAStruct {
        case a
      }
      """,
      expandedSource: """
        public enum NotAStruct {
          case a
        }
        """,
      diagnostics: [
        DiagnosticSpec(
          message: "'@PublicInit' can only be applied to a 'struct' or 'class'",
          line: 1,
          column: 1
        )
      ],
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testDiagnosticOnActor() {
    assertMacroExpansion(
      """
      @PublicInit
      public actor NotAllowed {
        public let value: Int
      }
      """,
      expandedSource: """
        public actor NotAllowed {
          public let value: Int
        }
        """,
      diagnostics: [
        DiagnosticSpec(
          message: "'@PublicInit' can only be applied to a 'struct' or 'class'",
          line: 1,
          column: 1
        )
      ],
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testDiagnosticOnMissingTypeAnnotation() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct MissingType {
        public var count = 0
      }
      """,
      expandedSource: """
        public struct MissingType {
          public var count = 0
        }
        """,
      diagnostics: [
        DiagnosticSpec(
          message: "'@PublicInit' requires an explicit type annotation on stored property 'count'",
          line: 3,
          column: 14
        )
      ],
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testDiagnosticOnNonLiteralDefaultOptionalsArgument() {
    assertMacroExpansion(
      """
      @PublicInit(defaultOptionalsToNil: flag)
      public struct BadArg {
        public let name: String
      }
      """,
      expandedSource: """
        public struct BadArg {
          public let name: String
        }
        """,
      diagnostics: [
        DiagnosticSpec(
          message: "'defaultOptionalsToNil' must be a boolean literal ('true' or 'false')",
          line: 1,
          column: 13
        )
      ],
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testDiagnosticOnConflictingIgnoreAndDefault() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct Conflict {
        @PublicInitIgnore
        @PublicInitDefault(1)
        public let value: Int
      }
      """,
      expandedSource: """
        public struct Conflict {
          public let value: Int
        }
        """,
      diagnostics: [
        DiagnosticSpec(
          message: "'@PublicInitDefault' cannot be combined with '@PublicInitIgnore'",
          line: 4,
          column: 3
        )
      ],
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testDiagnosticOnDefaultWithInitializedLet() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct InitLet {
        @PublicInitDefault(2)
        public let value: Int = 1
      }
      """,
      expandedSource: """
        public struct InitLet {
          public let value: Int = 1
        }
        """,
      diagnostics: [
        DiagnosticSpec(
          message: "'@PublicInitDefault' cannot be used on a 'let' property that already has an initial value",
          line: 3,
          column: 3
        )
      ],
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testDiagnosticOnDefaultWithInitializedVar() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct InitVar {
        @PublicInitDefault(2)
        public var value: Int = 1
      }
      """,
      expandedSource: """
        public struct InitVar {
          public var value: Int = 1
        }
        """,
      diagnostics: [
        DiagnosticSpec(
          message: "'@PublicInitDefault' is redundant on 'var' property 'value' which already has an initial value",
          line: 3,
          column: 3
        )
      ],
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testDiagnosticOnDefaultWithStaticOrComputedProperty() {
    assertMacroExpansion(
      """
      @PublicInit
      public struct BadTargets {
        @PublicInitDefault(1)
        public static let a: Int = 1
        @PublicInitDefault(2)
        public var b: Int { 2 }
      }
      """,
      expandedSource: """
        public struct BadTargets {
          public static let a: Int = 1
          public var b: Int { 2 }
        }
        """,
      diagnostics: [
        DiagnosticSpec(
          message: "'@PublicInitDefault' cannot be used on a static property",
          line: 3,
          column: 3
        ),
        DiagnosticSpec(
          message: "'@PublicInitDefault' cannot be used on a computed property",
          line: 5,
          column: 3
        ),
      ],
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }

  func testDiagnosticOnMarkersAttachedToFunction() {
    assertMacroExpansion(
      """
      @PublicInitIgnore
      func helper() {}
      """,
      expandedSource: """
        func helper() {}
        """,
      diagnostics: [
        DiagnosticSpec(
          message: "'@PublicInitIgnore' can only be applied to a property declaration",
          line: 1,
          column: 1
        )
      ],
      macros: testMacros,
      indentationWidth: .spaces(2)
    )
  }
}
