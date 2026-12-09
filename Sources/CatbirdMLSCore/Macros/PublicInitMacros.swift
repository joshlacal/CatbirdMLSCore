/// Synthesizes a memberwise `public init(...)` for stored instance properties of a `struct` or `class`.
///
/// Included properties (in declaration order):
/// - Stored `let` properties without an initial value expression.
/// - Stored `var` properties (any initial value expression becomes the parameter's default value).
/// - Stored properties with `willSet` or `didSet` observers.
///
/// Automatically skipped:
/// - `static`, `class`, and `lazy` properties.
/// - Computed properties (`get`/`set`/`_read`/`_modify`/`init` accessors).
/// - `let` properties that already have an initial value expression.
/// - Properties annotated with `@PublicInitIgnore`.
///
/// Closures and attributes:
/// - Non-optional function types automatically receive `@escaping` while preserving `@Sendable` and
///   actor attributes (such as `@MainActor`).
/// - Optional function types (e.g., `(() -> Void)?` or `Optional<() -> Void>`) do not receive
///   `@escaping`.
///
/// - Parameter defaultOptionalsToNil: When `true`, optional stored properties without an explicit
///   default value receive `= nil` in the synthesized initializer. Defaults to `false`.
@attached(member, names: named(init))
public macro PublicInit(defaultOptionalsToNil: Bool = false) = #externalMacro(
  module: "CatbirdMLSCoreMacrosPlugin",
  type: "PublicInitMacro"
)

/// Excludes a stored property from the `public init(...)` synthesized by `@PublicInit`.
@attached(peer)
public macro PublicInitIgnore() = #externalMacro(
  module: "CatbirdMLSCoreMacrosPlugin",
  type: "PublicInitIgnoreMacro"
)

/// Supplies a parameter default value expression for a stored property in the `public init(...)`
/// synthesized by `@PublicInit`.
///
/// Useful on `let` properties where writing `= value` directly on the property declaration would
/// prevent assignment inside `init` and exclude the property from synthesized `Codable` decoding.
@attached(peer)
public macro PublicInitDefault(_ value: Any?) = #externalMacro(
  module: "CatbirdMLSCoreMacrosPlugin",
  type: "PublicInitDefaultMacro"
)
