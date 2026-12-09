import SwiftDiagnostics
import SwiftSyntax
import SwiftSyntaxBuilder
import SwiftSyntaxMacros

// MARK: - Diagnostics

enum PublicInitDiagnostic: DiagnosticMessage, Equatable {
  case requiresStructOrClass
  case invalidDefaultOptionalsArgument
  case missingTypeAnnotation(propertyName: String)
  case unsupportedPattern
  case conflictingIgnoreAndDefault
  case defaultOnInitializedLet
  case defaultOnUnsupportedProperty(String)
  case redundantDefaultOnInitializedVar(propertyName: String)
  case defaultOnMultiBindingDeclaration
  case invalidDefaultArgument
  case markerRequiresProperty(String)

  var message: String {
    switch self {
    case .requiresStructOrClass:
      return "'@PublicInit' can only be applied to a 'struct' or 'class'"
    case .invalidDefaultOptionalsArgument:
      return "'defaultOptionalsToNil' must be a boolean literal ('true' or 'false')"
    case .missingTypeAnnotation(let propertyName):
      return "'@PublicInit' requires an explicit type annotation on stored property '\(propertyName)'"
    case .unsupportedPattern:
      return "'@PublicInit' only supports simple identifier property declarations"
    case .conflictingIgnoreAndDefault:
      return "'@PublicInitDefault' cannot be combined with '@PublicInitIgnore'"
    case .defaultOnInitializedLet:
      return "'@PublicInitDefault' cannot be used on a 'let' property that already has an initial value"
    case .defaultOnUnsupportedProperty(let kind):
      return "'@PublicInitDefault' cannot be used on a \(kind) property"
    case .redundantDefaultOnInitializedVar(let propertyName):
      return "'@PublicInitDefault' is redundant on 'var' property '\(propertyName)' which already has an initial value"
    case .defaultOnMultiBindingDeclaration:
      return "'@PublicInitDefault' cannot be applied to a declaration with multiple bindings"
    case .invalidDefaultArgument:
      return "'@PublicInitDefault' requires a single default value expression"
    case .markerRequiresProperty(let marker):
      return "'\(marker)' can only be applied to a property declaration"
    }
  }

  var diagnosticID: MessageID {
    let id: String
    switch self {
    case .requiresStructOrClass: id = "requires-struct-or-class"
    case .invalidDefaultOptionalsArgument: id = "invalid-default-optionals-argument"
    case .missingTypeAnnotation: id = "missing-type-annotation"
    case .unsupportedPattern: id = "unsupported-pattern"
    case .conflictingIgnoreAndDefault: id = "conflicting-ignore-and-default"
    case .defaultOnInitializedLet: id = "default-on-initialized-let"
    case .defaultOnUnsupportedProperty: id = "default-on-unsupported-property"
    case .redundantDefaultOnInitializedVar: id = "redundant-default-on-initialized-var"
    case .defaultOnMultiBindingDeclaration: id = "default-on-multi-binding-declaration"
    case .invalidDefaultArgument: id = "invalid-default-argument"
    case .markerRequiresProperty: id = "marker-requires-property"
    }
    return MessageID(domain: "CatbirdMLSCoreMacrosPlugin.PublicInit", id: id)
  }

  var severity: DiagnosticSeverity {
    .error
  }
}

// MARK: - @PublicInit

public struct PublicInitMacro: MemberMacro {
  private struct StoredParameter {
    let name: String
    let typeDescription: String
    let defaultExpression: String?
  }

  public static func expansion(
    of node: AttributeSyntax,
    providingMembersOf declaration: some DeclGroupSyntax,
    conformingTo protocols: [TypeSyntax],
    in context: some MacroExpansionContext
  ) throws -> [DeclSyntax] {
    let memberBlock: MemberBlockSyntax
    if let structDecl = declaration.as(StructDeclSyntax.self) {
      memberBlock = structDecl.memberBlock
    } else if let classDecl = declaration.as(ClassDeclSyntax.self) {
      memberBlock = classDecl.memberBlock
    } else {
      context.diagnose(
        Diagnostic(
          node: Syntax(node),
          message: PublicInitDiagnostic.requiresStructOrClass
        )
      )
      return []
    }

    guard let defaultOptionalsToNil = parseDefaultOptionalsToNil(from: node, in: context) else {
      return []
    }

    var parameters: [StoredParameter] = []
    var hasErrors = false

    for member in memberBlock.members {
      guard let varDecl = member.decl.as(VariableDeclSyntax.self) else {
        continue
      }

      let ignoreAttr = findAttribute(named: "PublicInitIgnore", in: varDecl.attributes)
      let defaultAttr = findAttribute(named: "PublicInitDefault", in: varDecl.attributes)

      if let defaultAttr, ignoreAttr != nil {
        context.diagnose(
          Diagnostic(
            node: Syntax(defaultAttr),
            message: PublicInitDiagnostic.conflictingIgnoreAndDefault
          )
        )
        hasErrors = true
        continue
      }

      if hasModifier(varDecl.modifiers, matching: [.keyword(.static), .keyword(.class)]) {
        if let defaultAttr {
          context.diagnose(
            Diagnostic(
              node: Syntax(defaultAttr),
              message: PublicInitDiagnostic.defaultOnUnsupportedProperty("static")
            )
          )
          hasErrors = true
        }
        continue
      }

      if hasModifier(varDecl.modifiers, matching: [.keyword(.lazy)]) {
        if let defaultAttr {
          context.diagnose(
            Diagnostic(
              node: Syntax(defaultAttr),
              message: PublicInitDiagnostic.defaultOnUnsupportedProperty("lazy")
            )
          )
          hasErrors = true
        }
        continue
      }

      if ignoreAttr != nil {
        continue
      }

      let isLet = varDecl.bindingSpecifier.tokenKind == .keyword(.let)

      for binding in varDecl.bindings {
        if isComputedProperty(binding) {
          if let defaultAttr {
            context.diagnose(
              Diagnostic(
                node: Syntax(defaultAttr),
                message: PublicInitDiagnostic.defaultOnUnsupportedProperty("computed")
              )
            )
            hasErrors = true
          }
          continue
        }

        // Skip `let` properties that already have an initializer expression (immutable constants).
        if isLet, binding.initializer != nil {
          if let defaultAttr {
            context.diagnose(
              Diagnostic(
                node: Syntax(defaultAttr),
                message: PublicInitDiagnostic.defaultOnInitializedLet
              )
            )
            hasErrors = true
          }
          continue
        }

        guard let identifierPattern = binding.pattern.as(IdentifierPatternSyntax.self) else {
          context.diagnose(
            Diagnostic(
              node: Syntax(binding.pattern),
              message: PublicInitDiagnostic.unsupportedPattern
            )
          )
          hasErrors = true
          continue
        }

        let propertyName = identifierPattern.identifier.trimmedDescription

        guard let typeAnnotation = binding.typeAnnotation else {
          context.diagnose(
            Diagnostic(
              node: Syntax(binding),
              message: PublicInitDiagnostic.missingTypeAnnotation(propertyName: propertyName)
            )
          )
          hasErrors = true
          continue
        }

        let defaultExpression: String?
        if let defaultAttr {
          if !isLet, binding.initializer != nil {
            context.diagnose(
              Diagnostic(
                node: Syntax(defaultAttr),
                message: PublicInitDiagnostic.redundantDefaultOnInitializedVar(propertyName: propertyName)
              )
            )
            hasErrors = true
            continue
          }
          if varDecl.bindings.count > 1 {
            context.diagnose(
              Diagnostic(
                node: Syntax(defaultAttr),
                message: PublicInitDiagnostic.defaultOnMultiBindingDeclaration
              )
            )
            hasErrors = true
            continue
          }
          guard let extracted = extractSingleArgumentExpression(from: defaultAttr) else {
            context.diagnose(
              Diagnostic(
                node: Syntax(defaultAttr),
                message: PublicInitDiagnostic.invalidDefaultArgument
              )
            )
            hasErrors = true
            continue
          }
          defaultExpression = extracted
        } else if let initializer = binding.initializer {
          // Only `var` reaches here because initialized `let` properties were skipped above.
          defaultExpression = initializer.value.trimmedDescription
        } else if defaultOptionalsToNil, isOptionalType(typeAnnotation.type) {
          defaultExpression = "nil"
        } else {
          defaultExpression = nil
        }

        let typeDescription = parameterTypeDescription(for: typeAnnotation.type)
        parameters.append(
          StoredParameter(
            name: propertyName,
            typeDescription: typeDescription,
            defaultExpression: defaultExpression
          )
        )
      }
    }

    if hasErrors {
      return []
    }

    if parameters.isEmpty {
      return [DeclSyntax("public init() {}")]
    }

    let paramLines = parameters.map { param -> String in
      if let defaultExpression = param.defaultExpression {
        return "  \(param.name): \(param.typeDescription) = \(defaultExpression)"
      }
      return "  \(param.name): \(param.typeDescription)"
    }.joined(separator: ",\n")

    let assignmentLines = parameters.map { param in
      "  self.\(param.name) = \(param.name)"
    }.joined(separator: "\n")

    let initSource = """
      public init(
      \(paramLines)
      ) {
      \(assignmentLines)
      }
      """

    return [DeclSyntax(stringLiteral: initSource)]
  }

  // MARK: - Helpers

  private static func parseDefaultOptionalsToNil(
    from node: AttributeSyntax,
    in context: some MacroExpansionContext
  ) -> Bool? {
    guard let arguments = node.arguments else {
      return false
    }
    guard case .argumentList(let list) = arguments else {
      context.diagnose(
        Diagnostic(
          node: Syntax(arguments),
          message: PublicInitDiagnostic.invalidDefaultOptionalsArgument
        )
      )
      return nil
    }
    if list.isEmpty {
      return false
    }
    guard list.count == 1,
          let first = list.first,
          first.label?.text == "defaultOptionalsToNil",
          let boolLiteral = first.expression.as(BooleanLiteralExprSyntax.self)
    else {
      context.diagnose(
        Diagnostic(
          node: Syntax(arguments),
          message: PublicInitDiagnostic.invalidDefaultOptionalsArgument
        )
      )
      return nil
    }
    return boolLiteral.literal.tokenKind == .keyword(.true)
  }

  private static func hasModifier(
    _ modifiers: DeclModifierListSyntax,
    matching kinds: [TokenKind]
  ) -> Bool {
    modifiers.contains { modifier in
      kinds.contains(modifier.name.tokenKind)
    }
  }

  private static func isComputedProperty(_ binding: PatternBindingSyntax) -> Bool {
    guard let accessorBlock = binding.accessorBlock else {
      return false
    }
    switch accessorBlock.accessors {
    case .getter:
      return true
    case .accessors(let accessors):
      // Stored properties may have `willSet` and/or `didSet` observers;
      // any other accessor (`get`, `set`, `_read`, `_modify`, `init`, etc.) is computed.
      return accessors.contains { accessor in
        let kind = accessor.accessorSpecifier.tokenKind
        return kind != .keyword(.willSet) && kind != .keyword(.didSet)
      }
    }
  }

  private static func attributeSimpleName(_ attribute: AttributeSyntax) -> String? {
    let name = attribute.attributeName
    if let ident = name.as(IdentifierTypeSyntax.self) {
      return ident.name.text
    }
    if let member = name.as(MemberTypeSyntax.self) {
      return member.name.text
    }
    return nil
  }

  private static func findAttribute(
    named targetName: String,
    in attributes: AttributeListSyntax
  ) -> AttributeSyntax? {
    for element in attributes {
      if case .attribute(let attr) = element,
         attributeSimpleName(attr) == targetName
      {
        return attr
      }
    }
    return nil
  }

  private static func extractSingleArgumentExpression(from attribute: AttributeSyntax) -> String? {
    guard case .argumentList(let args) = attribute.arguments,
          args.count == 1,
          let only = args.first
    else {
      return nil
    }
    return only.expression.trimmedDescription
  }

  private static func unwrapSingleElementUnlabeledTuple(_ type: TypeSyntax) -> TypeSyntax {
    var current = type
    while let tuple = current.as(TupleTypeSyntax.self),
          tuple.elements.count == 1,
          let only = tuple.elements.first,
          only.firstName == nil,
          only.secondName == nil,
          only.ellipsis == nil
    {
      current = only.type
    }
    return current
  }

  private static func isOptionalType(_ type: TypeSyntax) -> Bool {
    let unwrapped = unwrapSingleElementUnlabeledTuple(type)
    if unwrapped.is(OptionalTypeSyntax.self) {
      return true
    }
    if let identifier = unwrapped.as(IdentifierTypeSyntax.self),
       identifier.name.text == "Optional",
       identifier.genericArgumentClause != nil
    {
      return true
    }
    if let member = unwrapped.as(MemberTypeSyntax.self),
       member.name.text == "Optional",
       member.genericArgumentClause != nil,
       let base = member.baseType.as(IdentifierTypeSyntax.self),
       base.name.text == "Swift"
    {
      return true
    }
    return false
  }

  private static func isNonOptionalFunctionType(_ type: TypeSyntax) -> Bool {
    let unwrapped = unwrapSingleElementUnlabeledTuple(type)
    if unwrapped.is(FunctionTypeSyntax.self) {
      return true
    }
    if let attributed = unwrapped.as(AttributedTypeSyntax.self) {
      return isNonOptionalFunctionType(attributed.baseType)
    }
    return false
  }

  private static func hasEscapingAttribute(_ type: TypeSyntax) -> Bool {
    let unwrapped = unwrapSingleElementUnlabeledTuple(type)
    guard let attributed = unwrapped.as(AttributedTypeSyntax.self) else {
      return false
    }
    for element in attributed.attributes {
      if case .attribute(let attr) = element,
         attributeSimpleName(attr) == "escaping"
      {
        return true
      }
    }
    return hasEscapingAttribute(attributed.baseType)
  }

  private static func normalizeFunctionTypeForEscaping(_ type: TypeSyntax) -> TypeSyntax {
    let unwrapped = unwrapSingleElementUnlabeledTuple(type)
    if let attributed = unwrapped.as(AttributedTypeSyntax.self) {
      let normalizedBase = normalizeFunctionTypeForEscaping(attributed.baseType)
      if normalizedBase.trimmedDescription != attributed.baseType.trimmedDescription {
        var copy = attributed
        copy.baseType = normalizedBase
        return TypeSyntax(copy)
      }
    }
    return unwrapped
  }

  private static func parameterTypeDescription(for rawType: TypeSyntax) -> String {
    if isNonOptionalFunctionType(rawType) {
      let normalized = normalizeFunctionTypeForEscaping(rawType)
      let typeText = normalized.trimmedDescription
      if hasEscapingAttribute(normalized) {
        return typeText
      }
      return "@escaping \(typeText)"
    }
    return rawType.trimmedDescription
  }
}

// MARK: - @PublicInitIgnore

public struct PublicInitIgnoreMacro: PeerMacro {
  public static func expansion(
    of node: AttributeSyntax,
    providingPeersOf declaration: some DeclSyntaxProtocol,
    in context: some MacroExpansionContext
  ) throws -> [DeclSyntax] {
    guard declaration.is(VariableDeclSyntax.self) else {
      context.diagnose(
        Diagnostic(
          node: Syntax(node),
          message: PublicInitDiagnostic.markerRequiresProperty("@PublicInitIgnore")
        )
      )
      return []
    }
    return []
  }
}

// MARK: - @PublicInitDefault

public struct PublicInitDefaultMacro: PeerMacro {
  public static func expansion(
    of node: AttributeSyntax,
    providingPeersOf declaration: some DeclSyntaxProtocol,
    in context: some MacroExpansionContext
  ) throws -> [DeclSyntax] {
    guard declaration.is(VariableDeclSyntax.self) else {
      context.diagnose(
        Diagnostic(
          node: Syntax(node),
          message: PublicInitDiagnostic.markerRequiresProperty("@PublicInitDefault")
        )
      )
      return []
    }
    if case .argumentList(let args) = node.arguments, args.count == 1 {
      return []
    }
    context.diagnose(
      Diagnostic(
        node: Syntax(node),
        message: PublicInitDiagnostic.invalidDefaultArgument
      )
    )
    return []
  }
}
