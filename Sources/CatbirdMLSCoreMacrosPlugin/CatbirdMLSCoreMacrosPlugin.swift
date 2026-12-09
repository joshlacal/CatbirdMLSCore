import SwiftCompilerPlugin
import SwiftSyntaxMacros

@main
struct CatbirdMLSCoreMacrosPlugin: CompilerPlugin {
  let providingMacros: [Macro.Type] = [
    PublicInitMacro.self,
    PublicInitIgnoreMacro.self,
    PublicInitDefaultMacro.self,
  ]
}
