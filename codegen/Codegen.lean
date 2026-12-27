import Protobuf
import Codegen.Naming
import Codegen.Validate
import Codegen.Render

open google.protobuf.compiler

namespace Codegen

def supportedResponse
    (files : Array CodeGeneratorResponse.File := #[])
    (error? : Option String := none) : CodeGeneratorResponse := {
  error := error?.map Protobuf.UnvalidatedString.ofString
  file := files
  supported_features := some 3
  minimum_edition := some (1000 : Int32)
  maximum_edition := some (1001 : Int32)
}

def makeResponseFile (file : OutputFile) : CodeGeneratorResponse.File := {
  name := some (Protobuf.UnvalidatedString.ofString file.name)
  content := some (Protobuf.UnvalidatedString.ofString file.content)
}

/-- Decode and generate a response in-process. Every request, validation, and rendering
failure is reported in `CodeGeneratorResponse.error`; no exception escapes. -/
def handleRequest (input : ByteArray) : CodeGeneratorResponse :=
  match Protobuf.decodeThe CodeGeneratorRequest input with
  | .error error =>
      supportedResponse
        (error? := some ("malformed CodeGeneratorRequest: " ++ error.toString))
  | .ok request =>
      match validateAndPlan request with
      | .error error => supportedResponse (error? := some error)
      | .ok plans =>
          match renderServiceModules plans with
          | .error error => supportedResponse (error? := some error)
          | .ok files => supportedResponse (files := files.map makeResponseFile)

end Codegen
