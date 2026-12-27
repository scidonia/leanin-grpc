import Protobuf
import Protobuf.Internal.Desc
import Protobuf.Notation
import Protobuf.Elab
import Protobuf.Notation.Syntax
import Protobuf.Versions
import Codegen.Naming

open Protobuf Encoding Notation
open Codegen.Naming
open scoped Protobuf.Notation

#load_proto_file "proto/google/protobuf/compiler/plugin.proto" in "proto"

open google.protobuf
open google.protobuf.compiler

namespace Codegen

inductive RpcKind where
  | unary
  | serverStreaming
  | clientStreaming
  | bidi
  deriving BEq

structure MethodPlan where
  name : String
  path : String
  inputType : String
  outputType : String
  inputModule : String
  outputModule : String
  kind : RpcKind

structure ServicePlan where
  name : String
  clientName : String
  methods : Array MethodPlan

structure ServiceModulePlan where
  outputName : String
  moduleName : String
  packageNamespace : Option String
  packageName : String
  services : Array ServicePlan
  imports : Array String

private structure TypeInfo where
  file : String
  isMessage : Bool

private def parseOptions (param? : Option String) : Std.HashMap String String :=
  match param? with
  | none => ({} : Std.HashMap String String)
  | some param =>
    let entries := param.splitOn ","
    entries.foldl (init := ({} : Std.HashMap String String)) fun acc entry =>
      let entry := entry.trimAscii.toString
      if entry.isEmpty then acc
      else
        match entry.splitOn "=" with
        | [] => acc
        | key :: rest =>
          let key := key.trimAscii.toString
          if key.isEmpty then acc
          else
            let value := String.intercalate "=" rest |>.trimAscii.toString
            acc.insert key value

private def qualifiedDeclKey (pkgKey : String) (component : String) : String :=
  if pkgKey.isEmpty then component else pkgKey ++ "." ++ component

private def validateIdentifier (context : String) (name : String) : Except String String :=
  if isValidProtoIdent name then
    pure name
  else
    throw s!"invalid protobuf identifier {name.quote} ({context})"

private def scanEnums (fileName : String) (pkgKey : String) (pkgParts : List String)
    (prefixParts : List String) (enums : Array EnumDescriptorProto)
    (typeMap : Std.HashMap String TypeInfo) (decls : Std.HashMap String String) :
    Except String (Std.HashMap String TypeInfo × Std.HashMap String String) := do
  let mut tm := typeMap
  let mut ds := decls
  for enumDesc in enums do
    let name ← match enumDesc.name with
      | some name => validateIdentifier s!"enum in file {fileName.quote}" name
      | none => throw s!"invalid protobuf identifier (missing name) in enum of file {fileName.quote}"
    let fullParts := pkgParts ++ prefixParts ++ [name]
    let full := "." ++ String.intercalate "." fullParts
    if tm.contains full then
      throw s!"name collision: proto type `{full}` is declared more than once"
    tm := tm.insert full { file := fileName, isMessage := false }
    if prefixParts.isEmpty then
      let declKey := qualifiedDeclKey pkgKey (schemaNameComponent name)
      if let some previous := ds[declKey]? then
        throw s!"name collision: enum `{full}` collides with {previous}"
      ds := ds.insert declKey s!"enum `{full}`"
  return (tm, ds)

private partial def scanMessages (fileName : String) (pkgKey : String) (pkgParts : List String)
    (prefixParts : List String) (msgs : Array DescriptorProto)
    (typeMap : Std.HashMap String TypeInfo) (decls : Std.HashMap String String) :
    Except String (Std.HashMap String TypeInfo × Std.HashMap String String) := do
  let mut tm := typeMap
  let mut ds := decls
  for msg in msgs do
    let name ← match msg.name with
      | some name => validateIdentifier s!"message in file {fileName.quote}" name
      | none => throw s!"invalid protobuf identifier (missing name) in message of file {fileName.quote}"
    let fullParts := pkgParts ++ prefixParts ++ [name]
    let full := "." ++ String.intercalate "." fullParts
    if tm.contains full then
      throw s!"name collision: proto type `{full}` is declared more than once"
    tm := tm.insert full { file := fileName, isMessage := true }
    if prefixParts.isEmpty then
      let declKey := qualifiedDeclKey pkgKey (schemaNameComponent name)
      if let some previous := ds[declKey]? then
        throw s!"name collision: message `{full}` collides with {previous}"
      ds := ds.insert declKey s!"message `{full}`"
    let childPrefix := prefixParts ++ [name]
    let (tm1, ds1) ← scanMessages fileName pkgKey pkgParts childPrefix msg.nested_type tm ds
    let (tm2, ds2) ← scanEnums fileName pkgKey pkgParts childPrefix msg.enum_type tm1 ds1
    tm := tm2
    ds := ds2
  return (tm, ds)

private def resolveMethodType (typeMap : Std.HashMap String TypeInfo)
    (targetSet : Std.HashMap String PUnit)
    (targetModuleByName : Std.HashMap String String)
    (direction : String) (methodContext : String)
    (raw? : Option String) : Except String (String × String) := do
  let raw ← match raw? with
    | some raw => pure raw
    | none => throw s!"unresolved message type: {methodContext} has no {direction} type"
  if !raw.startsWith "." then
    throw s!"unresolved message type {raw.quote}: {methodContext} {direction} type must be fully qualified with a leading '.'"
  let leanName ← typeReferenceLeanName raw
  let info ← match typeMap[raw]? with
    | some info => pure info
    | none => throw s!"unresolved message type {raw.quote} referenced by {methodContext}"
  unless info.isMessage do
    throw s!"{direction} type {raw.quote} is not a message type ({methodContext})"
  unless targetSet.contains info.file do
    throw s!"{direction} type {raw.quote} is defined in {info.file.quote} which is not listed in file_to_generate ({methodContext})"
  let mod ← match targetModuleByName[info.file]? with
    | some mod => pure mod
    | none => throw s!"{direction} type {raw.quote} is defined in {info.file.quote} which is not listed in file_to_generate ({methodContext})"
  return (leanName, mod)

/-- Decode and validate a `CodeGeneratorRequest`, resolving message types and collecting
service-module plans in target order. -/
def validateAndPlan (request : CodeGeneratorRequest) :
    Except String (Array ServiceModulePlan) := do
  let parameter? ← match request.parameter with
    | none => pure none
    | some value =>
        match value.toString? with
        | some s => pure (some s)
        | none => throw "malformed CodeGeneratorRequest: parameter contains invalid UTF-8"
  let options := parseOptions parameter?
  let rawPrefix ← match options["lean4_prefix"]? with
    | some value => pure value
    | none =>
        throw "lean4_prefix is not specified, you should specify by --lean4_opt=lean4_prefix=..."
  let lean4Prefix ←
    if rawPrefix.isEmpty then
      throw "lean4_prefix is not specified, you should specify by --lean4_opt=lean4_prefix=..."
    else
      normalizeModulePrefix rawPrefix

  let mut filesToGenerate : Array String := #[]
  for value in request.file_to_generate do
    match value.toString? with
    | some s => filesToGenerate := filesToGenerate.push s
    | none => throw "malformed CodeGeneratorRequest: file_to_generate contains invalid UTF-8"
  let mut targetSet : Std.HashMap String PUnit := {}
  for name in filesToGenerate do
    if targetSet.contains name then
      throw s!"file_to_generate `{name}` is listed more than once"
    targetSet := targetSet.insert name ()
  if filesToGenerate.isEmpty then
    return #[]

  let mut messageOutputs : Std.HashMap String String := {}
  let mut messageModules : Std.HashMap String String := {}
  let mut targetModuleByName : Std.HashMap String String := {}
  for name in filesToGenerate do
    let mod ← messageModuleName lean4Prefix name
    let out ← messageOutputName name
    if let some previous := messageModules[mod]? then
      throw s!"file_to_generate `{name}` and `{previous}` map to the same Lean module `{mod}`"
    messageModules := messageModules.insert mod name
    if let some previous := messageOutputs[out]? then
      throw s!"file_to_generate `{name}` and `{previous}` map to the same output file `{out}`"
    messageOutputs := messageOutputs.insert out name
    targetModuleByName := targetModuleByName.insert name mod

  let mut protoByName : Std.HashMap String FileDescriptorProto := {}
  for file in request.proto_file do
    let name ← match file.name with
      | some name => pure name
      | none => throw "proto_file descriptor is missing its name"
    let _ ← normalizeRelativePath name
    if protoByName.contains name then
      throw s!"proto_file descriptor name `{name}` is listed more than once"
    protoByName := protoByName.insert name file
  for name in filesToGenerate do
    unless protoByName.contains name do
      throw s!"file_to_generate `{name}` was not found in protoc input"

  let mut typeMap : Std.HashMap String TypeInfo := {}
  let mut packageDecls : Std.HashMap String String := {}
  for file in request.proto_file do
    let fileName := file.name.getD ""
    let pkg := file.package.getD ""
    let pkgNs? ← packageNamespace (some pkg)
    let pkgKey := pkgNs?.getD ""
    let pkgParts := if pkg.isEmpty then [] else pkg.splitOn "."
    let (tm1, ds1) ← scanMessages fileName pkgKey pkgParts [] file.message_type typeMap packageDecls
    let (tm2, ds2) ← scanEnums fileName pkgKey pkgParts [] file.enum_type tm1 ds1
    typeMap := tm2
    packageDecls := ds2

  let mut serviceNamesSeen : Std.HashMap String PUnit := {}
  let mut allOutputs : Std.HashMap String String := messageOutputs
  let mut allModules : Std.HashMap String String := messageModules
  let mut serviceModulePlans : Array ServiceModulePlan := #[]

  for name in filesToGenerate do
    let file ← match protoByName[name]? with
      | some file => pure file
      | none => throw s!"file_to_generate `{name}` was not found in protoc input"
    let services := file.service
    if !services.isEmpty then do
      let pkg := file.package.getD ""
      let pkgNs? ← packageNamespace (some pkg)
      let pkgKey := pkgNs?.getD ""
      let mod ← serviceModuleName lean4Prefix name
      let out ← serviceOutputName name
      if let some previous := allModules[mod]? then
        throw s!"file_to_generate `{name}` map to the same Lean module `{mod}` as `{previous}`: duplicate module collision"
      allModules := allModules.insert mod name
      if let some previous := allOutputs[out]? then
        throw s!"file_to_generate `{name}` map to the same output file `{out}` as `{previous}`: duplicate output collision"
      allOutputs := allOutputs.insert out name

      let mut importSet : Std.HashMap String PUnit := {}
      let mut importList : Array String := #[]
      let mut fileServicePlans : Array ServicePlan := #[]
      for svc in services do
        let svcName ← match svc.name with
          | some n => validateIdentifier s!"service in file {name.quote}" n
          | none => throw s!"invalid protobuf identifier (missing name) in service of file {name.quote}"
        let qualifiedService := if pkg.isEmpty then svcName else pkg ++ "." ++ svcName
        let serviceKey := qualifiedDeclKey pkgKey svcName
        if serviceNamesSeen.contains serviceKey then
          throw s!"name collision: service `{qualifiedService}` is declared more than once"
        serviceNamesSeen := serviceNamesSeen.insert serviceKey ()
        let clientName := svcName ++ "Client"
        let clientKey := qualifiedDeclKey pkgKey clientName
        if let some previous := packageDecls[clientKey]? then
          throw s!"name collision: service client `{qualifiedService}Client` collides with {previous}"
        packageDecls := packageDecls.insert clientKey s!"service client `{qualifiedService}Client`"

        let mut memberNames : Std.HashMap String String := {}
        let mut methodNames : Std.HashMap String PUnit := {}
        let mut methodPlans : Array MethodPlan := #[]
        for meth in svc.method do
          let methName ← match meth.name with
            | some n => validateIdentifier s!"method in service {qualifiedService}" n
            | none => throw s!"invalid protobuf identifier (missing name) in method of service {qualifiedService}"
          let methodQualified := s!"{qualifiedService}/{methName}"
          if methName == "channel" || methName == "_root_" ||
              leanGeneratedTypeMemberNames.contains methName then
            throw s!"name collision: method `{methodQualified}` name `{methName}` collides with a generated Lean member"
          if methodNames.contains methName then
            throw s!"name collision: method `{methodQualified}` is declared more than once"
          if let some previous := memberNames[methName]? then
            throw s!"name collision: method `{methodQualified}` collides with {previous} in service `{qualifiedService}`"
          memberNames := memberNames.insert methName s!"method `{methodQualified}`"
          methodNames := methodNames.insert methName ()

          let inputStreaming := meth.client_streaming.getD false
          let outputStreaming := meth.server_streaming.getD false
          let kind :=
            if inputStreaming && outputStreaming then RpcKind.bidi
            else if inputStreaming then RpcKind.clientStreaming
            else if outputStreaming then RpcKind.serverStreaming
            else RpcKind.unary
          let handleName? :=
            match kind with
            | .unary => none
            | .serverStreaming => some (methName ++ "Stream")
            | .clientStreaming => some (methName ++ "Sender")
            | .bidi => some (methName ++ "Call")
          match handleName? with
          | some handleName =>
              if let some previous := memberNames[handleName]? then
                throw s!"name collision: handle type `{qualifiedService}.{handleName}` collides with {previous} in service `{qualifiedService}`"
              memberNames := memberNames.insert handleName s!"handle type `{qualifiedService}.{handleName}`"
              let handleKey := qualifiedDeclKey pkgKey handleName
              if let some previous := packageDecls[handleKey]? then
                throw s!"name collision: handle type `{qualifiedService}.{handleName}` collides with {previous}"
              packageDecls := packageDecls.insert handleKey s!"handle type `{qualifiedService}.{handleName}`"
          | none => pure ()

          let methodContext := s!"method `{methodQualified}`"
          let (inputType, inputModule) ←
            resolveMethodType typeMap targetSet targetModuleByName "input" methodContext meth.input_type
          let (outputType, outputModule) ←
            resolveMethodType typeMap targetSet targetModuleByName "output" methodContext meth.output_type
          if !importSet.contains inputModule then
            importSet := importSet.insert inputModule ()
            importList := importList.push inputModule
          if !importSet.contains outputModule then
            importSet := importSet.insert outputModule ()
            importList := importList.push outputModule
          let path :=
            if pkg.isEmpty then s!"/{svcName}/{methName}"
            else s!"/{pkg}.{svcName}/{methName}"
          methodPlans := methodPlans.push {
            name := methName
            path := path
            inputType := inputType
            outputType := outputType
            inputModule := inputModule
            outputModule := outputModule
            kind := kind
          }
        fileServicePlans := fileServicePlans.push {
          name := svcName
          clientName := clientName
          methods := methodPlans
        }
      let sortedImports := importList.toList.mergeSort (fun a b => a ≤ b) |>.toArray
      serviceModulePlans := serviceModulePlans.push {
        outputName := out
        moduleName := mod
        packageNamespace := pkgNs?
        packageName := pkg
        services := fileServicePlans
        imports := sortedImports
      }
  return serviceModulePlans

end Codegen
