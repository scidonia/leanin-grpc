import Lean

namespace Codegen

/-- One generated output file: its path relative to the protoc output root and its contents. -/
structure OutputFile where
  name : String
  content : String

namespace Naming

/-- Names synthesized by Lean for structures and inductives used by generated protobuf types.
A protobuf method may legally use these spellings, but a client member in the same namespace
would collide with the synthetic declaration. -/
def leanGeneratedTypeMemberNames : Array String :=
  #["mk", "rec", "recOn", "casesOn", "below", "brecOn", "noConfusion",
    "noConfusionType", "ctorIdx", "ctorElim", "ctorElimType", "_sizeOf_1",
    "_sizeOf_inst"]

/-- Transform one protobuf type component into its Lean name component, matching
`protoc-gen-lean4`: `_root_` and Lean-synthesized member names gain a `.protobuf` suffix. -/
def schemaNameComponent (name : String) : String :=
  if name == "_root_" || leanGeneratedTypeMemberNames.contains name then
    s!"{name}.protobuf"
  else
    name

def isAsciiAlpha (c : Char) : Bool :=
  let n := c.toNat
  (65 ≤ n && n ≤ 90) || (97 ≤ n && n ≤ 122)

def isProtoIdentStart (c : Char) : Bool :=
  c == '_' || isAsciiAlpha c

def isProtoIdentRest (c : Char) : Bool :=
  isProtoIdentStart c || let n := c.toNat; 48 ≤ n && n ≤ 57

/-- A proto identifier is ASCII `[A-Za-z_][A-Za-z0-9_]*`. -/
def isValidProtoIdent (s : String) : Bool :=
  match s.toList with
  | [] => false
  | first :: rest => isProtoIdentStart first && rest.all isProtoIdentRest

def isWindowsDrivePath (path : String) : Bool :=
  match path.toList with
  | drive :: ':' :: _ => isAsciiAlpha drive
  | _ => false

def normalizeSlashes (path : String) : String :=
  path.map fun c => if c == '\\' then '/' else c

def dropLeadingCurrentDir (path : String) : String :=
  if path.startsWith "./" then
    (path.drop 2).toString
  else
    path

/-- Normalize and validate a protobuf file path, rejecting empty, absolute, control,
Windows-drive, `.` and `..` components. -/
def normalizeRelativePath (path : String) : Except String String := do
  let path := dropLeadingCurrentDir (normalizeSlashes path)
  if path.isEmpty || path.startsWith "/" then
    throw s!"protobuf file name must be a non-empty relative path: {path.quote}"
  if path.any fun c => c.toNat < 32 || c.toNat == 127 then
    throw s!"protobuf file name contains a control character: {path.quote}"
  if isWindowsDrivePath path then
    throw s!"protobuf file name must not use a Windows drive path: {path.quote}"
  let parts := path.splitOn "/"
  if parts.any fun part => part.isEmpty || part == "." || part == ".." then
    throw s!"protobuf file name contains a forbidden path component: {path.quote}"
  return String.intercalate "/" parts

/-- Escape one generated identifier component, always emitting a quoted Lean identifier. -/
def escapeIdentPart (s : String) : Except String String :=
  match Lean.Name.escapePart s (force := true) with
  | some escaped => .ok escaped
  | none => .error s!"cannot represent identifier {s.quote} as a Lean identifier"

def escapePathComponent (part : String) : Except String String := do
  match Lean.Name.escapePart part (force := true) with
  | some escaped => pure escaped
  | none =>
      throw s!"cannot represent protobuf path component {part.quote} as a Lean module name"

/-- The escaped module name for a protobuf file path, without the `lean4_prefix`. -/
def moduleNameFromPath (path : String) : Except String String := do
  let path ← normalizeRelativePath path
  let stem :=
    if path.endsWith ".proto" then
      (path.dropEnd ".proto".length).toString
    else
      path
  let parts := stem.splitOn "/"
  if parts.any (·.isEmpty) then
    throw s!"protobuf file name has an empty Lean module component: {path.quote}"
  let escaped ← parts.mapM escapePathComponent
  return String.intercalate "." escaped

def withPrefix (prefix_ : String) (mod : String) : String :=
  if prefix_.isEmpty then mod
  else if mod.isEmpty then prefix_
  else prefix_ ++ "." ++ mod

/-- Validate `lean4_prefix` and return its escaped dotted module prefix. -/
def normalizeModulePrefix (prefix_ : String) : Except String String := do
  if prefix_.isEmpty then
    throw "lean4_prefix is not specified, you should specify by --lean4_opt=lean4_prefix=..."
  let parts := prefix_.splitOn "."
  if parts.any fun part => !isValidProtoIdent part then
    throw s!"lean4_prefix must be a dot-separated ASCII Lean module name: {prefix_.quote}"
  let escaped ← parts.mapM fun part => do
    match Lean.Name.escapePart part (force := true) with
    | some value => pure value
    | none =>
        throw s!"cannot represent lean4_prefix component {part.quote} as a Lean module name"
  return String.intercalate "." escaped

/-- The `dir/name.lean` output name of the message module for a target proto path. -/
def messageOutputName (path : String) : Except String String := do
  let path ← normalizeRelativePath path
  let output? :=
    if path.endsWith ".proto" then
      let stem := (path.dropEnd ".proto".length).toString
      if stem.isEmpty || (stem.splitOn "/").any (·.isEmpty) then
        none
      else
        some (stem ++ ".lean")
    else
      some (path ++ ".lean")
  let output ← match output? with
    | some output => pure output
    | none => throw s!"protobuf file name has an empty Lean module component: {path.quote}"
  if output.contains ".." then
    throw s!"generated Lean file name contains `..`, which protoc rejects: {output.quote}"
  return output

/-- The stem path (normalized, without `.proto`, with at least one component) for a proto path. -/
def protoStem (path : String) : Except String (String × List String) := do
  let path ← normalizeRelativePath path
  let stem :=
    if path.endsWith ".proto" then
      (path.dropEnd ".proto".length).toString
    else
      path
  let parts := stem.splitOn "/"
  if stem.isEmpty || parts.any (·.isEmpty) then
    throw s!"protobuf file name has an empty Lean module component: {path.quote}"
  return (stem, parts)

/-- The `dir/nameGrpc.lean` output name for a service module beside the message module. -/
def serviceOutputName (path : String) : Except String String := do
  let (stem, _) ← protoStem path
  let output := stem ++ "Grpc.lean"
  if output.contains ".." then
    throw s!"generated Lean file name contains `..`, which protoc rejects: {output.quote}"
  return output

/-- The Lean module name for a service module, with `Grpc` suffixed to the stem component
before escaping. -/
def serviceModuleName (prefix_ : String) (path : String) : Except String String := do
  let (_, parts) ← protoStem path
  let partsGrpc :=
    match parts.reverse with
    | [] => []
    | last :: rest => ((last ++ "Grpc") :: rest).reverse
  let escaped ← partsGrpc.mapM escapePathComponent
  return withPrefix prefix_ (String.intercalate "." escaped)

/-- The generated message module name for a target file path. -/
def messageModuleName (prefix_ : String) (path : String) : Except String String := do
  let mod ← moduleNameFromPath path
  return withPrefix prefix_ mod

/-- Validate a fully-qualified proto type reference and render its generated Lean type name.
Components pass through `schemaNameComponent` and are always quoted. -/
def typeReferenceLeanName (raw : String) : Except String String := do
  if !raw.startsWith "." then
    throw s!"unresolved message type {raw.quote}: type name must start with '.'"
  let body := (raw.drop 1).toString
  if body.isEmpty then
    throw s!"unresolved message type {raw.quote}"
  let parts := body.splitOn "."
  match parts.find? (fun part => !isValidProtoIdent part) with
  | some bad =>
      throw s!"invalid protobuf identifier {bad.quote} in referenced type {raw.quote}"
  | none => pure ()
  let escaped ← parts.mapM fun part => do
    let comp := schemaNameComponent part
    match Lean.Name.escapePart comp (force := true) with
    | some value => pure value
    | none =>
        throw s!"cannot represent referenced type component {comp.quote} as a Lean identifier"
  return String.intercalate "." escaped

/-- Validate a proto package and render its escaped namespace components. `none` for an
empty package. -/
def packageNamespace (pkg? : Option String) : Except String (Option String) := do
  match pkg? with
  | none => pure none
  | some pkg =>
      if pkg.isEmpty then
        pure none
      else
        let parts := pkg.splitOn "."
        match parts.find? (fun part => !isValidProtoIdent part) with
        | some bad =>
            throw s!"invalid protobuf identifier {bad.quote} in package {pkg.quote}"
        | none => pure ()
        let escaped ← parts.mapM fun part => do
          let comp := schemaNameComponent part
          match Lean.Name.escapePart comp (force := true) with
          | some value => pure value
          | none =>
              throw s!"cannot represent package component {comp.quote} as a Lean identifier"
        pure (some (String.intercalate "." escaped))

end Naming

end Codegen
