import Codegen.Naming
import Codegen.Validate

open Codegen.Naming

namespace Codegen

private def ownerLaneRule : String :=
  "Owner-lane rule: open the call and invoke response-side operations (`receiveNext`, `terminal`, `cancel`, `deadline`, `reply`) on the channel's owner worker lane; `send`/`closeSend` on streaming handles are queue-only and may run from any lane."

private def qualifiedMethodName (packageName : String) (serviceName : String) (methodName : String) :
    String :=
  if packageName.isEmpty then serviceName ++ "/" ++ methodName
  else packageName ++ "." ++ serviceName ++ "/" ++ methodName

private def methodDoc (qualified : String) (m : MethodPlan) : List String :=
  [
    "/-- gRPC method `" ++ qualified ++ "` (`" ++ m.path ++ "`).",
    ownerLaneRule ++ " -/"
  ]

private def serverHandleBlock (handleIdent : String) (m : MethodPlan) : List String :=
  [
    "/-- Typed server-streaming handle for `" ++ m.path ++ "`. -/",
    "structure " ++ handleIdent ++ " where",
    "  inner : GrpcLeanin.ServerStream",
    "",
    "namespace " ++ handleIdent,
    "",
    "/-- Receive the next response message, or `none` at a clean OK end. -/",
    "def receiveNext (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error (Option " ++ m.outputType ++ ")) := do",
    "  match ← GrpcLeanin.ServerStream.receiveNext handle.inner with",
    "  | .error error => pure (.error error)",
    "  | .ok none => pure (.ok none)",
    "  | .ok (some payload) =>",
    "      match Protobuf.decodeThe " ++ m.outputType ++ " payload with",
    "      | .error error =>",
    "          pure (.error (GrpcLeanin.Error.protocol s!\"decode " ++ m.path ++ ": {error}\"))",
    "      | .ok reply => pure (.ok (some reply))",
    "",
    "def terminal (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Grpc.ResponseInfo) :=",
    "  GrpcLeanin.ServerStream.terminal handle.inner",
    "",
    "def cancel (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=",
    "  GrpcLeanin.ServerStream.cancel handle.inner",
    "",
    "def deadline (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=",
    "  GrpcLeanin.ServerStream.deadline handle.inner",
    "",
    "end " ++ handleIdent
  ]

private def clientSenderBlock (handleIdent : String) (m : MethodPlan) : List String :=
  [
    "/-- Typed client-streaming sender for `" ++ m.path ++ "`. -/",
    "structure " ++ handleIdent ++ " where",
    "  inner : GrpcLeanin.ClientStream",
    "",
    "namespace " ++ handleIdent,
    "",
    "/-- Encode and enqueue one request message. -/",
    "def send (handle : " ++ handleIdent ++ ") (request : " ++ m.inputType ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) := do",
    "  match Protobuf.encode request with",
    "  | .error error =>",
    "      pure (.error (GrpcLeanin.Error.protocol s!\"encode " ++ m.path ++ ": {error}\"))",
    "  | .ok payload => GrpcLeanin.ClientStream.send handle.inner payload",
    "",
    "def closeSend (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=",
    "  GrpcLeanin.ClientStream.closeSend handle.inner",
    "",
    "/-- Receive the single response message, propagating non-OK status. -/",
    "def reply (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error " ++ m.outputType ++ ") := do",
    "  match ← GrpcLeanin.ClientStream.reply handle.inner with",
    "  | .error error => pure (.error error)",
    "  | .ok result =>",
    "      match Protobuf.decodeThe " ++ m.outputType ++ " result.payload with",
    "      | .error error =>",
    "          pure (.error (GrpcLeanin.Error.protocol s!\"decode " ++ m.path ++ ": {error}\"))",
    "      | .ok reply => pure (.ok reply)",
    "",
    "def cancel (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=",
    "  GrpcLeanin.ClientStream.cancel handle.inner",
    "",
    "def deadline (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=",
    "  GrpcLeanin.ClientStream.deadline handle.inner",
    "",
    "end " ++ handleIdent
  ]

private def bidiCallBlock (handleIdent : String) (m : MethodPlan) : List String :=
  [
    "/-- Typed bidirectional handle for `" ++ m.path ++ "`. -/",
    "structure " ++ handleIdent ++ " where",
    "  inner : GrpcLeanin.BidiCall",
    "",
    "namespace " ++ handleIdent,
    "",
    "/-- Encode and enqueue one request message. -/",
    "def send (handle : " ++ handleIdent ++ ") (request : " ++ m.inputType ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) := do",
    "  match Protobuf.encode request with",
    "  | .error error =>",
    "      pure (.error (GrpcLeanin.Error.protocol s!\"encode " ++ m.path ++ ": {error}\"))",
    "  | .ok payload => GrpcLeanin.BidiCall.send handle.inner payload",
    "",
    "def closeSend (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=",
    "  GrpcLeanin.BidiCall.closeSend handle.inner",
    "",
    "/-- Receive and decode the next response message. -/",
    "def receiveNext (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error (Option " ++ m.outputType ++ ")) := do",
    "  match ← GrpcLeanin.BidiCall.receiveNext handle.inner with",
    "  | .error error => pure (.error error)",
    "  | .ok none => pure (.ok none)",
    "  | .ok (some payload) =>",
    "      match Protobuf.decodeThe " ++ m.outputType ++ " payload with",
    "      | .error error =>",
    "          pure (.error (GrpcLeanin.Error.protocol s!\"decode " ++ m.path ++ ": {error}\"))",
    "      | .ok reply => pure (.ok (some reply))",
    "",
    "def terminal (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Grpc.ResponseInfo) :=",
    "  GrpcLeanin.BidiCall.terminal handle.inner",
    "",
    "def cancel (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=",
    "  GrpcLeanin.BidiCall.cancel handle.inner",
    "",
    "def deadline (handle : " ++ handleIdent ++ ") :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=",
    "  GrpcLeanin.BidiCall.deadline handle.inner",
    "",
    "end " ++ handleIdent
  ]

private def unaryMethodBlock (clientIdent methodIdent : String) (qualified : String)
    (m : MethodPlan) : List String :=
  methodDoc qualified m ++
  [
    "def " ++ methodIdent ++ " (client : " ++ clientIdent ++ ") (request : " ++ m.inputType ++ ")",
    "    (options : GrpcLeanin.CallOptions := {}) :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error " ++ m.outputType ++ ") := do",
    "  match Protobuf.encode request with",
    "  | .error error =>",
    "      pure (.error (GrpcLeanin.Error.protocol s!\"encode " ++ m.path ++ ": {error}\"))",
    "  | .ok payload =>",
    "      match ← GrpcLeanin.unary client.channel \"" ++ m.path ++ "\" payload options with",
    "      | .error error => pure (.error error)",
    "      | .ok result =>",
    "          match Protobuf.decodeThe " ++ m.outputType ++ " result.payload with",
    "          | .error error =>",
    "              pure (.error (GrpcLeanin.Error.protocol s!\"decode " ++ m.path ++ ": {error}\"))",
    "          | .ok reply => pure (.ok reply)"
  ]

private def serverStreamMethodBlock (clientIdent methodIdent handleIdent : String)
    (qualified : String) (m : MethodPlan) : List String :=
  methodDoc qualified m ++
  [
    "def " ++ methodIdent ++ " (client : " ++ clientIdent ++ ") (request : " ++ m.inputType ++ ")",
    "    (options : GrpcLeanin.CallOptions := {}) :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error " ++ handleIdent ++ ") := do",
    "  match Protobuf.encode request with",
    "  | .error error =>",
    "      pure (.error (GrpcLeanin.Error.protocol s!\"encode " ++ m.path ++ ": {error}\"))",
    "  | .ok payload =>",
    "      match ← GrpcLeanin.ServerStream.open client.channel \"" ++ m.path ++ "\" payload options with",
    "      | .error error => pure (.error error)",
    "      | .ok inner => pure (.ok { inner := inner })"
  ]

private def clientStreamMethodBlock (clientIdent methodIdent handleIdent : String)
    (qualified : String) (m : MethodPlan) : List String :=
  methodDoc qualified m ++
  [
    "def " ++ methodIdent ++ " (client : " ++ clientIdent ++ ")",
    "    (options : GrpcLeanin.CallOptions := {}) :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error " ++ handleIdent ++ ") := do",
    "  match ← GrpcLeanin.ClientStream.open client.channel \"" ++ m.path ++ "\" options with",
    "  | .error error => pure (.error error)",
    "  | .ok inner => pure (.ok { inner := inner })"
  ]

private def bidiMethodBlock (clientIdent methodIdent handleIdent : String)
    (qualified : String) (m : MethodPlan) : List String :=
  methodDoc qualified m ++
  [
    "def " ++ methodIdent ++ " (client : " ++ clientIdent ++ ")",
    "    (options : GrpcLeanin.CallOptions := {}) :",
    "    LeanIn.Task.Async (Except GrpcLeanin.Error " ++ handleIdent ++ ") := do",
    "  match ← GrpcLeanin.BidiCall.open client.channel \"" ++ m.path ++ "\" options with",
    "  | .error error => pure (.error error)",
    "  | .ok inner => pure (.ok { inner := inner })"
  ]

private def handleIdentFor (m : MethodPlan) : Except String (Option String) := do
  match m.kind with
  | .unary => pure none
  | .serverStreaming => pure (some (← escapeIdentPart (m.name ++ "Stream")))
  | .clientStreaming => pure (some (← escapeIdentPart (m.name ++ "Sender")))
  | .bidi => pure (some (← escapeIdentPart (m.name ++ "Call")))

private def renderService (plan : ServiceModulePlan) (svc : ServicePlan) :
    Except String (List String) := do
  let clientIdent ← escapeIdentPart svc.clientName
  let qualifiedService :=
    if plan.packageName.isEmpty then svc.name else plan.packageName ++ "." ++ svc.name
  let mut lines : List String := [
    "/-- Client for `" ++ qualifiedService ++ "`. -/",
    "structure " ++ clientIdent ++ " where",
    "  channel : GrpcLeanin.Channel",
    ""
  ]
  let mut methodBlocks : List String := []
  for m in svc.methods do
    let methodIdent ← escapeIdentPart m.name
    let qualified := qualifiedMethodName plan.packageName svc.name m.name
    let handleIdent? ← handleIdentFor m
    match handleIdent? with
    | none => pure ()
    | some handleIdent =>
        let block :=
          match m.kind with
          | .serverStreaming => serverHandleBlock handleIdent m
          | .clientStreaming => clientSenderBlock handleIdent m
          | .bidi => bidiCallBlock handleIdent m
          | .unary => []
        lines := lines ++ (block ++ [""])
    let methodBlock :=
      match handleIdent? with
      | none => unaryMethodBlock clientIdent methodIdent qualified m
      | some handleIdent =>
          match m.kind with
          | .serverStreaming => serverStreamMethodBlock clientIdent methodIdent handleIdent qualified m
          | .clientStreaming => clientStreamMethodBlock clientIdent methodIdent handleIdent qualified m
          | .bidi => bidiMethodBlock clientIdent methodIdent handleIdent qualified m
          | .unary => []
    methodBlocks := methodBlocks ++ (methodBlock ++ [""])
  lines := lines ++ ["namespace " ++ clientIdent, ""] ++ methodBlocks ++ ["end " ++ clientIdent]
  return lines

/-- Render one service module plan into deterministic Lean source. -/
def renderServiceModule (plan : ServiceModulePlan) : Except String String := do
  let mut lines : List String := [
    "import Grpc",
    "import GrpcLeanin",
    "import LeanIn.Task.Basic",
    "import Protobuf"
  ]
  for imp in plan.imports do
    lines := lines ++ ["import " ++ imp]
  lines := lines ++ [""]
  match plan.packageNamespace with
  | some ns => lines := lines ++ ["namespace " ++ ns, ""]
  | none => pure ()
  for svc in plan.services do
    let svcLines ← renderService plan svc
    lines := lines ++ svcLines ++ [""]
  match plan.packageNamespace with
  | some ns => lines := lines ++ ["end " ++ ns]
  | none => pure ()
  return String.intercalate "\n" lines ++ "\n"

/-- Render all service module plans into generated output files. -/
def renderServiceModules (plans : Array ServiceModulePlan) :
    Except String (Array OutputFile) := do
  let mut files : Array OutputFile := #[]
  for plan in plans do
    let content ← renderServiceModule plan
    files := files.push { name := plan.outputName, content := content }
  return files

end Codegen
