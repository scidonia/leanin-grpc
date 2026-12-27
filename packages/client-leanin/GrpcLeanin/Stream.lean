import Grpc
import LeanIn.Task.Basic
import GrpcLeanin.Error
import GrpcLeanin.Channel
import GrpcLeanin.Call
import GrpcLeanin.Unary

namespace GrpcLeanin

private structure ServerStreamSpec where
  ty : Type
  ofImpl : Call → ty
  toImpl : ty → Call

private def serverStreamSpecImpl : ServerStreamSpec where
  ty := Call
  ofImpl := id
  toImpl := id

private opaque serverStreamSpec : ServerStreamSpec := serverStreamSpecImpl

/-- An opaque server-streaming call handle. -/
def ServerStream : Type := serverStreamSpec.ty

private def mkServerStream (call : Call) : ServerStream := serverStreamSpec.ofImpl call

private def serverStreamCall (stream : ServerStream) : Call := serverStreamSpec.toImpl stream

namespace ServerStream

/-- Open a server-streaming call: send the single request message, half-close the send side,
and return the response stream handle. Owner-lane checked by `Call.open`. On send/close failure
cancels the call and returns the typed error. -/
def «open» (channel : Channel) (path : String) (payload : ByteArray)
    (options : CallOptions := {}) : LeanIn.Task.Async (Except Error ServerStream) := do
  match ← Call.open channel path .serverStreaming options with
  | .error error => pure (.error error)
  | .ok call =>
      match ← Call.send call payload with
      | .error error => do
          let _ ← Call.cancel call
          pure (.error error)
      | .ok () =>
          match ← Call.closeSend call with
          | .error error => do
              let _ ← Call.cancel call
              pure (.error error)
          | .ok () => pure (.ok (mkServerStream call))

/-- Receive the next response message, or `none` at a clean OK end. Owner-bound (same worker lane
as `open`). -/
def receiveNext (stream : ServerStream) :
    LeanIn.Task.Async (Except Error (Option ByteArray)) :=
  Call.receiveNext (serverStreamCall stream)

/-- Terminal response status and metadata. Owner-bound. -/
def terminal (stream : ServerStream) :
    LeanIn.Task.Async (Except Error Grpc.ResponseInfo) :=
  Call.terminal (serverStreamCall stream)

/-- Cancel only this stream, stop its request queue, reset the stream. Owner-bound. -/
def cancel (stream : ServerStream) : LeanIn.Task.Async (Except Error Unit) :=
  Call.cancel (serverStreamCall stream)

/-- Deliver this stream's deadline. Owner-bound. -/
def deadline (stream : ServerStream) : LeanIn.Task.Async (Except Error Unit) :=
  Call.deadline (serverStreamCall stream)

end ServerStream

private structure ClientStreamSpec where
  ty : Type
  ofImpl : Call → ty
  toImpl : ty → Call

private def clientStreamSpecImpl : ClientStreamSpec where
  ty := Call
  ofImpl := id
  toImpl := id

private opaque clientStreamSpec : ClientStreamSpec := clientStreamSpecImpl

/-- An opaque client-streaming call handle. -/
def ClientStream : Type := clientStreamSpec.ty

private def mkClientStream (call : Call) : ClientStream := clientStreamSpec.ofImpl call

private def clientStreamCall (stream : ClientStream) : Call := clientStreamSpec.toImpl stream

namespace ClientStream

/-- Open a client-streaming call with its send side open. Owner-lane checked. -/
def «open» (channel : Channel) (path : String) (options : CallOptions := {}) :
    LeanIn.Task.Async (Except Error ClientStream) := do
  match ← Call.open channel path .clientStreaming options with
  | .error error => pure (.error error)
  | .ok call => pure (.ok (mkClientStream call))

/-- Frame and enqueue one request message. Queue-only; callable from any lane/thread. -/
def send (stream : ClientStream) (payload : ByteArray) :
    LeanIn.Task.Async (Except Error Unit) :=
  Call.send (clientStreamCall stream) payload

/-- Half-close the request send side (idempotent). Queue-only; any lane/thread. -/
def closeSend (stream : ClientStream) : LeanIn.Task.Async (Except Error Unit) :=
  Call.closeSend (clientStreamCall stream)

/-- Half-close the request side if still open, then require exactly one response message (zero or
more than one is a protocol error) and the terminal status/metadata; non-OK status returns the typed
status error. Owner-bound. -/
def reply (stream : ClientStream) : LeanIn.Task.Async (Except Error UnaryResult) := do
  let call := clientStreamCall stream
  match ← Call.closeSend call with
  | .error error => pure (.error error)
  | .ok () =>
      match ← Call.receiveNext call with
      | .error error => pure (.error error)
      | .ok none => do
          let _ ← Call.cancel call
          pure (.error (.protocol "client-streaming response carried no message"))
      | .ok (some responsePayload) =>
          match ← Call.receiveNext call with
          | .error error => pure (.error error)
          | .ok (some _) => do
              let _ ← Call.cancel call
              pure (.error (.protocol "client-streaming response carried more than one message"))
          | .ok none =>
              match ← Call.terminal call with
              | .error error => pure (.error error)
              | .ok info =>
                  if info.status.code == .ok then
                    pure (.ok { payload := responsePayload, info := info })
                  else
                    pure (.error (.status info.status info.headers info.trailers
                      info.trailersOnly (some .status)))

/-- Cancel only this stream, stop its request queue, reset the stream. Owner-bound. -/
def cancel (stream : ClientStream) : LeanIn.Task.Async (Except Error Unit) :=
  Call.cancel (clientStreamCall stream)

/-- Deliver this stream's deadline. Owner-bound. -/
def deadline (stream : ClientStream) : LeanIn.Task.Async (Except Error Unit) :=
  Call.deadline (clientStreamCall stream)

end ClientStream

private structure BidiCallSpec where
  ty : Type
  ofImpl : Call → ty
  toImpl : ty → Call

private def bidiCallSpecImpl : BidiCallSpec where
  ty := Call
  ofImpl := id
  toImpl := id

private opaque bidiCallSpec : BidiCallSpec := bidiCallSpecImpl

/-- An opaque bidirectional call handle. -/
def BidiCall : Type := bidiCallSpec.ty

private def mkBidiCall (call : Call) : BidiCall := bidiCallSpec.ofImpl call

private def bidiCallCall (call : BidiCall) : Call := bidiCallSpec.toImpl call

namespace BidiCall

/-- Open a bidirectional call with both directions open. Owner-lane checked. -/
def «open» (channel : Channel) (path : String) (options : CallOptions := {}) :
    LeanIn.Task.Async (Except Error BidiCall) := do
  match ← Call.open channel path .bidirectional options with
  | .error error => pure (.error error)
  | .ok call => pure (.ok (mkBidiCall call))

/-- Frame and enqueue one request message. Queue-only; any lane/thread. -/
def send (call : BidiCall) (payload : ByteArray) :
    LeanIn.Task.Async (Except Error Unit) :=
  Call.send (bidiCallCall call) payload

/-- Half-close the request send side (idempotent). Queue-only; any lane/thread. -/
def closeSend (call : BidiCall) : LeanIn.Task.Async (Except Error Unit) :=
  Call.closeSend (bidiCallCall call)

/-- Receive the next response message, or `none` at a clean OK end. Owner-bound. -/
def receiveNext (call : BidiCall) :
    LeanIn.Task.Async (Except Error (Option ByteArray)) :=
  Call.receiveNext (bidiCallCall call)

/-- Terminal response status and metadata. Owner-bound. -/
def terminal (call : BidiCall) :
    LeanIn.Task.Async (Except Error Grpc.ResponseInfo) :=
  Call.terminal (bidiCallCall call)

/-- Cancel only this stream, stop its request queue, reset the stream. Owner-bound. -/
def cancel (call : BidiCall) : LeanIn.Task.Async (Except Error Unit) :=
  Call.cancel (bidiCallCall call)

/-- Deliver this stream's deadline. Owner-bound. -/
def deadline (call : BidiCall) : LeanIn.Task.Async (Except Error Unit) :=
  Call.deadline (bidiCallCall call)

end BidiCall

end GrpcLeanin
