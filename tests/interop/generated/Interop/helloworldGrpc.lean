import Grpc
import GrpcLeanin
import LeanIn.Task.Basic
import Protobuf
import «Interop».«helloworld»

namespace «leanin».«grpc».«test»

/-- Client for `leanin.grpc.test.Interop`. -/
structure «InteropClient» where
  channel : GrpcLeanin.Channel

/-- Typed server-streaming handle for `/leanin.grpc.test.Interop/ServerStream`. -/
structure «ServerStreamStream» where
  inner : GrpcLeanin.ServerStream

namespace «ServerStreamStream»

/-- Receive the next response message, or `none` at a clean OK end. -/
def receiveNext (handle : «ServerStreamStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error (Option «leanin».«grpc».«test».«HelloReply»)) := do
  match ← GrpcLeanin.ServerStream.receiveNext handle.inner with
  | .error error => pure (.error error)
  | .ok none => pure (.ok none)
  | .ok (some payload) =>
      match Protobuf.decodeThe «leanin».«grpc».«test».«HelloReply» payload with
      | .error error =>
          pure (.error (GrpcLeanin.Error.protocol s!"decode /leanin.grpc.test.Interop/ServerStream: {error}"))
      | .ok reply => pure (.ok (some reply))

def terminal (handle : «ServerStreamStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Grpc.ResponseInfo) :=
  GrpcLeanin.ServerStream.terminal handle.inner

def cancel (handle : «ServerStreamStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.ServerStream.cancel handle.inner

def deadline (handle : «ServerStreamStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.ServerStream.deadline handle.inner

end «ServerStreamStream»

/-- Typed client-streaming sender for `/leanin.grpc.test.Interop/ClientStream`. -/
structure «ClientStreamSender» where
  inner : GrpcLeanin.ClientStream

namespace «ClientStreamSender»

/-- Encode and enqueue one request message. -/
def send (handle : «ClientStreamSender») (request : «leanin».«grpc».«test».«HelloRequest») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) := do
  match Protobuf.encode request with
  | .error error =>
      pure (.error (GrpcLeanin.Error.protocol s!"encode /leanin.grpc.test.Interop/ClientStream: {error}"))
  | .ok payload => GrpcLeanin.ClientStream.send handle.inner payload

def closeSend (handle : «ClientStreamSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.ClientStream.closeSend handle.inner

/-- Receive the single response message, propagating non-OK status. -/
def reply (handle : «ClientStreamSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error «leanin».«grpc».«test».«HelloReply») := do
  match ← GrpcLeanin.ClientStream.reply handle.inner with
  | .error error => pure (.error error)
  | .ok result =>
      match Protobuf.decodeThe «leanin».«grpc».«test».«HelloReply» result.payload with
      | .error error =>
          pure (.error (GrpcLeanin.Error.protocol s!"decode /leanin.grpc.test.Interop/ClientStream: {error}"))
      | .ok reply => pure (.ok reply)

def cancel (handle : «ClientStreamSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.ClientStream.cancel handle.inner

def deadline (handle : «ClientStreamSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.ClientStream.deadline handle.inner

end «ClientStreamSender»

/-- Typed bidirectional handle for `/leanin.grpc.test.Interop/BidiEcho`. -/
structure «BidiEchoCall» where
  inner : GrpcLeanin.BidiCall

namespace «BidiEchoCall»

/-- Encode and enqueue one request message. -/
def send (handle : «BidiEchoCall») (request : «leanin».«grpc».«test».«HelloRequest») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) := do
  match Protobuf.encode request with
  | .error error =>
      pure (.error (GrpcLeanin.Error.protocol s!"encode /leanin.grpc.test.Interop/BidiEcho: {error}"))
  | .ok payload => GrpcLeanin.BidiCall.send handle.inner payload

def closeSend (handle : «BidiEchoCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.BidiCall.closeSend handle.inner

/-- Receive and decode the next response message. -/
def receiveNext (handle : «BidiEchoCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error (Option «leanin».«grpc».«test».«HelloReply»)) := do
  match ← GrpcLeanin.BidiCall.receiveNext handle.inner with
  | .error error => pure (.error error)
  | .ok none => pure (.ok none)
  | .ok (some payload) =>
      match Protobuf.decodeThe «leanin».«grpc».«test».«HelloReply» payload with
      | .error error =>
          pure (.error (GrpcLeanin.Error.protocol s!"decode /leanin.grpc.test.Interop/BidiEcho: {error}"))
      | .ok reply => pure (.ok (some reply))

def terminal (handle : «BidiEchoCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Grpc.ResponseInfo) :=
  GrpcLeanin.BidiCall.terminal handle.inner

def cancel (handle : «BidiEchoCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.BidiCall.cancel handle.inner

def deadline (handle : «BidiEchoCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.BidiCall.deadline handle.inner

end «BidiEchoCall»

namespace «InteropClient»

/-- gRPC method `leanin.grpc.test.Interop/Unary` (`/leanin.grpc.test.Interop/Unary`).
Owner-lane rule: open the call and invoke response-side operations (`receiveNext`, `terminal`, `cancel`, `deadline`, `reply`) on the channel's owner worker lane; `send`/`closeSend` on streaming handles are queue-only and may run from any lane. -/
def «Unary» (client : «InteropClient») (request : «leanin».«grpc».«test».«HelloRequest»)
    (options : GrpcLeanin.CallOptions := {}) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «leanin».«grpc».«test».«HelloReply») := do
  match Protobuf.encode request with
  | .error error =>
      pure (.error (GrpcLeanin.Error.protocol s!"encode /leanin.grpc.test.Interop/Unary: {error}"))
  | .ok payload =>
      match ← GrpcLeanin.unary client.channel "/leanin.grpc.test.Interop/Unary" payload options with
      | .error error => pure (.error error)
      | .ok result =>
          match Protobuf.decodeThe «leanin».«grpc».«test».«HelloReply» result.payload with
          | .error error =>
              pure (.error (GrpcLeanin.Error.protocol s!"decode /leanin.grpc.test.Interop/Unary: {error}"))
          | .ok reply => pure (.ok reply)

/-- gRPC method `leanin.grpc.test.Interop/ServerStream` (`/leanin.grpc.test.Interop/ServerStream`).
Owner-lane rule: open the call and invoke response-side operations (`receiveNext`, `terminal`, `cancel`, `deadline`, `reply`) on the channel's owner worker lane; `send`/`closeSend` on streaming handles are queue-only and may run from any lane. -/
def «ServerStream» (client : «InteropClient») (request : «leanin».«grpc».«test».«HelloRequest»)
    (options : GrpcLeanin.CallOptions := {}) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «ServerStreamStream») := do
  match Protobuf.encode request with
  | .error error =>
      pure (.error (GrpcLeanin.Error.protocol s!"encode /leanin.grpc.test.Interop/ServerStream: {error}"))
  | .ok payload =>
      match ← GrpcLeanin.ServerStream.open client.channel "/leanin.grpc.test.Interop/ServerStream" payload options with
      | .error error => pure (.error error)
      | .ok inner => pure (.ok { inner := inner })

/-- gRPC method `leanin.grpc.test.Interop/ClientStream` (`/leanin.grpc.test.Interop/ClientStream`).
Owner-lane rule: open the call and invoke response-side operations (`receiveNext`, `terminal`, `cancel`, `deadline`, `reply`) on the channel's owner worker lane; `send`/`closeSend` on streaming handles are queue-only and may run from any lane. -/
def «ClientStream» (client : «InteropClient»)
    (options : GrpcLeanin.CallOptions := {}) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «ClientStreamSender») := do
  match ← GrpcLeanin.ClientStream.open client.channel "/leanin.grpc.test.Interop/ClientStream" options with
  | .error error => pure (.error error)
  | .ok inner => pure (.ok { inner := inner })

/-- gRPC method `leanin.grpc.test.Interop/BidiEcho` (`/leanin.grpc.test.Interop/BidiEcho`).
Owner-lane rule: open the call and invoke response-side operations (`receiveNext`, `terminal`, `cancel`, `deadline`, `reply`) on the channel's owner worker lane; `send`/`closeSend` on streaming handles are queue-only and may run from any lane. -/
def «BidiEcho» (client : «InteropClient»)
    (options : GrpcLeanin.CallOptions := {}) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «BidiEchoCall») := do
  match ← GrpcLeanin.BidiCall.open client.channel "/leanin.grpc.test.Interop/BidiEcho" options with
  | .error error => pure (.error error)
  | .ok inner => pure (.ok { inner := inner })

end «InteropClient»

end «leanin».«grpc».«test»
