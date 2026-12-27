import Grpc
import GrpcLeanin
import LeanIn.Task.Basic
import Protobuf
import «CodegenFixture».«codegenfixture».«v1».«common»
import «CodegenFixture».«codegenfixture».«v1».«echo»

namespace «codegenfixture».«v1»

/-- Client for `codegenfixture.v1.EchoService`. -/
structure «EchoServiceClient» where
  channel : GrpcLeanin.Channel

/-- Typed server-streaming handle for `/codegenfixture.v1.EchoService/Watch`. -/
structure «WatchStream» where
  inner : GrpcLeanin.ServerStream

namespace «WatchStream»

/-- Receive the next response message, or `none` at a clean OK end. -/
def receiveNext (handle : «WatchStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error (Option «codegenfixture».«v1».«SharedReply»)) := do
  match ← GrpcLeanin.ServerStream.receiveNext handle.inner with
  | .error error => pure (.error error)
  | .ok none => pure (.ok none)
  | .ok (some payload) =>
      match Protobuf.decodeThe «codegenfixture».«v1».«SharedReply» payload with
      | .error error =>
          pure (.error (GrpcLeanin.Error.protocol s!"decode /codegenfixture.v1.EchoService/Watch: {error}"))
      | .ok reply => pure (.ok (some reply))

def terminal (handle : «WatchStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Grpc.ResponseInfo) :=
  GrpcLeanin.ServerStream.terminal handle.inner

def cancel (handle : «WatchStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.ServerStream.cancel handle.inner

def deadline (handle : «WatchStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.ServerStream.deadline handle.inner

end «WatchStream»

/-- Typed client-streaming sender for `/codegenfixture.v1.EchoService/Upload`. -/
structure «UploadSender» where
  inner : GrpcLeanin.ClientStream

namespace «UploadSender»

/-- Encode and enqueue one request message. -/
def send (handle : «UploadSender») (request : «codegenfixture».«v1».«EchoRequest») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) := do
  match Protobuf.encode request with
  | .error error =>
      pure (.error (GrpcLeanin.Error.protocol s!"encode /codegenfixture.v1.EchoService/Upload: {error}"))
  | .ok payload => GrpcLeanin.ClientStream.send handle.inner payload

def closeSend (handle : «UploadSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.ClientStream.closeSend handle.inner

/-- Receive the single response message, propagating non-OK status. -/
def reply (handle : «UploadSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error «codegenfixture».«v1».«EchoReply») := do
  match ← GrpcLeanin.ClientStream.reply handle.inner with
  | .error error => pure (.error error)
  | .ok result =>
      match Protobuf.decodeThe «codegenfixture».«v1».«EchoReply» result.payload with
      | .error error =>
          pure (.error (GrpcLeanin.Error.protocol s!"decode /codegenfixture.v1.EchoService/Upload: {error}"))
      | .ok reply => pure (.ok reply)

def cancel (handle : «UploadSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.ClientStream.cancel handle.inner

def deadline (handle : «UploadSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.ClientStream.deadline handle.inner

end «UploadSender»

/-- Typed bidirectional handle for `/codegenfixture.v1.EchoService/Chat`. -/
structure «ChatCall» where
  inner : GrpcLeanin.BidiCall

namespace «ChatCall»

/-- Encode and enqueue one request message. -/
def send (handle : «ChatCall») (request : «codegenfixture».«v1».«Outer».«Nested») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) := do
  match Protobuf.encode request with
  | .error error =>
      pure (.error (GrpcLeanin.Error.protocol s!"encode /codegenfixture.v1.EchoService/Chat: {error}"))
  | .ok payload => GrpcLeanin.BidiCall.send handle.inner payload

def closeSend (handle : «ChatCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.BidiCall.closeSend handle.inner

/-- Receive and decode the next response message. -/
def receiveNext (handle : «ChatCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error (Option «codegenfixture».«v1».«EchoReply»)) := do
  match ← GrpcLeanin.BidiCall.receiveNext handle.inner with
  | .error error => pure (.error error)
  | .ok none => pure (.ok none)
  | .ok (some payload) =>
      match Protobuf.decodeThe «codegenfixture».«v1».«EchoReply» payload with
      | .error error =>
          pure (.error (GrpcLeanin.Error.protocol s!"decode /codegenfixture.v1.EchoService/Chat: {error}"))
      | .ok reply => pure (.ok (some reply))

def terminal (handle : «ChatCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Grpc.ResponseInfo) :=
  GrpcLeanin.BidiCall.terminal handle.inner

def cancel (handle : «ChatCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.BidiCall.cancel handle.inner

def deadline (handle : «ChatCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  GrpcLeanin.BidiCall.deadline handle.inner

end «ChatCall»

namespace «EchoServiceClient»

/-- gRPC method `codegenfixture.v1.EchoService/SayHello` (`/codegenfixture.v1.EchoService/SayHello`).
Owner-lane rule: open the call and invoke response-side operations (`receiveNext`, `terminal`, `cancel`, `deadline`, `reply`) on the channel's owner worker lane; `send`/`closeSend` on streaming handles are queue-only and may run from any lane. -/
def «SayHello» (client : «EchoServiceClient») (request : «codegenfixture».«v1».«EchoRequest»)
    (options : GrpcLeanin.CallOptions := {}) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «codegenfixture».«v1».«EchoReply») := do
  match Protobuf.encode request with
  | .error error =>
      pure (.error (GrpcLeanin.Error.protocol s!"encode /codegenfixture.v1.EchoService/SayHello: {error}"))
  | .ok payload =>
      match ← GrpcLeanin.unary client.channel "/codegenfixture.v1.EchoService/SayHello" payload options with
      | .error error => pure (.error error)
      | .ok result =>
          match Protobuf.decodeThe «codegenfixture».«v1».«EchoReply» result.payload with
          | .error error =>
              pure (.error (GrpcLeanin.Error.protocol s!"decode /codegenfixture.v1.EchoService/SayHello: {error}"))
          | .ok reply => pure (.ok reply)

/-- gRPC method `codegenfixture.v1.EchoService/Watch` (`/codegenfixture.v1.EchoService/Watch`).
Owner-lane rule: open the call and invoke response-side operations (`receiveNext`, `terminal`, `cancel`, `deadline`, `reply`) on the channel's owner worker lane; `send`/`closeSend` on streaming handles are queue-only and may run from any lane. -/
def «Watch» (client : «EchoServiceClient») (request : «codegenfixture».«v1».«SharedRequest»)
    (options : GrpcLeanin.CallOptions := {}) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «WatchStream») := do
  match Protobuf.encode request with
  | .error error =>
      pure (.error (GrpcLeanin.Error.protocol s!"encode /codegenfixture.v1.EchoService/Watch: {error}"))
  | .ok payload =>
      match ← GrpcLeanin.ServerStream.open client.channel "/codegenfixture.v1.EchoService/Watch" payload options with
      | .error error => pure (.error error)
      | .ok inner => pure (.ok { inner := inner })

/-- gRPC method `codegenfixture.v1.EchoService/Upload` (`/codegenfixture.v1.EchoService/Upload`).
Owner-lane rule: open the call and invoke response-side operations (`receiveNext`, `terminal`, `cancel`, `deadline`, `reply`) on the channel's owner worker lane; `send`/`closeSend` on streaming handles are queue-only and may run from any lane. -/
def «Upload» (client : «EchoServiceClient»)
    (options : GrpcLeanin.CallOptions := {}) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «UploadSender») := do
  match ← GrpcLeanin.ClientStream.open client.channel "/codegenfixture.v1.EchoService/Upload" options with
  | .error error => pure (.error error)
  | .ok inner => pure (.ok { inner := inner })

/-- gRPC method `codegenfixture.v1.EchoService/Chat` (`/codegenfixture.v1.EchoService/Chat`).
Owner-lane rule: open the call and invoke response-side operations (`receiveNext`, `terminal`, `cancel`, `deadline`, `reply`) on the channel's owner worker lane; `send`/`closeSend` on streaming handles are queue-only and may run from any lane. -/
def «Chat» (client : «EchoServiceClient»)
    (options : GrpcLeanin.CallOptions := {}) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «ChatCall») := do
  match ← GrpcLeanin.BidiCall.open client.channel "/codegenfixture.v1.EchoService/Chat" options with
  | .error error => pure (.error error)
  | .ok inner => pure (.ok { inner := inner })

end «EchoServiceClient»

end «codegenfixture».«v1»
