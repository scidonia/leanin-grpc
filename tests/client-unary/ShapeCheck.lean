import GrpcLeanin.Error
import GrpcLeanin.Body
import GrpcLeanin.Channel
import GrpcLeanin.Call
import GrpcLeanin.Unary
import TransportLeanin.Client
import Http.Client
import Http.Client.Config
import Http.Session.Transport
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Task.Basic
import Std.Time

/-!
Compile-only check of the public `GrpcLeanin` call-abstraction surface.

This file opens no socket, spawns no fixture, and defines no `main`. It elaborates exact types for
the channel, call, body-queue, error, and unary entry points, all four `CallShape` values, and every
call operation, so a signature change is a compile error before live checks run.

Run from the repository root:

```bash
nix develop "path:$PWD" -c lake env lean tests/client-unary/ShapeCheck.lean
```
-/

open GrpcLeanin

namespace ClientUnaryShapeCheck

/-! ## Channel configuration and construction -/

example : ChannelSecurity := .tls
example : ChannelSecurity := .cleartext

example (security : ChannelSecurity) : ChannelSecurity :=
  match security with
  | .tls => .tls
  | .cleartext => .cleartext

example : Grpc.Scheme := .http
example : Grpc.Scheme := .https
example : String := Grpc.Scheme.http.toWire
example : Grpc.RequestSpec := {
  authority := "127.0.0.1:4317"
  path := "/example.Echo/Unary"
  scheme := .http
}

example : ChannelConfig := {
  authority := "127.0.0.1:443"
  security := .tls
  tls := {}
  defaultMetadata := []
  userAgent := "leanin-grpc/0.2.0"
  limits := {}
  recvChunkSize := 65536
  connectTimeout := Std.Time.Millisecond.Offset.ofNat 10000
  maxBodyBytes := 4 * 1024 * 1024
  maxConnections := 1
  pendingLimit := 64
  drainDeadlineMs := 5000
}

example {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : ChannelConfig)
    (clock : LeanIn.Runtime.Clock) (controls : IO TransportLeanin.Controls) :
    IO (Except Error Channel) :=
  Channel.new e config clock controls

example (channel : Channel) : String :=
  Channel.authority channel

example (channel : Channel) (request : Http.Request)
    (kind : Http.Session.StreamKind) (options : Http.Session.StreamOptions) :
    LeanIn.Task.Async (Except Error TransportLeanin.Client.StreamHandle) :=
  Channel.openStream channel request kind options

example (channel : Channel) : IO (Option Error) :=
  Channel.close channel

/-! ## Call time, options, and all four shapes -/

example (clock : LeanIn.Runtime.Clock) : CallTime :=
  CallTime.live clock

example (nowNanos : IO Nat) (sleepNanos : Nat → LeanIn.Task.Async Unit) : CallTime :=
  CallTime.manual nowNanos sleepNanos

example : CallOptions := {
  metadata := []
  timeout? := none
  maxSendMessageBytes := 4 * 1024 * 1024
  maxReceiveMessageBytes := 4 * 1024 * 1024
  maxResponseBodyBytes := 4 * 1024 * 1024
  time? := some (CallTime.manual (pure 0) (fun _ => pure ()))
}

example : CallShape := .unary
example : CallShape := .serverStreaming
example : CallShape := .clientStreaming
example : CallShape := .bidirectional

example (shape : CallShape) : CallShape :=
  match shape with
  | .unary => .unary
  | .serverStreaming => .serverStreaming
  | .clientStreaming => .clientStreaming
  | .bidirectional => .bidirectional

/-! ## Call operations for every shape -/

example (channel : Channel) (path : String) (shape : CallShape) (options : CallOptions) :
    LeanIn.Task.Async (Except Error Call) :=
  Call.open channel path shape options

example (channel : Channel) (path : String) : LeanIn.Task.Async (Except Error Call) :=
  Call.open channel path

example (call : Call) : CallShape :=
  Call.shape call

example (call : Call) (payload : ByteArray) :
    LeanIn.Task.Async (Except Error Unit) :=
  Call.send call payload

example (call : Call) : LeanIn.Task.Async (Except Error Unit) :=
  Call.closeSend call

example (call : Call) : LeanIn.Task.Async (Except Error (Option ByteArray)) :=
  Call.receiveNext call

example (call : Call) : LeanIn.Task.Async (Except Error Grpc.ResponseInfo) :=
  Call.terminal call

example (call : Call) : LeanIn.Task.Async (Except Error Unit) :=
  Call.cancel call

example (call : Call) : LeanIn.Task.Async (Except Error Unit) :=
  Call.deadline call

/-! ## Body queue surface -/

example : IO BodyQueue :=
  BodyQueue.new

example (capacity : Nat) : IO BodyQueue :=
  BodyQueue.new capacity

example (queue : BodyQueue) (bytes : ByteArray) :
    IO (Except BodySendError Unit) :=
  BodyQueue.send queue bytes

example (queue : BodyQueue) : IO Unit :=
  BodyQueue.closeSend queue

example (queue : BodyQueue) : IO Unit :=
  BodyQueue.stop queue

example (queue : BodyQueue) (reason : BodyStop) : IO Unit :=
  BodyQueue.stop queue reason

example (queue : BodyQueue) : Http.BodySource :=
  BodyQueue.toHttpSource queue

example (queue : BodyQueue) : IO Nat :=
  BodyQueue.pendingCount queue

example (queue : BodyQueue) : IO Nat :=
  BodyQueue.parkedCount queue

example : BodySendError := .full 2
example : BodySendError := .closed
example : BodySendError := .stopped "detail"
example : BodyStop := .close
example : BodyStop := .error "detail"

/-! ## Error and cause types -/

example : OwnerLaneRefusal := .wrongWorker
example : OwnerLaneRefusal := .unboundContext
example : OwnerLaneRefusal := .wrongExecutor

example (failure : Grpc.TransportFailure) (detail : String) : ErrorCause :=
  .transport failure detail

example (refusal : OwnerLaneRefusal) : ErrorCause :=
  .ownerLane refusal

example (detail : String) : ErrorCause :=
  .protocol detail

example : ErrorCause := .status
example : ErrorCause := .cancelled
example : ErrorCause := .deadline
example (limit : Nat) : ErrorCause := .bodyLimit limit
example (detail : String) : ErrorCause := .call detail

example (status : Grpc.Status) : Error :=
  Error.status status

example (status : Grpc.Status) (headers trailers : List Grpc.MetaEntry)
    (trailersOnly : Bool) (cause : Option ErrorCause) : Error :=
  Error.status status headers trailers trailersOnly cause

example (refusal : OwnerLaneRefusal) : Error :=
  Error.ownerLane refusal

example (detail : String) : Error :=
  Error.protocol detail

example (error : Error) : Grpc.StatusCode :=
  Error.code error

example (error : Error) : String :=
  Error.message error

example (error : TransportLeanin.Error) : Grpc.TransportFailure × String :=
  Error.mapTransportError error

example (error : TransportLeanin.Client.Error) : Error :=
  Error.mapClientError error

example (failure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) : Error :=
  Error.mapStreamPolicyFailure failure

/-! ## Unary projection -/

example (result : UnaryResult) : ByteArray :=
  result.payload

example (result : UnaryResult) : Grpc.ResponseInfo :=
  result.info

example (channel : Channel) (path : String) (payload : ByteArray)
    (options : CallOptions) :
    LeanIn.Task.Async (Except Error UnaryResult) :=
  unary channel path payload options

example (channel : Channel) (path : String) (payload : ByteArray) :
    LeanIn.Task.Async (Except Error UnaryResult) :=
  unary channel path payload

end ClientUnaryShapeCheck
