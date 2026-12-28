import Grpc
import Http.Client
import Http.Client.Config
import Http.Session.Transport
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Time
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Time
import TransportLeanin.Client
import TransportLeanin.Config
import GrpcLeanin.Error

namespace GrpcLeanin

/-- Transport security selected explicitly at channel creation. -/
inductive ChannelSecurity where
  | tls
  | cleartext
deriving Repr, BEq, DecidableEq

/-- Configuration for one gRPC channel. -/
structure ChannelConfig where
  authority : String
  /-- TLS configuration used when `security` is `.tls`; ignored for `.cleartext`. -/
  tls : Http.Client.TlsConfig := {}
  /-- Transport security mode: `.tls` by default, `.cleartext` for HTTP/2 prior knowledge. -/
  security : ChannelSecurity := .tls
  defaultMetadata : List Grpc.MetaEntry := []
  userAgent : String := "leanin-grpc/0.2.1"
  limits : Http.Wire.Limits := {}
  recvChunkSize : UInt64 := 65536
  connectTimeout : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 10000
  maxBodyBytes : Nat := 4 * 1024 * 1024
  maxConnections : Nat := 1
  pendingLimit : Nat := 64
  drainDeadlineMs : Nat := 5000
deriving Repr

/-- The clock and sleeper a call uses for deadlines. -/
structure CallTime where
  nowNanos : IO Nat
  sleepNanos : Nat → LeanIn.Task.Async Unit

instance : Repr CallTime where
  reprPrec _ _ := "CallTime"

namespace CallTime

/-- The live clock, sleeping through the runtime's timer wheel. -/
def live (clock : LeanIn.Runtime.Clock) : CallTime :=
  { nowNanos := clock.now
    sleepNanos := fun nanos =>
      LeanIn.Runtime.Time.sleep clock
        (Std.Time.Millisecond.Offset.ofNat ((nanos + 999999) / 1000000)) }

/-- A caller-supplied clock and sleeper, used for deterministic deadline checks. -/
def manual (nowNanos : IO Nat)
    (sleepNanos : Nat → LeanIn.Task.Async Unit) : CallTime :=
  { nowNanos := nowNanos, sleepNanos := sleepNanos }

end CallTime

private structure ChannelImpl where
  authority : String
  host : String
  port : Option Nat
  security : ChannelSecurity
  config : ChannelConfig
  clock : LeanIn.Runtime.Clock
  execToken : LeanIn.Sched.Executor.OwnerToken
  instanceId : Nat
  client : TransportLeanin.Client.Client

private structure ChannelSpec where
  ty : Type
  ofImpl : ChannelImpl → ty
  toImpl : ty → ChannelImpl

private def channelSpecImpl : ChannelSpec where
  ty := ChannelImpl
  ofImpl := id
  toImpl := id

private opaque channelSpec : ChannelSpec := channelSpecImpl

/-- An opaque gRPC channel over the LeanIn HTTP/2 client. -/
def Channel : Type := channelSpec.ty

private def mkChannel (impl : ChannelImpl) : Channel := channelSpec.ofImpl impl

private def channelImpl (channel : Channel) : ChannelImpl := channelSpec.toImpl channel

private def securityWireScheme : ChannelSecurity → String
  | .tls => "https"
  | .cleartext => "http"

private def securityScheme : ChannelSecurity → Grpc.Scheme
  | .tls => .https
  | .cleartext => .http

private def parseAuthority (scheme authority : String) : Except String (String × Option Nat) := do
  if authority.isEmpty then
    throw "authority is empty"
  match Http.Url.parse? (scheme ++ "://" ++ authority ++ "/") with
  | none => throw s!"invalid authority: {authority}"
  | some url =>
      if url.host.isEmpty || url.path != "/" || url.query != .empty then
        throw s!"invalid authority: {authority}"
      match Http.Client.Origin.ofUrl? url with
      | none => throw s!"invalid authority: {authority}"
      | some _ => pure (url.host, url.port)

namespace Channel

/-- Create a channel for a validated authority under its configured security mode. No socket is
opened here. -/
def new {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : ChannelConfig)
    (clock : LeanIn.Runtime.Clock) (controls : IO TransportLeanin.Controls) :
    IO (Except Error Channel) := do
  let wireScheme := securityWireScheme config.security
  match parseAuthority wireScheme config.authority with
  | .error detail => pure (.error (.protocol detail))
  | .ok (host, port) =>
      let tlsConfig : Http.Client.TlsConfig :=
        match config.security with
        | .tls => config.tls
        | .cleartext => {}
      let clientConfig : TransportLeanin.Client.Config := {
        connection := {
          protocol := .http2
          tls := tlsConfig
          limits := config.limits
          recvChunkSize := config.recvChunkSize
          connectTimeout := config.connectTimeout }
        retry := { maxAttempts := 1 }
        maxBodyBytes := config.maxBodyBytes
        maxConnections := config.maxConnections
        pendingLimit := config.pendingLimit
        drainDeadlineMs := config.drainDeadlineMs }
      match ← TransportLeanin.Client.Client.new e clientConfig controls with
      | .error error => pure (.error (Error.mapClientError error))
      | .ok client =>
          pure (.ok (mkChannel {
            authority := config.authority
            host := host
            port := port
            security := config.security
            config := config
            clock := clock
            execToken := LeanIn.Sched.Executor.ownerToken e
            instanceId := LeanIn.Sched.Executor.ownerInstanceId e
            client := client }))

/-- The configured authority of the channel. -/
def authority (channel : Channel) : String :=
  (channelImpl channel).authority

private def checkChannelOwner (channel : Channel) :
    LeanIn.Task.Async (Except Error Unit) := do
  let impl := channelImpl channel
  match ← LeanIn.Task.Async.currentOwnerLane? with
  | none => pure (.error (.ownerLane .unboundContext))
  | some (token, _) =>
      if LeanIn.Sched.Executor.OwnerToken.same token impl.execToken then
        pure (.ok ())
      else
        pure (.error (.ownerLane .wrongExecutor))

/-- Open one stream on the current owner lane of the channel's executor. -/
def openStream (channel : Channel) (request : Http.Request)
    (kind : Http.Session.StreamKind) (options : Http.Session.StreamOptions) :
    LeanIn.Task.Async (Except Error TransportLeanin.Client.StreamHandle) := do
  let impl := channelImpl channel
  match ← checkChannelOwner channel with
  | .error error => pure (.error error)
  | .ok () =>
      let expected := securityWireScheme impl.security
      if request.url.scheme.toLower != expected then
        pure (.error (.protocol
          s!"request scheme \"{request.url.scheme}\" does not match channel security (expected \"{expected}\")"))
      else
        match ← TransportLeanin.Client.Client.openStream impl.client request kind options with
        | .ok handle => pure (.ok handle)
        | .error failure => pure (.error (Error.mapStreamPolicyFailure failure))

/-- Close the channel's transports. Callable from an unpinned context. -/
def close (channel : Channel) : IO (Option Error) := do
  let impl := channelImpl channel
  match ← TransportLeanin.Client.Client.close impl.client with
  | none => pure none
  | some error => pure (some (Error.mapClientError error))

end Channel

/- Internal accessors shared by the call module. They are not part of the advertised channel
surface and expose no transport handles or mutable state. -/
namespace ChannelInternal

def host (channel : Channel) : String := (channelImpl channel).host

def port (channel : Channel) : Option Nat := (channelImpl channel).port

def security (channel : Channel) : ChannelSecurity := (channelImpl channel).security

def scheme (channel : Channel) : Grpc.Scheme :=
  securityScheme (channelImpl channel).security

def config (channel : Channel) : ChannelConfig := (channelImpl channel).config

def clock (channel : Channel) : LeanIn.Runtime.Clock := (channelImpl channel).clock

/-- An owner binding minted for one channel's caller lane. Its fields stay private to this module,
so the call layer can hold and re-check it without reading owner tokens. -/
structure ChannelBinding where
  private mk ::
  private token : LeanIn.Sched.Executor.OwnerToken
  private worker : Nat

/-- Bind the current owner lane to `channel`, refusing an absent lane or foreign executor. -/
def bindCurrent (channel : Channel) :
    LeanIn.Task.Async (Except Error ChannelBinding) := do
  let impl := channelImpl channel
  match ← LeanIn.Task.Async.currentOwnerLane? with
  | none => pure (.error (.ownerLane .unboundContext))
  | some (token, worker) =>
      if LeanIn.Sched.Executor.OwnerToken.same token impl.execToken then
        pure (.ok (ChannelBinding.mk token worker))
      else
        pure (.error (.ownerLane .wrongExecutor))

/-- Check that the current owner lane still matches `binding`. -/
def checkBinding (binding : ChannelBinding) :
    LeanIn.Task.Async (Except Error Unit) := do
  match ← LeanIn.Task.Async.currentOwnerLane? with
  | none => pure (.error (.ownerLane .unboundContext))
  | some (token, worker) =>
      if !LeanIn.Sched.Executor.OwnerToken.same token binding.token then
        pure (.error (.ownerLane .wrongExecutor))
      else if worker != binding.worker then
        pure (.error (.ownerLane .wrongWorker))
      else
        pure (.ok ())

end ChannelInternal

end GrpcLeanin
