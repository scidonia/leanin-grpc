import Grpc.Metadata

namespace Grpc

/-- Injected clock value in nanoseconds. -/
structure Clock where
  nowNanos : Nat
  deriving DecidableEq, Repr, Inhabited

/-- A parsed `grpc-timeout` duration. -/
structure GrpcTimeout where
  nanoseconds : Nat
  deriving DecidableEq, Repr, Inhabited

private def isDigitChar (c : Char) : Bool :=
  let v := c.toNat
  decide (48 ≤ v ∧ v ≤ 57)

private def digitVal (c : Char) : Nat :=
  c.toNat - 48

private def parseDigits (cs : List Char) : Option Nat :=
  if cs.isEmpty || cs.length > 8 then none
  else
    let rec go (acc : Nat) : List Char → Option Nat
      | [] => some acc
      | c :: rest =>
        if isDigitChar c then go (acc * 10 + digitVal c) rest else none
    go 0 cs

private def timeoutUnitNanos (c : Char) : Option Nat :=
  match c with
  | 'H' => some 3600000000000
  | 'M' => some 60000000000
  | 'S' => some 1000000000
  | 'm' => some 1000000
  | 'u' => some 1000
  | 'n' => some 1
  | _ => none

private def splitInitLast : List Char → Option (List Char × Char)
  | [] => none
  | [c] => some ([], c)
  | c :: rest =>
    match splitInitLast rest with
    | none => none
    | some (init, last) => some (c :: init, last)

/-- Parse a `grpc-timeout` value: 1–8 digits and one unit `H M S m u n`. -/
def parseGrpcTimeout (s : String) : Except String GrpcTimeout :=
  match splitInitLast s.toList with
  | none => .error "empty grpc-timeout"
  | some (digits, unit) =>
    match parseDigits digits, timeoutUnitNanos unit with
    | some n, some mult => .ok { nanoseconds := n * mult }
    | none, _ => .error "invalid grpc-timeout digits"
    | _, none => .error "invalid grpc-timeout unit"

private def formatTimeoutAt (nanos mult : Nat) (unit : Char) : Option String :=
  let v := (nanos + mult - 1) / mult
  if v ≤ 99999999 then some s!"{v}{unit}" else none

/-- Format a timeout in the smallest unit whose rounded-up value fits in 8 digits. -/
def formatGrpcTimeout (t : GrpcTimeout) : String :=
  let n := t.nanoseconds
  match formatTimeoutAt n 1 'n' with
  | some s => s
  | none =>
    match formatTimeoutAt n 1000 'u' with
    | some s => s
    | none =>
      match formatTimeoutAt n 1000000 'm' with
      | some s => s
      | none =>
        match formatTimeoutAt n 1000000000 'S' with
        | some s => s
        | none =>
          match formatTimeoutAt n 60000000000 'M' with
          | some s => s
          | none =>
            match formatTimeoutAt n 3600000000000 'H' with
            | some s => s
            | none => "99999999H"

/-- An absolute deadline in nanoseconds. -/
structure Deadline where
  deadlineNanos : Nat
  deriving DecidableEq, Repr, Inhabited

def Deadline.fromTimeout (clock : Clock) (timeout : GrpcTimeout) : Deadline :=
  { deadlineNanos := clock.nowNanos + timeout.nanoseconds }

def Deadline.remainingNanos (clock : Clock) (deadline : Deadline) : Nat :=
  deadline.deadlineNanos - clock.nowNanos

def Deadline.expired (clock : Clock) (deadline : Deadline) : Bool :=
  decide (clock.nowNanos ≥ deadline.deadlineNanos)

/-- The HTTP scheme carried on a gRPC request head. -/
inductive Scheme where
  | http
  | https
deriving Repr, BEq, DecidableEq

/-- The wire spelling of a request scheme. -/
def Scheme.toWire : Scheme → String
  | .http => "http"
  | .https => "https"

/-- Call parameters for building a request head. -/
structure RequestSpec where
  authority : String
  path : String
  scheme : Scheme := .https
  userAgent : String := "leanin-grpc/0.2.0"
  metadata : List MetaEntry := []
  deadline : Option Deadline := none
  clock : Clock := { nowNanos := 0 }
  deriving Repr

/-- The header list of an HTTP/2 gRPC request head. -/
structure RequestHead where
  headers : List Header
  deriving DecidableEq, Repr

private def pathIsAbsolute (p : String) : Bool :=
  match p.toList with
  | '/' :: _ => true
  | _ => false

/-- Build the ordered request head for `spec`, refusing invalid authority, path, or metadata. -/
def buildRequestHead (spec : RequestSpec) : Except String RequestHead :=
  if spec.authority == "" then
    .error "empty :authority"
  else if !pathIsAbsolute spec.path then
    .error "invalid :path"
  else
    match validateMetadata spec.metadata with
    | .error e => .error e
    | .ok entries =>
      let baseHeaders : List Header := [
        { name := ":method", value := "POST" },
        { name := ":scheme", value := spec.scheme.toWire },
        { name := ":path", value := spec.path },
        { name := ":authority", value := spec.authority },
        { name := "content-type", value := "application/grpc" },
        { name := "te", value := "trailers" },
        { name := "user-agent", value := spec.userAgent },
        { name := "grpc-accept-encoding", value := "identity" }
      ]
      let timeoutHeaders : List Header :=
        match spec.deadline with
        | none => []
        | some d =>
          let remaining := Deadline.remainingNanos spec.clock d
          [{ name := "grpc-timeout",
             value := formatGrpcTimeout { nanoseconds := remaining } }]
      let metaHeaders : List Header := entries.map (fun e =>
        match e.value with
        | .ascii v => { name := e.name, value := v }
        | .binary b => { name := e.name, value := encodeBase64 b })
      .ok { headers := baseHeaders ++ timeoutHeaders ++ metaHeaders }

end Grpc
