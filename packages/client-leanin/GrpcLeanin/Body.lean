import Http.Value
import Std.Sync.Mutex

namespace GrpcLeanin

/-- Why a body-queue send was refused. -/
inductive BodySendError where
  | full (capacity : Nat)
  | closed
  | stopped (detail : String)
deriving Repr, BEq, DecidableEq

/-- How a body queue was stopped. The first stop wins. -/
inductive BodyStop where
  | close
  | error (detail : String)
deriving Repr, BEq, DecidableEq

private structure BodyQueueState where
  capacity : Nat
  entries : Array ByteArray := #[]
  sendClosed : Bool := false
  stop? : Option BodyStop := none
  parkedReaders : List Nat := []
  nextReaderId : Nat := 0

private inductive ReadyRead where
  | piece (bytes : ByteArray)
  | end
  | error (detail : String)

private def BodyQueueState.takeReady? (state : BodyQueueState) :
    Option (ReadyRead × BodyQueueState) :=
  match state.stop? with
  | some .close => some (.end, { state with entries := #[] })
  | some (.error detail) => some (.error detail, { state with entries := #[] })
  | none =>
      match state.entries[0]? with
      | some bytes =>
          some (.piece bytes, { state with entries := state.entries.extract 1 state.entries.size })
      | none =>
          if state.sendClosed then some (.end, state) else none

private structure BodyQueueImpl where
  capacity : Nat
  state : Std.Mutex BodyQueueState
  cv : Std.Condvar

private structure BodyQueueSpec where
  ty : Type
  ofImpl : BodyQueueImpl → ty
  toImpl : ty → BodyQueueImpl

private def bodyQueueSpecImpl : BodyQueueSpec where
  ty := BodyQueueImpl
  ofImpl := id
  toImpl := id

private opaque bodyQueueSpec : BodyQueueSpec := bodyQueueSpecImpl

/-- An opaque bounded thread-safe queue backing an incremental `Http.BodySource`. -/
def BodyQueue : Type := bodyQueueSpec.ty

private def mkBodyQueue (impl : BodyQueueImpl) : BodyQueue := bodyQueueSpec.ofImpl impl

private def bodyQueueImpl (queue : BodyQueue) : BodyQueueImpl := bodyQueueSpec.toImpl queue

namespace BodyQueue

/-- Create an empty queue with the given entry capacity. -/
def new (capacity : Nat := 16) : IO BodyQueue := do
  let state ← Std.Mutex.new ({ capacity := capacity } : BodyQueueState)
  let cv ← Std.Condvar.new
  pure (mkBodyQueue { capacity := capacity, state := state, cv := cv })

/-- Enqueue one non-empty body chunk without blocking. -/
def send (queue : BodyQueue) (bytes : ByteArray) : IO (Except BodySendError Unit) := do
  let impl := bodyQueueImpl queue
  let result ← impl.state.atomically do
    let state ← get
    match state.stop? with
    | some .close => pure (.error .closed)
    | some (.error detail) => pure (.error (.stopped detail))
    | none =>
        if state.sendClosed then
          pure (.error .closed)
        else if state.entries.size >= state.capacity then
          pure (.error (.full state.capacity))
        else
          set { state with entries := state.entries.push bytes }
          pure (.ok ())
  match result with
  | .ok () => impl.cv.notifyAll
  | .error _ => pure ()
  pure result

/-- Close the send side. Queued entries drain before the reader observes the end. -/
def closeSend (queue : BodyQueue) : IO Unit := do
  let impl := bodyQueueImpl queue
  impl.state.atomically do
    let state ← get
    if state.stop?.isNone && !state.sendClosed then
      set { state with sendClosed := true }
  impl.cv.notifyAll

/-- Stop the queue with the first reason seen. A clean stop wakes parked readers with `.end` and
discards queued entries; an error stop wakes them with `.error detail`. -/
def stop (queue : BodyQueue) (reason : BodyStop := .error "call stopped") : IO Unit := do
  let impl := bodyQueueImpl queue
  impl.state.atomically do
    let state ← get
    if state.stop?.isNone then
      set { state with stop? := some reason, entries := #[] }
  impl.cv.notifyAll

private def readNext (queue : BodyQueue) : IO Http.BodyRead := do
  let impl := bodyQueueImpl queue
  let readerId ← impl.state.atomically do
    let state ← get
    set { state with nextReaderId := state.nextReaderId + 1 }
    pure state.nextReaderId
  impl.state.atomicallyOnce impl.cv
    (pred := do
      let state ← get
      match state.takeReady? with
      | some _ => pure true
      | none =>
          if state.parkedReaders.contains readerId then
            pure false
          else
            set { state with parkedReaders := readerId :: state.parkedReaders }
            pure false)
    (k := do
      let state ← get
      let state := { state with
        parkedReaders := state.parkedReaders.filter (fun id => id != readerId) }
      set state
      match state.takeReady? with
      | some (.piece bytes, next) =>
          set next
          pure (.piece bytes)
      | some (.end, next) =>
          set next
          pure .end
      | some (.error detail, next) =>
          set next
          pure (.error detail)
      | none => pure .end)

/-- Produce a replayable HTTP request body source over this queue. -/
def toHttpSource (queue : BodyQueue) : Http.BodySource :=
  { openReader := pure { next := readNext queue } }

/-- The number of entries currently queued. -/
def pendingCount (queue : BodyQueue) : IO Nat :=
  (bodyQueueImpl queue).state.atomically do
    let state ← get
    pure state.entries.size

/-- The number of readers currently parked in `next`. -/
def parkedCount (queue : BodyQueue) : IO Nat :=
  (bodyQueueImpl queue).state.atomically do
    let state ← get
    pure state.parkedReaders.length

end BodyQueue

end GrpcLeanin
