import Grpc
import LeanIn.Task.Basic
import GrpcLeanin.Error
import GrpcLeanin.Channel
import GrpcLeanin.Call

namespace GrpcLeanin

/-- A unary response: the single response message and its terminal metadata. -/
structure UnaryResult where
  payload : ByteArray
  info : Grpc.ResponseInfo
deriving Repr

/-- Perform one unary call: send one framed message, close the send side, read exactly one
message, and read the terminal response status and metadata. -/
def unary (channel : Channel) (path : String) (payload : ByteArray)
    (options : CallOptions := {}) :
    LeanIn.Task.Async (Except Error UnaryResult) := do
  match ← Call.open channel path .unary options with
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
          | .ok () =>
              match ← Call.receiveNext call with
              | .error error => pure (.error error)
              | .ok none => do
                  let _ ← Call.cancel call
                  pure (.error (.protocol "unary response carried no message"))
              | .ok (some responsePayload) =>
                  match ← Call.receiveNext call with
                  | .error error => pure (.error error)
                  | .ok (some _) => do
                      let _ ← Call.cancel call
                      pure (.error (.protocol "unary response carried more than one message"))
                  | .ok none =>
                      match ← Call.terminal call with
                      | .error error => pure (.error error)
                      | .ok info =>
                          if info.status.code == .ok then
                            pure (.ok { payload := responsePayload, info := info })
                          else
                            pure (.error (.status info.status info.headers info.trailers
                              info.trailersOnly (some .status)))

end GrpcLeanin
