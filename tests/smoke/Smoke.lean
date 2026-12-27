import Protobuf
import TransportLeanin.Client

/-!
Compile-only smoke module for the pinned dependency graph. It is an ordinary (non-`module`) file
because `TransportLeanin.Client` is an ordinary file while `Protobuf` is a module file; an
ordinary file can import both. It checks that real public symbols from both dependencies
elaborate together.
-/

open Protobuf TransportLeanin.Client

example (α : Type) [ProtoMessage α] (bytes : ByteArray) :
    Except Encoding.ProtoError α :=
  decode bytes

example : Client → Option Error :=
  fun _ => some .closed

example : String :=
  Error.toString .closed
