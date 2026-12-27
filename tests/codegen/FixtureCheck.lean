import Protobuf
import GrpcLeanin
import LeanIn.Task.Basic
import «CodegenFixture».«codegenfixture».«v1».«common»
import «CodegenFixture».«codegenfixture».«v1».«echo»
import «CodegenFixture».«codegenfixture».«v1».«echoGrpc»
import «CodegenFixture».«codegenfixture».«v1».«only_messages»

/-!
Compile-only elaboration check for the generated fixtures. It names every generated message,
client structure, method, handle type, and handle operation with its exact signature and runs
nothing.
-/

open «codegenfixture».«v1»

#check «SharedRequest»
#check «SharedReply»
#check «EchoRequest»
#check «EchoReply»
#check «Outer»
#check «Outer».«Nested»
#check «OnlyMessage»
#check «EchoServiceClient»
#check «WatchStream»
#check «UploadSender»
#check «ChatCall»
#check «EchoServiceClient».«SayHello»
#check «EchoServiceClient».«Watch»
#check «EchoServiceClient».«Upload»
#check «EchoServiceClient».«Chat»

example (client : «EchoServiceClient») : GrpcLeanin.Channel :=
  client.channel

example (handle : «WatchStream») : GrpcLeanin.ServerStream :=
  handle.inner

example (handle : «UploadSender») : GrpcLeanin.ClientStream :=
  handle.inner

example (handle : «ChatCall») : GrpcLeanin.BidiCall :=
  handle.inner

example (client : «EchoServiceClient») (request : «EchoRequest»)
    (options : GrpcLeanin.CallOptions) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «EchoReply») :=
  «EchoServiceClient».«SayHello» client request options

example (client : «EchoServiceClient») (request : «EchoRequest») :
    LeanIn.Task.Async (Except GrpcLeanin.Error «EchoReply») :=
  «EchoServiceClient».«SayHello» client request

example (client : «EchoServiceClient») (request : «SharedRequest»)
    (options : GrpcLeanin.CallOptions) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «WatchStream») :=
  «EchoServiceClient».«Watch» client request options

example (client : «EchoServiceClient») (options : GrpcLeanin.CallOptions) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «UploadSender») :=
  «EchoServiceClient».«Upload» client options

example (client : «EchoServiceClient») (options : GrpcLeanin.CallOptions) :
    LeanIn.Task.Async (Except GrpcLeanin.Error «ChatCall») :=
  «EchoServiceClient».«Chat» client options

example (handle : «WatchStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error (Option «SharedReply»)) :=
  «WatchStream».receiveNext handle

example (handle : «WatchStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Grpc.ResponseInfo) :=
  «WatchStream».terminal handle

example (handle : «WatchStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  «WatchStream».cancel handle

example (handle : «WatchStream») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  «WatchStream».deadline handle

example (handle : «UploadSender») (request : «EchoRequest») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  «UploadSender».send handle request

example (handle : «UploadSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  «UploadSender».closeSend handle

example (handle : «UploadSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error «EchoReply») :=
  «UploadSender».reply handle

example (handle : «UploadSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  «UploadSender».cancel handle

example (handle : «UploadSender») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  «UploadSender».deadline handle

example (handle : «ChatCall») (request : «Outer».«Nested») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  «ChatCall».send handle request

example (handle : «ChatCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  «ChatCall».closeSend handle

example (handle : «ChatCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error (Option «EchoReply»)) :=
  «ChatCall».receiveNext handle

example (handle : «ChatCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Grpc.ResponseInfo) :=
  «ChatCall».terminal handle

example (handle : «ChatCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  «ChatCall».cancel handle

example (handle : «ChatCall») :
    LeanIn.Task.Async (Except GrpcLeanin.Error Unit) :=
  «ChatCall».deadline handle
