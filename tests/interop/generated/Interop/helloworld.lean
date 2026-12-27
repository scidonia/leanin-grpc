module

public import Protobuf.Encoding
public import Protobuf.ProtoMessage
public import Protobuf.Base64
public import Protobuf.Reflection
meta import Protobuf.Notation


public section

open Protobuf Encoding
open scoped Protobuf.Notation
message «leanin».«grpc».«test».«HelloRequest» {
  «string» «name» = 1;
}

message «leanin».«grpc».«test».«HelloReply» {
  «string» «message» = 1;
}

 private  initialize  «protobuf.fileDescriptor.68656c6c6f776f726c642e70726f746f»  :  «Protobuf».«Reflection».«FileDescriptor»  ←  «Protobuf».«Reflection».«generatedPool».«registerFileBase64!»  "ChBoZWxsb3dvcmxkLnByb3RvEhBsZWFuaW4uZ3JwYy50ZXN0IiIKDEhlbGxvUmVxdWVzdBISCgRuYW1lGAEgASgJUgRuYW1lIiYKCkhlbGxvUmVwbHkSGAoHbWVzc2FnZRgBIAEoCVIHbWVzc2FnZTK+AgoHSW50ZXJvcBJFCgVVbmFyeRIeLmxlYW5pbi5ncnBjLnRlc3QuSGVsbG9SZXF1ZXN0GhwubGVhbmluLmdycGMudGVzdC5IZWxsb1JlcGx5Ek4KDFNlcnZlclN0cmVhbRIeLmxlYW5pbi5ncnBjLnRlc3QuSGVsbG9SZXF1ZXN0GhwubGVhbmluLmdycGMudGVzdC5IZWxsb1JlcGx5MAESTgoMQ2xpZW50U3RyZWFtEh4ubGVhbmluLmdycGMudGVzdC5IZWxsb1JlcXVlc3QaHC5sZWFuaW4uZ3JwYy50ZXN0LkhlbGxvUmVwbHkoARJMCghCaWRpRWNobxIeLmxlYW5pbi5ncnBjLnRlc3QuSGVsbG9SZXF1ZXN0GhwubGVhbmluLmdycGMudGVzdC5IZWxsb1JlcGx5KAEwAWIGcHJvdG8z" 

 instance  :  «Protobuf».«Reflection».«ReflectMessage»  «leanin».«grpc».«test».«HelloRequest»  :=  {  «descriptor»  :=  «Protobuf».«Reflection».«MessageDescriptor».«mk»  «Protobuf».«Reflection».«generatedPool»  "leanin.grpc.test.HelloRequest"  ,  «toMessagePartial»  :=  «leanin».«grpc».«test».«HelloRequest».«protobuf.internal».«toMessagePartial»  ,  «fromMessage»  :=  fun  «wire»  =>  «leanin».«grpc».«test».«HelloRequest».«protobuf.internal».«fromMessage»  «wire»  } 

 instance  :  «Protobuf».«Reflection».«ReflectMessage»  «leanin».«grpc».«test».«HelloReply»  :=  {  «descriptor»  :=  «Protobuf».«Reflection».«MessageDescriptor».«mk»  «Protobuf».«Reflection».«generatedPool»  "leanin.grpc.test.HelloReply"  ,  «toMessagePartial»  :=  «leanin».«grpc».«test».«HelloReply».«protobuf.internal».«toMessagePartial»  ,  «fromMessage»  :=  fun  «wire»  =>  «leanin».«grpc».«test».«HelloReply».«protobuf.internal».«fromMessage»  «wire»  } 
