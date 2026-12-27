module

public import Protobuf.Encoding
public import Protobuf.ProtoMessage
public import Protobuf.Base64
public import Protobuf.Reflection
meta import Protobuf.Notation


public section

open Protobuf Encoding
open scoped Protobuf.Notation
message «codegenfixture».«v1».«SharedRequest» {
  «string» «text» = 1;
}

message «codegenfixture».«v1».«SharedReply» {
  «string» «text» = 1;
}

 private  initialize  «protobuf.fileDescriptor.636f646567656e666978747572652f76312f636f6d6d6f6e2e70726f746f»  :  «Protobuf».«Reflection».«FileDescriptor»  ←  «Protobuf».«Reflection».«generatedPool».«registerFileBase64!»  "Ch5jb2RlZ2VuZml4dHVyZS92MS9jb21tb24ucHJvdG8SEWNvZGVnZW5maXh0dXJlLnYxIiMKDVNoYXJlZFJlcXVlc3QSEgoEdGV4dBgBIAEoCVIEdGV4dCIhCgtTaGFyZWRSZXBseRISCgR0ZXh0GAEgASgJUgR0ZXh0YgZwcm90bzM=" 

 instance  :  «Protobuf».«Reflection».«ReflectMessage»  «codegenfixture».«v1».«SharedRequest»  :=  {  «descriptor»  :=  «Protobuf».«Reflection».«MessageDescriptor».«mk»  «Protobuf».«Reflection».«generatedPool»  "codegenfixture.v1.SharedRequest"  ,  «toMessagePartial»  :=  «codegenfixture».«v1».«SharedRequest».«protobuf.internal».«toMessagePartial»  ,  «fromMessage»  :=  fun  «wire»  =>  «codegenfixture».«v1».«SharedRequest».«protobuf.internal».«fromMessage»  «wire»  } 

 instance  :  «Protobuf».«Reflection».«ReflectMessage»  «codegenfixture».«v1».«SharedReply»  :=  {  «descriptor»  :=  «Protobuf».«Reflection».«MessageDescriptor».«mk»  «Protobuf».«Reflection».«generatedPool»  "codegenfixture.v1.SharedReply"  ,  «toMessagePartial»  :=  «codegenfixture».«v1».«SharedReply».«protobuf.internal».«toMessagePartial»  ,  «fromMessage»  :=  fun  «wire»  =>  «codegenfixture».«v1».«SharedReply».«protobuf.internal».«fromMessage»  «wire»  } 
