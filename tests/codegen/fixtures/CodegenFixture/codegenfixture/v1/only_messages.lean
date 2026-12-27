module

public import Protobuf.Encoding
public import Protobuf.ProtoMessage
public import Protobuf.Base64
public import Protobuf.Reflection
meta import Protobuf.Notation


public section

open Protobuf Encoding
open scoped Protobuf.Notation
message «codegenfixture».«v1».«OnlyMessage» {
  «string» «value» = 1;
}

 private  initialize  «protobuf.fileDescriptor.636f646567656e666978747572652f76312f6f6e6c795f6d657373616765732e70726f746f»  :  «Protobuf».«Reflection».«FileDescriptor»  ←  «Protobuf».«Reflection».«generatedPool».«registerFileBase64!»  "CiVjb2RlZ2VuZml4dHVyZS92MS9vbmx5X21lc3NhZ2VzLnByb3RvEhFjb2RlZ2VuZml4dHVyZS52MSIjCgtPbmx5TWVzc2FnZRIUCgV2YWx1ZRgBIAEoCVIFdmFsdWViBnByb3RvMw==" 

 instance  :  «Protobuf».«Reflection».«ReflectMessage»  «codegenfixture».«v1».«OnlyMessage»  :=  {  «descriptor»  :=  «Protobuf».«Reflection».«MessageDescriptor».«mk»  «Protobuf».«Reflection».«generatedPool»  "codegenfixture.v1.OnlyMessage"  ,  «toMessagePartial»  :=  «codegenfixture».«v1».«OnlyMessage».«protobuf.internal».«toMessagePartial»  ,  «fromMessage»  :=  fun  «wire»  =>  «codegenfixture».«v1».«OnlyMessage».«protobuf.internal».«fromMessage»  «wire»  } 
