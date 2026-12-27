module

public import Protobuf.Encoding
public import Protobuf.ProtoMessage
public import Protobuf.Base64
public import Protobuf.Reflection
meta import Protobuf.Notation
public import «CodegenFixture».«codegenfixture».«v1».«common»

public section

open Protobuf Encoding
open scoped Protobuf.Notation
message «codegenfixture».«v1».«EchoRequest» {
  «string» «text» = 1;
}

message «codegenfixture».«v1».«EchoReply» {
  «string» «text» = 1;
}

message «codegenfixture».«v1».«Outer» {
  «string» «name» = 1;
}

message «codegenfixture».«v1».«Outer».«Nested» {
  «string» «value» = 1;
}

 private  initialize  «protobuf.fileDescriptor.636f646567656e666978747572652f76312f6563686f2e70726f746f»  :  «Protobuf».«Reflection».«FileDescriptor»  ←  «Protobuf».«Reflection».«generatedPool».«registerFileBase64!»  "Chxjb2RlZ2VuZml4dHVyZS92MS9lY2hvLnByb3RvEhFjb2RlZ2VuZml4dHVyZS52MRoeY29kZWdlbmZpeHR1cmUvdjEvY29tbW9uLnByb3RvIiEKC0VjaG9SZXF1ZXN0EhIKBHRleHQYASABKAlSBHRleHQiHwoJRWNob1JlcGx5EhIKBHRleHQYASABKAlSBHRleHQiOwoFT3V0ZXISEgoEbmFtZRgBIAEoCVIEbmFtZRoeCgZOZXN0ZWQSFAoFdmFsdWUYASABKAlSBXZhbHVlMrkCCgtFY2hvU2VydmljZRJICghTYXlIZWxsbxIeLmNvZGVnZW5maXh0dXJlLnYxLkVjaG9SZXF1ZXN0GhwuY29kZWdlbmZpeHR1cmUudjEuRWNob1JlcGx5EksKBVdhdGNoEiAuY29kZWdlbmZpeHR1cmUudjEuU2hhcmVkUmVxdWVzdBoeLmNvZGVnZW5maXh0dXJlLnYxLlNoYXJlZFJlcGx5MAESSAoGVXBsb2FkEh4uY29kZWdlbmZpeHR1cmUudjEuRWNob1JlcXVlc3QaHC5jb2RlZ2VuZml4dHVyZS52MS5FY2hvUmVwbHkoARJJCgRDaGF0Eh8uY29kZWdlbmZpeHR1cmUudjEuT3V0ZXIuTmVzdGVkGhwuY29kZWdlbmZpeHR1cmUudjEuRWNob1JlcGx5KAEwAWIGcHJvdG8z" 

 instance  :  «Protobuf».«Reflection».«ReflectMessage»  «codegenfixture».«v1».«EchoRequest»  :=  {  «descriptor»  :=  «Protobuf».«Reflection».«MessageDescriptor».«mk»  «Protobuf».«Reflection».«generatedPool»  "codegenfixture.v1.EchoRequest"  ,  «toMessagePartial»  :=  «codegenfixture».«v1».«EchoRequest».«protobuf.internal».«toMessagePartial»  ,  «fromMessage»  :=  fun  «wire»  =>  «codegenfixture».«v1».«EchoRequest».«protobuf.internal».«fromMessage»  «wire»  } 

 instance  :  «Protobuf».«Reflection».«ReflectMessage»  «codegenfixture».«v1».«EchoReply»  :=  {  «descriptor»  :=  «Protobuf».«Reflection».«MessageDescriptor».«mk»  «Protobuf».«Reflection».«generatedPool»  "codegenfixture.v1.EchoReply"  ,  «toMessagePartial»  :=  «codegenfixture».«v1».«EchoReply».«protobuf.internal».«toMessagePartial»  ,  «fromMessage»  :=  fun  «wire»  =>  «codegenfixture».«v1».«EchoReply».«protobuf.internal».«fromMessage»  «wire»  } 

 instance  :  «Protobuf».«Reflection».«ReflectMessage»  «codegenfixture».«v1».«Outer»  :=  {  «descriptor»  :=  «Protobuf».«Reflection».«MessageDescriptor».«mk»  «Protobuf».«Reflection».«generatedPool»  "codegenfixture.v1.Outer"  ,  «toMessagePartial»  :=  «codegenfixture».«v1».«Outer».«protobuf.internal».«toMessagePartial»  ,  «fromMessage»  :=  fun  «wire»  =>  «codegenfixture».«v1».«Outer».«protobuf.internal».«fromMessage»  «wire»  } 

 instance  :  «Protobuf».«Reflection».«ReflectMessage»  «codegenfixture».«v1».«Outer».«Nested»  :=  {  «descriptor»  :=  «Protobuf».«Reflection».«MessageDescriptor».«mk»  «Protobuf».«Reflection».«generatedPool»  "codegenfixture.v1.Outer.Nested"  ,  «toMessagePartial»  :=  «codegenfixture».«v1».«Outer».«Nested».«protobuf.internal».«toMessagePartial»  ,  «fromMessage»  :=  fun  «wire»  =>  «codegenfixture».«v1».«Outer».«Nested».«protobuf.internal».«fromMessage»  «wire»  } 
