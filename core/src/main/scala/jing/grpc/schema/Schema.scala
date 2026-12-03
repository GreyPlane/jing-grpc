package jing.grpc.schema

import com.google.protobuf.Descriptors.FileDescriptor

final case class Field(name: String, number: Int, shape: Shape, optional: Boolean = false)
final case class OneOfCase(name: String, number: Int, shape: Shape)

enum Member {
  case Value(field: Field)
  case Choice(name: String, cases: List[OneOfCase])
}

enum Shape {
  case Scalar(of: jing.grpc.schema.Scalar)
  case EnumType(fullName: String, values: List[String])
  case Record(fullName: String, members: List[Member])
  case Repeated(element: Shape)
  case Dict(key: jing.grpc.schema.Scalar, value: Shape)
}

final case class EnumDef(fullName: String, values: List[String])

final case class Message(name: String, members: List[Member]) {
  def fields: List[Field] = members.collect { case Member.Value(field) => field }
}
final case class Rpc(name: String, input: Message, output: Message)
final case class Service(name: String, fullName: String, rpcs: List[Rpc])

final case class Schema(
    packageName: String,
    messages: List[Message],
    services: List[Service],
    descriptor: FileDescriptor,
    skipped: List[String] = Nil,
    enums: List[EnumDef] = Nil,
)

enum Scalar {
  case Str, Bool, I32, I64, U32, U64, S32, S64, Fixed32, Fixed64, Sfixed32, Sfixed64, F32, F64, Bytes
}
