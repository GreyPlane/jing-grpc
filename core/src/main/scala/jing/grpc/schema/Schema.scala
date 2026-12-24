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

final case class Message(name: String, members: List[Member], fullName: String = "") {
  def fields: List[Field] = members.collect { case Member.Value(field) => field }
}

final case class SealedOneof(optional: Boolean, cases: List[OneOfCase])

object SealedOneof {
  def from(members: List[Member]): Option[SealedOneof] = members match {
    case List(Member.Choice(name, cases)) if name == "sealed_value" || name == "sealed_value_optional" =>
      val records = cases.collect { case OneOfCase(_, _, Shape.Record(fullName, _)) => fullName }
      if cases.nonEmpty && records.length == cases.length && records.distinct.length == cases.length then
        Some(SealedOneof(name == "sealed_value_optional", cases))
      else None
    case _ => None
  }

  def from(shape: Shape): Option[SealedOneof] = shape match {
    case Shape.Record(_, members) => from(members)
    case _                        => None
  }
}
final case class Rpc(
    name: String,
    input: Message,
    output: Message,
    clientStreaming: Boolean = false,
    serverStreaming: Boolean = false,
)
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
