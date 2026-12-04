package jing.grpc.dispatch

enum ProtoValue {
  case Str(value: String)
  case Bool(value: Boolean)
  case I32(value: Int)
  case I64(value: Long)
  case F32(value: Float)
  case F64(value: Double)
  case Bytes(value: Array[Byte])
  case EnumName(name: String)
  case Msg(fields: List[(String, ProtoValue)])
  case Repeated(values: List[ProtoValue])
  case Pairs(entries: List[(ProtoValue, ProtoValue)])
}
