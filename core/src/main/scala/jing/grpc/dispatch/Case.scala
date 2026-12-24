package jing.grpc.dispatch

import scala.collection.immutable.Map

/** One selected case of a protobuf oneof.
  *
  * `jingGrpcCase` is the case's field name. The map holds the case value so
  * structural selection can read it. `jingGrpcValue` is that value packed for
  * `DynamicCall`.
  */
final class Case(
    private[grpc] val jingGrpcCase: String,
    values: Map[String, Any],
    private[grpc] val jingGrpcValue: ProtoValue,
) extends Dispatch {
  private[grpc] def jingGrpcField(name: String): Any = selectDynamic(name)

  def selectDynamic(name: String): Any =
    values.getOrElse(name, throw new NoSuchElementException(s"jing.grpc: no member '$name'"))

  def applyDynamic(name: String)(args: Any*): Any =
    selectDynamic(name).asInstanceOf[Seq[Any] => Any](args)
}
