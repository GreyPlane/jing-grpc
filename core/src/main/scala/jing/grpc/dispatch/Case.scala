package jing.grpc.dispatch

import scala.collection.immutable.Map

/** One selected case of a protobuf oneof.
  *
  * The type argument is the case's field name, so union members stay distinct
  * even when two cases share the same payload fields. `jingGrpcCase` is that
  * name at runtime. The map holds the case value so structural selection can
  * read it. `jingGrpcValue` is that value packed for `DynamicCall`.
  */
final class Case[N <: String](
    private[grpc] val jingGrpcCase: String,
    values: Map[String, Any],
    private[grpc] val jingGrpcValue: ProtoValue
) extends Dispatch {
  def selectDynamic(name: String): Any =
    values.getOrElse(
      name,
      throw new NoSuchElementException(s"jing.grpc: no member '$name'")
    )

  def applyDynamic(name: String)(args: Any*): Any =
    selectDynamic(name).asInstanceOf[Seq[Any] => Any](args)
}
