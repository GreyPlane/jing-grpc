package jing.grpc.dispatch

import scala.collection.immutable.Map

/** Runtime carrier for a staged structural value.
  *
  * The Scala 3 structural-type example is a `Selectable` map cast to a
  * refinement. The macro builds that refinement from the proto (type pass) and
  * fills this map with the dynamic call (term pass).
  */
trait Dispatch extends Selectable {
  def selectDynamic(name: String): Any
  def applyDynamic(name: String)(args: Any*): Any
}

final class Record(fields: Map[String, Any]) extends Dispatch {
  private[grpc] def merge(extra: Map[String, Any]): Record =
    new Record(
      scala.collection.immutable.ListMap.from(fields.iterator ++ extra.iterator)
    )

  def selectDynamic(name: String): Any =
    fields.getOrElse(
      name,
      throw new NoSuchElementException(s"jing.grpc: no member '$name'")
    )

  def applyDynamic(name: String)(args: Any*): Any =
    selectDynamic(name).asInstanceOf[Seq[Any] => Any](args)

  override def toString: String =
    Show.fields(fields)
}
