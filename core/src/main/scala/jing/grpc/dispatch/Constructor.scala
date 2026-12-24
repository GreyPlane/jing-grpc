package jing.grpc.dispatch

import scala.language.dynamics

/** Constructor and extractor for one case of a sealed protobuf oneof.
  *
  * Named arguments follow `names`. `unapply` returns the case payload so a
  * response can be matched with `OutStream.receiveMessage(message)`.
  */
final class Constructor[R, P](
    names: List[String],
    build: Seq[Any] => R,
    extract: Any => Option[P]
) extends Dynamic {
  def applyDynamic(op: String)(args: Any*): R =
    if op == "apply" then build(args.toSeq)
    else throw new NoSuchElementException(s"jing.grpc: no member '$op'")

  def applyDynamicNamed(op: String)(args: (String, Any)*): R =
    if op != "apply" then
      throw new NoSuchElementException(s"jing.grpc: no member '$op'")
    else {
      val supplied = args.toList
      val ordered = names.zipWithIndex.map { (name, index) =>
        supplied
          .collectFirst { case (`name`, value) => value }
          .orElse {
            supplied.lift(index).collect { case ("", value) => value }
          }
          .getOrElse(
            throw new NoSuchElementException(
              s"jing.grpc: missing argument '$name'"
            )
          )
      }
      build(ordered)
    }

  def unapply(value: Any): Option[P] = extract(value)
}
