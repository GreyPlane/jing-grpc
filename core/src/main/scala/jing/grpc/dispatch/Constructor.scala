package jing.grpc.dispatch

import scala.language.dynamics
import scala.quoted.*

/** Constructor and extractor for one case of a sealed protobuf oneof.
  *
  * The type argument is that case, so hover shows the case definition. Named
  * and positional calls are checked against the case fields. `unapply` returns
  * the case so a response can be matched with
  * `OutStream.receiveMessage(message)`.
  */
final class Constructor[C](
    names: List[String],
    build: Seq[Any] => C,
    extract: Any => Option[C]
) extends Dynamic {
  inline def applyDynamic(op: String)(inline args: Any*): C =
    ${ Constructor.positional[C]('op, 'args, '{ this }) }

  inline def applyDynamicNamed(op: String)(inline args: (String, Any)*): C =
    ${ Constructor.named[C]('op, 'args, '{ this }) }

  private[grpc] def construct(op: String, args: Seq[Any]): C =
    if op != "apply" then
      throw new NoSuchElementException(s"jing.grpc: no member '$op'")
    else if args.length != names.length then
      throw new NoSuchElementException(
        s"jing.grpc: expected ${names.length} arguments, found ${args.length}"
      )
    else build(args)

  def unapply(value: Any): Option[C] = extract(value)
}

object Constructor {
  def positional[C: Type](
      op: Expr[String],
      args: Expr[Seq[Any]],
      self: Expr[Constructor[C]]
  )(using Quotes): Expr[C] = {
    import quotes.reflect.*
    checkOp(op)
    val allowed = fieldNames(TypeRepr.of[C])
    val supplied = varargs(args)
    if supplied.length != allowed.length then
      report.errorAndAbort(
        s"jing.grpc: expected ${allowed.length} arguments, found ${supplied.length}"
      )
    '{ $self.construct(${ op }, $args) }
  }

  def named[C: Type](
      op: Expr[String],
      args: Expr[Seq[(String, Any)]],
      self: Expr[Constructor[C]]
  )(using Quotes): Expr[C] = {
    import quotes.reflect.*
    checkOp(op)
    val allowed = fieldNames(TypeRepr.of[C])
    val supplied = namedArgs(args)
    supplied.foreach { (name, _) =>
      if name.nonEmpty && !allowed.contains(name) then
        report.errorAndAbort(s"jing.grpc: no argument '$name'")
    }
    val ordered = allowed.zipWithIndex.map { (name, index) =>
      supplied
        .collectFirst { case (`name`, value) => value }
        .orElse {
          supplied.lift(index).collect { case ("", value) => value }
        }
        .getOrElse(report.errorAndAbort(s"jing.grpc: missing argument '$name'"))
    }
    '{ $self.construct(${ op }, ${ Expr.ofSeq(ordered) }) }
  }

  private def checkOp(using Quotes)(op: Expr[String]): Unit =
    op.value match {
      case Some("apply") | None => ()
      case Some(other)          =>
        quotes.reflect.report.errorAndAbort(s"jing.grpc: no member '$other'")
    }

  private def fieldNames(using
      Quotes
  )(tpe: quotes.reflect.TypeRepr): List[String] = {
    import quotes.reflect.*
    tpe.dealias match {
      case Refinement(parent, name, _) => fieldNames(parent) :+ name
      case _                           => Nil
    }
  }

  private def varargs(using Quotes)(args: Expr[Seq[Any]]): List[Expr[Any]] = {
    import quotes.reflect.*
    def loop(tree: Term): List[Term] = tree match {
      case Inlined(_, _, inner) => loop(inner)
      case Typed(inner, _)      => loop(inner)
      case Repeated(elems, _)   => elems.toList
      case other                =>
        report.errorAndAbort(s"jing.grpc: unexpected arguments ${other.show}")
    }
    loop(args.asTerm).map(_.asExpr)
  }

  private def namedArgs(using
      Quotes
  )(args: Expr[Seq[(String, Any)]]): List[(String, Expr[Any])] = {
    import quotes.reflect.*
    def loop(tree: Term): List[Term] = tree match {
      case Inlined(_, _, inner) => loop(inner)
      case Typed(inner, _)      => loop(inner)
      case Repeated(elems, _)   => elems.toList
      case other                =>
        report.errorAndAbort(s"jing.grpc: unexpected arguments ${other.show}")
    }
    loop(args.asTerm).map { elem =>
      def pair(tree: Term): (String, Expr[Any]) = tree match {
        case Inlined(_, _, inner) => pair(inner)
        case Typed(inner, _)      => pair(inner)
        case Apply(
              TypeApply(_, _),
              List(Literal(StringConstant(name)), value)
            ) =>
          (name, value.asExpr)
        case Apply(_, List(Literal(StringConstant(name)), value)) =>
          (name, value.asExpr)
        case other =>
          report.errorAndAbort(
            s"jing.grpc: unexpected named argument ${other.show}"
          )
      }
      pair(elem)
    }
  }
}
