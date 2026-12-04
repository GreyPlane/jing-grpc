package jing.grpc.staging

import cats.effect.Async
import jing.grpc.reflection.Reflect
import jing.grpc.schema.Schema
import scala.quoted.*

private[grpc] object ProtoMacro {
  def expandClient[F[_]: Type](
      host: Expr[String],
      port: Expr[Int],
      service: Expr[String],
      async: Expr[Async[F]],
  )(using Quotes): Expr[Any] =
    Stage.stagedClient[F](load(host, port, service), host, port, async)

  private def load(host: Expr[String], port: Expr[Int], service: Expr[String])(using Quotes): Schema = {
    import quotes.reflect.*
    val reflected =
      try Reflect.load(host.valueOrAbort, port.valueOrAbort, service.valueOrAbort)
      catch case error: Exception => report.errorAndAbort(s"reflection failed: ${error.getMessage}")
    reflected.skipped.foreach(reason => report.info(s"jing.grpc skipped $reason"))
    reflected
  }
}
