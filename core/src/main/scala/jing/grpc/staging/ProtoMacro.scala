package jing.grpc.staging

import jing.grpc.reflection.Reflect
import scala.quoted.*

private[grpc] object ProtoMacro {
  def expandReflect(host: Expr[String], port: Expr[Int], service: Expr[String])(using Quotes): Expr[Any] = {
    import quotes.reflect.*
    val reflected =
      try Reflect.load(host.valueOrAbort, port.valueOrAbort, service.valueOrAbort)
      catch case error: Exception => report.errorAndAbort(s"reflection failed: ${error.getMessage}")
    reflected.skipped.foreach(reason => report.info(s"jing.grpc skipped $reason"))
    Stage.staged(reflected)
  }
}
