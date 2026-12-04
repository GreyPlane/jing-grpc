package jing.grpc.staging

import jing.grpc.reflection.Reflect
import jing.grpc.schema.Schema
import scala.quoted.*

private[grpc] object ProtoMacro {
  def expandClient(host: Expr[String], port: Expr[Int], service: Expr[String])(using Quotes): Expr[Any] =
    Stage.stagedClient(load(host, port, service), host, port)

  private def load(host: Expr[String], port: Expr[Int], service: Expr[String])(using Quotes): Schema = {
    import quotes.reflect.*
    val reflected =
      try Reflect.load(host.valueOrAbort, port.valueOrAbort, service.valueOrAbort)
      catch case error: Exception => report.errorAndAbort(s"reflection failed: ${error.getMessage}")
    reflected.skipped.foreach(reason => report.info(s"jing.grpc skipped $reason"))
    reflected
  }
}
