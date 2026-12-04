package jing.grpc

import cats.effect.Async
import jing.grpc.staging.ProtoMacro
import scala.quoted.*

transparent inline def client[F[_]](inline host: String, inline port: Int, inline service: String)(using
    async: Async[F]
): Any =
  ${ ProtoMacro.expandClient[F]('host, 'port, 'service, 'async) }
