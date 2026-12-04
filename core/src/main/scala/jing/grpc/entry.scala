package jing.grpc

import jing.grpc.staging.ProtoMacro
import scala.quoted.*

transparent inline def client(inline host: String, inline port: Int, inline service: String): Any =
  ${ ProtoMacro.expandClient('host, 'port, 'service) }
