package jing.grpc

import jing.grpc.staging.ProtoMacro
import scala.quoted.*

transparent inline def reflect(inline host: String, inline port: Int, inline service: String): Any =
  ${ ProtoMacro.expandReflect('host, 'port, 'service) }
