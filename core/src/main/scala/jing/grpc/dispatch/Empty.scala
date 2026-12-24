package jing.grpc.dispatch

/** Unset case of a sealed protobuf oneof named `sealed_value`. */
case object Empty {
  def unapply(value: Any): Boolean = value == Empty
}
