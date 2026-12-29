package jing.grpc.dispatch

/** Renders staged protobuf values in the same shape as a case class. */
private[grpc] object Show {
  def product(prefix: String, values: Iterable[Any]): String =
    values.map(value).mkString(prefix + "(", ",", ")")

  def fields(values: Iterable[(String, Any)]): String =
    values
      .map { (name, field) => s"$name=${value(field)}" }
      .mkString("(", ",", ")")

  def value(field: Any): String =
    if field == null then "null" else field.toString
}
