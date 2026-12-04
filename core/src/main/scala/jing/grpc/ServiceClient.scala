package jing.grpc

import cats.effect.{IO, Resource}

/** One reflected service, already bound to a channel.
  *
  * `use` yields a single value. RPC methods are members of that value, and so
  * is the package tree that holds enum constants and oneof constructors.
  * `Service` is that type. `resource` is the same value as a `Resource` when
  * it needs to be composed.
  */
final class ServiceClient[S](val resource: Resource[IO, S]) {
  type Service = S

  def use[A](f: S => IO[A]): IO[A] =
    resource.use(f)
}
