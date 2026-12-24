package jing.grpc

import cats.effect.Resource
import cats.effect.kernel.MonadCancel

/** One reflected service, already bound to a channel.
  *
  * `use` yields a single value. RPC methods are members of that value, and so
  * is the package tree that holds enum constants, oneof constructors, and
  * sealed-oneof constructors. `Service` is that type. `resource` is the same
  * value as a `Resource` when it needs to be composed.
  */
final class ServiceClient[F[_], S](val resource: Resource[F, S]) {
  type Service = S

  def use[A](f: S => F[A])(using MonadCancel[F, Throwable]): F[A] =
    resource.use(f)
}
