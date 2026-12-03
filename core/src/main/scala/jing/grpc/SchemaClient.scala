package jing.grpc

import cats.effect.Resource
import cats.effect.std.Dispatcher
import cats.effect.IO
import io.grpc.Channel

/** A staged schema whose calls are placed on one channel.
  *
  * `clientResource` matches the fs2-grpc client: the channel and dispatcher
  * are acquired outside, and each rpc returns `IO` directly.
  */
final class SchemaClient[Api](private val make: (Channel, Dispatcher[IO]) => Api) {
  type Client = Api

  def clientResource(channel: Channel, dispatcher: Dispatcher[IO]): Resource[IO, Api] =
    Resource.pure(make(channel, dispatcher))
}
