package example

import cats.effect.IO
import fs2.Stream

import java.util.UUID
import scala.concurrent.duration.*

object im {

  private val groupId = UUID.randomUUID().toString

  // The host, port, and service arguments have to be literals.
  val connect = jing.grpc.client[IO](
    "stey-im.stey.svc.cluster.local",
    9000,
    "com.stey.im.api.grpc.connect.SteyImConnectService"
  )

  def chat(api: connect.Service, u1: UUID): IO[Unit] = {
    val in = api.com.stey.im.api.grpc.connect.instream.InStream
    val out = api.com.stey.im.api.grpc.connect.outstream.OutStream
    val enums = api.com.stey.im.api.grpc.enums

    val groupMessage = in.SendGroupMessage(
      businessDomain = enums.BusinessDomain.BUSINESS_DOMAIN_IM,
      messageId = UUID.randomUUID().toString,
      fromAccountId = u1.toString,
      toGroupId = groupId,
      messagePayload =
        """{"_type":"direct_message","directMessageContent":{"_type":"text","content":"hello"}}""",
      echo = None,
      at = None,
      capabilities = Nil
    )

    val input: Stream[IO, in.Value] =
      Stream[IO, in.Value](
        in.Connect(
          accountId = u1.toString,
          portal = enums.Portal.PORTAL_APP,
          at = None
        )
      ) ++ Stream[IO, in.Value](groupMessage).delayBy[IO](3.seconds) ++
        Stream.empty.delayBy[IO](10.minutes)

    api
      .connect(input.evalTap(message => IO.println(s"User1 send $message")))
      .evalTap {
        case out.Connected(_) =>
          IO.println("user 1 connected")
        case out.ReceiveMessage(message) =>
          IO.println(s"user 1 receive message ${message.messagePayload}")
        case out.Disconnected(_) =>
          IO.println("user 1 disconnected")
        case out.Empty() =>
          IO.unit
        case otherwise =>
          IO.println(s"$otherwise")
      }
      .compile
      .drain
  }

}
