package example

import cats.effect.{IO, Resource}
import cats.effect.std.Dispatcher
import cats.syntax.functor.*
import fs2.grpc.syntax.all.*
import io.grpc.ManagedChannelBuilder

import java.util.UUID
import scala.util.Random

object switch {

  val host = "stey-switch.stey.svc.cluster.local"
  val port = 9000

  private val hotelId = Random.nextInt(Int.MaxValue)
  private val projectId = UUID.randomUUID().toString
  private val ratePlanId = UUID.randomUUID().toString
  private val roomTypeId = UUID.randomUUID().toString

  // The host, port, and service arguments have to be literals. Keep them the same as `host` and `port`.
  val api = jing.grpc.reflect(
    "stey-switch.stey.svc.cluster.local",
    9000,
    "com.stey.switch.api.grpc.reconline.SteySwitchReconlineService"
  )

  val reconline: Resource[IO, api.Client] =
    for {
      dispatcher <- Dispatcher.parallel[IO]
      channel <- ManagedChannelBuilder
        .forAddress(host, port)
        .usePlaintext()
        .resource[IO]
      client <- api.clientResource(channel, dispatcher)
    } yield client

  def configReconlineProject(
      service: api.SteySwitchReconlineService
  ): IO[Unit] =
    service
      .ReconlineProjectInfoSet(
        projectId = projectId,
        idHotel = hotelId.toString
      )
      .void

  def configReconlineRatePlan(
      service: api.SteySwitchReconlineService
  ): IO[Unit] =
    service
      .ReconlineRatePlanInfoSet(
        projectId = projectId,
        ratePlanId = ratePlanId,
        rateLevelCode = Some("BAR"),
        guarantee = None,
        cancel = None
      )
      .void

  def configReconlineRoomType(
      service: api.SteySwitchReconlineService
  ): IO[Unit] =
    service
      .ReconlineRoomTypeInfoSet(
        projectId = projectId,
        roomTypeId = roomTypeId,
        roomTypeCode = Some("SGL")
      )
      .void

  def searchReconlineProjects(
      root: api.Client,
      service: api.SteySwitchReconlineService,
  ): IO[List[String]] = {
    val enums = root.com.stey.common.sorter.grpc.Sorter.Order

    service
      .ReconlineProjectInfoSearch(
        filter = Some(
          (
            projectId = Some(projectId),
            idHotel = None
          )
        ),
        pager = Some((size = 20, current = 1)),
        sorter = Some(
          (
            orders = List(
              (
                direction = enums.Direction.ASC,
                property =
                  root.com.stey.switch.api.grpc.reconline.ReconlineProjectInfoSearchRequest.SortProperty.SORT_PROPERTY_PROJECT_ID,
                ignoreCase = true,
                nullHandling = enums.NullHandling.NATIVE
              )
            )
          )
        )
      )
      .map(_.projectInfos.map(_.idHotel))
  }

}
