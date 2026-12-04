package example

import cats.effect.IO
import cats.syntax.functor.*

import java.util.UUID
import scala.util.Random

object switch {

  private val hotelId = Random.nextInt(Int.MaxValue)
  private val projectId = UUID.randomUUID().toString
  private val ratePlanId = UUID.randomUUID().toString
  private val roomTypeId = UUID.randomUUID().toString

  // The host, port, and service arguments have to be literals.
  val reconline = jing.grpc.client[IO](
    "stey-switch.stey.svc.cluster.local",
    9000,
    "com.stey.switch.api.grpc.reconline.SteySwitchReconlineService",
  )

  def configReconlineProject(service: reconline.Service): IO[Unit] =
    service
      .ReconlineProjectInfoSet(
        projectId = projectId,
        idHotel = hotelId.toString,
      )
      .void

  def configReconlineRatePlan(service: reconline.Service): IO[Unit] =
    service
      .ReconlineRatePlanInfoSet(
        projectId = projectId,
        ratePlanId = ratePlanId,
        rateLevelCode = Some("BAR"),
        guarantee = None,
        cancel = None,
      )
      .void

  def configReconlineRoomType(service: reconline.Service): IO[Unit] =
    service
      .ReconlineRoomTypeInfoSet(
        projectId = projectId,
        roomTypeId = roomTypeId,
        roomTypeCode = Some("SGL"),
      )
      .void

  def searchReconlineProjects(api: reconline.Service): IO[List[String]] = {
    val enums = api.com.stey.common.sorter.grpc.Sorter.Order
    api
      .ReconlineProjectInfoSearch(
        filter = Some(
          (
            projectId = Some(projectId),
            idHotel = None,
          )
        ),
        pager = Some((size = 20, current = 1)),
        sorter = Some(
          (
            orders = List(
              (
                direction = enums.Direction.ASC,
                property = api.com.stey.switch.api.grpc.reconline.ReconlineProjectInfoSearchRequest
                  .SortProperty.SORT_PROPERTY_PROJECT_ID,
                ignoreCase = true,
                nullHandling = enums.NullHandling.NATIVE,
              )
            )
          )
        ),
      )
      .map(_.projectInfos.map(_.idHotel))
  }

}
