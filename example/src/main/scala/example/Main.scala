package example

import cats.effect.{IO, IOApp}

object Main extends IOApp.Simple {

  def run: IO[Unit] =
    switch.reconline.use { root =>
      val service = root.com.stey.switch.api.grpc.reconline.SteySwitchReconlineService
      switch.searchReconlineProjects(root, service).flatMap { ids =>
        IO.println(ids.mkString(","))
      }
    }

}
