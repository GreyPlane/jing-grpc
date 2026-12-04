package example

import cats.effect.{IO, IOApp}

object Main extends IOApp.Simple {

  def run: IO[Unit] =
    switch.reconline.use { service =>
      switch.searchReconlineProjects(service).flatMap { ids =>
        IO.println(ids.mkString(","))
      }
    }

}
