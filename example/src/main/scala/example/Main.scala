package example

import cats.effect.{IO, IOApp}

object Main extends IOApp.Simple {

  def run: IO[Unit] =
    im.connect.use { service =>
      im.chat(service, java.util.UUID.randomUUID())
    } >>
    switch.reconline.use { service =>
      switch.searchReconlineProjects(service).flatMap { response =>
        IO.println(response)
      }
    }

}
