ThisBuild / scalaVersion := "3.7.4"
ThisBuild / organization := "io.github.greyplan"
ThisBuild / version := "0.0.5"

val grpcVersion = "1.62.2"
val fs2GrpcVersion = "3.1.2"
val catsEffectVersion = "3.7.0"

lazy val root = (project in file("."))
  .aggregate(core, example)
  .settings(
    name := "jing-grpc-build",
    publish / skip := true,
  )

lazy val core = (project in file("core"))
  .settings(
    name := "jing-grpc",
    scalacOptions ++= Seq("-deprecation", "-feature"),
    libraryDependencies ++= Seq(
      "org.scala-lang" %% "scala3-compiler" % scalaVersion.value,
      "org.typelevel" %% "cats-effect" % catsEffectVersion,
      "co.fs2" %% "fs2-core" % "3.13.0",
      "org.typelevel" %% "fs2-grpc-runtime" % fs2GrpcVersion,
      "io.grpc" % "grpc-api" % grpcVersion,
      "io.grpc" % "grpc-protobuf" % grpcVersion,
      "io.grpc" % "grpc-stub" % grpcVersion,
      "io.grpc" % "grpc-services" % grpcVersion,
      "io.grpc" % "grpc-netty-shaded" % grpcVersion,
    ),
  )

lazy val example = (project in file("example"))
  .dependsOn(core)
  .settings(
    name := "jing-grpc-example",
    publish / skip := true,
    fork := true,
    scalacOptions ++= Seq("-deprecation", "-feature"),
  )
