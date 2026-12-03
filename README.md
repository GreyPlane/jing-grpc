# Important

This project is a copy from (jing)[https://github.com/TomasMikula/jing] and purely vibe coded.

# jing-grpc

A Jing-style macro reads a gRPC schema through server reflection and places the call with `DynamicMessage` and fs2-grpc. There is no sbt-protoc step and no ScalaPB code generation.

```scala
import fs2.grpc.syntax.all.*

val api = jing.grpc.reflect(
  "stey-sc.stey.svc.cluster.local",
  9000,
  "com.stey.sc.api.grpc.config.SteyScConfigService",
)

val config: Resource[IO, api.Client] =
  for {
    dispatcher <- Dispatcher.parallel[IO]
    channel <- ManagedChannelBuilder.forAddress(host, port).usePlaintext().resource[IO]
    client <- api.clientResource(channel, dispatcher)
  } yield client

config.use {
  _.com.stey.sc.api.grpc.config.SteyScConfigService
    .ConfigKbKnowledgeUnset(projectId = "project", prompt = "prompt")
}
```

The host, port, and service arguments are compile-time constants. The macro calls `grpc.reflection.v1alpha.ServerReflection` (the reflection Akka gRPC serves) and stages unary RPCs. Streaming RPCs are skipped. The macro then runs two passes:

1. **Type pass.** Fold the package, service, rpc, and fields into a structural refinement. That refinement is `api.Client`, so a wrong field name fails compilation. Each service is also a type on `api`, named by the service: `api.SteySwitchReconlineService`. A method can take that type. The value is still `client.com.stey.switch.api.grpc.reconline.SteySwitchReconlineService`. Package segments stay on the value; a dotted type path would be read as a term selection.
2. **Term pass.** Build a `Selectable` record. `clientResource` supplies the channel and dispatcher once. Each rpc closes over the descriptor bytes and calls `Fs2ClientCall` with `DynamicMessage`, returning `IO`.

Unary RPCs stage every proto3 field: scalars, enums, nested messages, repeated fields, maps, `optional`, and oneofs. A proto3 `optional` value, and every message field, is `Option`; `None` leaves it unset. An enum field accepts its value names. Each value is also a member of the enum's full name, so `client.demo.Color.RED` is `"RED"`. A nested message is a named tuple, written `(city = "paris")`. A oneof case is built from the oneof name. On the way back, each oneof case is `Option`:

```scala
client.demo.Greeter
  .SayHello(who = client.demo.who.hello(name = "world"))
  .map(_.body.hello.map(_.name))
```

Reflection follows the descriptor files the server returns. A recursive message is skipped.

The `example` project holds the switch calls. They use `reflect` on `stey-switch.stey.svc.cluster.local:9000`. `sbt example/compile` loads that schema. `sbt "example/run"` runs the reconline project search.
