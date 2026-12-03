# Important

This project is a copy from [jing](https://github.com/TomasMikula/jing) and purely vibe coded.

# jing-grpc

`jing.grpc.reflect` reads one gRPC service through server reflection and stages it as a structural type. Calls go out as `DynamicMessage` through fs2-grpc. The schema is fixed when the macro expands.

The public entry is one method. `host`, `port`, and `service` are compile-time literals:

```scala
transparent inline def reflect(inline host: String, inline port: Int, inline service: String): Any
```

## Example

The `example` project calls `com.stey.switch.api.grpc.reconline.SteySwitchReconlineService` on `stey-switch.stey.svc.cluster.local:9000`. The full program is `example/src/main/scala/example/switch.scala` and `Main.scala`.

`reflect` needs literals, so the host and port are written again beside the `host` and `port` vals used to open the channel:

```scala
val api = jing.grpc.reflect(
  "stey-switch.stey.svc.cluster.local",
  9000,
  "com.stey.switch.api.grpc.reconline.SteySwitchReconlineService",
)

val reconline: Resource[IO, api.Client] =
  for {
    dispatcher <- Dispatcher.parallel[IO]
    channel <- ManagedChannelBuilder.forAddress(host, port).usePlaintext().resource[IO]
    client <- api.clientResource(channel, dispatcher)
  } yield client
```

`api` is a `SchemaClient`. `api.Client` is the bound root: packages, the service, enum constants, and oneof constructors. `api.SteySwitchReconlineService` is the service type, so a method can take the service directly. The value is the member on that root. `Main` opens the resource once and passes both:

```scala
reconline.use { root =>
  val service = root.com.stey.switch.api.grpc.reconline.SteySwitchReconlineService
  searchReconlineProjects(root, service)
}
```

A set call takes only the service. `rateLevelCode` is an optional `Code`, and a message whose only field is `underlying` is staged as that field, so the argument is `Option[String]`:

```scala
def configReconlineRatePlan(service: api.SteySwitchReconlineService): IO[Unit] =
  service
    .ReconlineRatePlanInfoSet(
      projectId = projectId,
      ratePlanId = ratePlanId,
      rateLevelCode = Some("BAR"),
      guarantee = None,
      cancel = None,
    )
    .void
```

Search keeps the root because the sorter enums live there. Messages are named tuples. `None` leaves a field unset:

```scala
def searchReconlineProjects(
    root: api.Client,
    service: api.SteySwitchReconlineService,
): IO[List[String]] = {
  val enums = root.com.stey.common.sorter.grpc.Sorter.Order
  service
    .ReconlineProjectInfoSearch(
      filter = Some((projectId = Some(projectId), idHotel = None)),
      pager = Some((size = 20, current = 1)),
      sorter = Some(
        (
          orders = List(
            (
              direction = enums.Direction.ASC,
              property = root.com.stey.switch.api.grpc.reconline.ReconlineProjectInfoSearchRequest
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
```

Hotel, project, rate-plan, and room-type ids in the example are generated at startup: one non-negative `Int` and three `UUID` strings.

`sbt example/compile` loads the schema from the server. `sbt "example/run"` runs the project search. The channel is plaintext.

## What the macro stages

Reflection uses `grpc.reflection.v1alpha.ServerReflection` and follows the descriptor files the server returns. Unary RPCs are staged. Streaming RPCs and recursive messages are skipped.

Each RPC returns `IO`. `clientResource` binds the root to the channel and dispatcher once. The fs2 `resource` on `ManagedChannelBuilder` owns channel shutdown.

The staged root is a `Selectable`, so the call site does not import `scala.reflect.Selectable.reflectiveSelectable`. A wrong member name fails compilation.

| Proto | Scala |
| --- | --- |
| scalar | the Scala type (`String`, `Int`, `Long`, `Boolean`, `Float`, `Double`, `Array[Byte]`) |
| proto3 `optional` scalar or enum | `Option[T]` |
| message field | `Option` of a named tuple |
| `repeated` | `List` |
| map | `Map` |
| enum | a union of the value-name string literals |
| empty message, including `google.protobuf.Empty` | `EmptyTuple` |

Named tuples use `Tuple1` through `Tuple22`. A message with more fields uses `*:`. An empty result is `IO[EmptyTuple]`, so `.void` works. `pager.current` in this schema is 1-based.

Enum constants are members of the bound root, at the enum's full name. `enums.Direction.ASC` has type `"ASC"`, and that literal fits the enum field. The same literal union is used for optional, repeated, map, and oneof enums.

A message whose only field is named `underlying` is staged as that field. `Code` and `Text` are `String`. `I18nText` is `List[(locale: String, content: String)]`. The wire value is still the message. `Some` stays on an optional wrapper field, because an unset field and an empty wrapper differ.

A request oneof case is a constructor on the bound root, named from the oneof. A message case takes the case fields. A scalar case takes one argument named after the case. On a response, the oneof is a member and each case is `Option`.

When the reflected file has one service, its type name is the service name: `api.SteySwitchReconlineService`. When two services share a simple name, the type name is the full name with the dots turned into `_`.
