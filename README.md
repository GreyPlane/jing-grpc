# Important

This project is a copy from [jing](https://github.com/TomasMikula/jing) and purely vibe coded.

# jing-grpc

`jing.grpc.client` reads one gRPC service through server reflection and stages it as a structural type. Calls go out as `DynamicMessage` through fs2-grpc. The schema is fixed when the macro expands.

`host`, `port`, and `service` are compile-time literals. `client` opens the channel. `use` yields one value: the RPC methods, plus the package tree that holds enum constants and oneof constructors.

`F` is any `Async`. The example uses `IO`. The type argument is written at the call because the host, port, and service do not determine it.

```scala
transparent inline def client[F[_]: Async](inline host: String, inline port: Int, inline service: String): Any
```

## Example

The `example` project calls `com.stey.switch.api.grpc.reconline.SteySwitchReconlineService` on `stey-switch.stey.svc.cluster.local:9000`. The full program is `example/src/main/scala/example/switch.scala` and `Main.scala`.

`client` needs literals. It builds the dispatcher and the plaintext channel. `use` yields one value, so an RPC is a method on it and the enums are members of that same value:

```scala
val reconline = jing.grpc.client[IO](
  "stey-switch.stey.svc.cluster.local",
  9000,
  "com.stey.switch.api.grpc.reconline.SteySwitchReconlineService",
)

reconline.use { api =>
  searchReconlineProjects(api)
}
```

`reconline` is a `ServiceClient`. `reconline.Service` is the yielded type, so a method can take it without naming the structural refinement. The same type is also `reconline.SteySwitchReconlineService`. `resource` is the underlying `Resource` when it needs to be composed.

A set call takes that service. `rateLevelCode` is an optional `Code`, and a message whose only field is `underlying` is staged as that field, so the argument is `Option[String]`:

```scala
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
```

Enum constants and oneof constructors are members of that same value, at their proto full name. A literal such as `"ASC"` also fits an enum field. Messages are named tuples. `None` leaves a field unset:

```scala
def searchReconlineProjects(api: reconline.Service): IO[List[String]] = {
  val enums = api.com.stey.common.sorter.grpc.Sorter.Order
  api
    .ReconlineProjectInfoSearch(
      filter = Some((projectId = Some(projectId), idHotel = None)),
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
```

Hotel, project, rate-plan, and room-type ids in the example are generated at startup: one non-negative `Int` and three `UUID` strings.

`sbt example/compile` loads the schema from the server. `sbt "example/run"` runs the project search. The channel is plaintext.

## What the macro stages

Reflection uses `grpc.reflection.v1alpha.ServerReflection` and follows the descriptor files the server returns. Unary RPCs are staged. Streaming RPCs and recursive messages are skipped.

Each RPC returns `F`. `client` binds the value to a channel and dispatcher it acquires itself. On release it requests an orderly shutdown, waits up to 30 seconds, then calls `shutdownNow` if the channel is still open.

The staged value is a `Selectable`, so the call site does not import `scala.reflect.Selectable.reflectiveSelectable`. A wrong member name fails compilation.

| Proto | Scala |
| --- | --- |
| scalar | the Scala type (`String`, `Int`, `Long`, `Boolean`, `Float`, `Double`, `Array[Byte]`) |
| proto3 `optional` scalar or enum | `Option[T]` |
| message field | `Option` of a named tuple |
| `repeated` | `List` |
| map | `Map` |
| enum | a union of the value-name string literals |
| empty message, including `google.protobuf.Empty` | `EmptyTuple` |

Named tuples use `Tuple1` through `Tuple22`. A message with more fields uses `*:`. An empty result is `F[EmptyTuple]`, so `.void` works. `pager.current` in this schema is 1-based.

Enum constants are members of the yielded value, at the enum's full name. `enums.Direction.ASC` has type `"ASC"`, and that literal fits the enum field. The same literal union is used for optional, repeated, map, and oneof enums.

A message whose only field is named `underlying` is staged as that field. `Code` and `Text` are `String`. `I18nText` is `List[(locale: String, content: String)]`. The wire value is still the message. `Some` stays on an optional wrapper field, because an unset field and an empty wrapper differ.

A request oneof is a constructor on the yielded value, under the package, named from the oneof. A message case takes that message's fields. A scalar case takes one argument named after the case. On a response, the oneof is a member and each case is `Option`.

```protobuf
message Update {
  oneof payload {
    User user = 1;
    string note = 2;
  }
}
message User {
  string id = 1;
  string name = 2;
}
```

```scala
api.Update(
  payload = api.com.example.payload.user(id = "1", name = "ada"),
)

api.Update(
  payload = api.com.example.payload.note(note = "hello"),
)

response.payload.user.map(_.name)
response.payload.note
```

`response.payload.user` is `Option[(id: String, name: String)]`. `response.payload.note` is `Option[String]`. The case that was not selected is `None`.

When the reflected file has one service, its type name is the service name: `client.SteySwitchReconlineService`. When two services share a simple name, the type name is the full name with the dots turned into `_`.
