# jing-grpc

A copy of [jing](https://github.com/TomasMikula/jing).

`jing.grpc.client` reads one gRPC service through server reflection and stages it as a structural type. Calls go out as `DynamicMessage` through fs2-grpc. The schema is fixed when the macro expands.

`host`, `port`, and `service` are compile-time literals. `client` opens the channel. `use` yields one value: the RPC methods, plus the package tree that holds enum constants, ordinary oneof constructors, and sealed-oneof constructors.

`F` is any `Async`. The examples use `IO`. The type argument is written at the call because the host, port, and service do not determine it.

```scala
transparent inline def client[F[_]: Async](inline host: String, inline port: Int, inline service: String): Any
```

## Example

The `example` project calls two services over plaintext:

- `com.stey.im.api.grpc.connect.SteyImConnectService` on `stey-im.stey.svc.cluster.local:9000`
- `com.stey.switch.api.grpc.reconline.SteySwitchReconlineService` on `stey-switch.stey.svc.cluster.local:9000`

The full programs are `example/src/main/scala/example/im.scala`, `switch.scala`, and `Main.scala`.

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
def searchReconlineProjects(api: reconline.Service) = {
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
}
```

A response message is also a named tuple, so printing it shows the field values without the proto message name.

Hotel, project, rate-plan, and room-type ids in the example are generated at startup: one non-negative `Int` and three `UUID` strings.

## Streaming and sealed oneofs

Unary RPCs return `F`. A client-streaming RPC takes `Stream[F, Request]` and returns `F`. A server-streaming RPC returns `Stream[F, Response]`. A bidi RPC takes `Stream[F, Request]` and returns `Stream[F, Response]`. The streaming parameter is named from the request message, so `InStream` becomes `inStream`.

A message whose only member is `oneof sealed_value` or `sealed_value_optional`, and whose cases are distinct record messages, is staged as the union of those cases. Constructors and extractors sit on that message's proto full name and use the case message name, the same PascalCase names a Scala case class would use.

`sealed_value` includes `Empty` for the unset case. Match it as `OutStream.Empty()`. `sealed_value_optional` is optional and omits `Empty`.

The IM `connect` RPC is bidi: `stream InStream` to `stream OutStream`. Each stream message is a sealed oneof. Requests are passed as the case itself:

```scala
val connect = jing.grpc.client[IO](
  "stey-im.stey.svc.cluster.local",
  9000,
  "com.stey.im.api.grpc.connect.SteyImConnectService",
)

connect.use { api =>
  val in = api.com.stey.im.api.grpc.connect.instream.InStream
  val out = api.com.stey.im.api.grpc.connect.outstream.OutStream
  val enums = api.com.stey.im.api.grpc.enums

  val input: Stream[IO, in.Value] =
    Stream[IO, in.Value](
      in.Connect(
        accountId = u1.toString,
        portal = enums.Portal.PORTAL_APP,
        at = None,
      )
    )

  api
    .connect(input)
    .evalTap {
      case out.Connected(_) =>
        IO.println("connected")
      case out.ReceiveMessage(message) =>
        IO.println(message.messagePayload)
      case out.Disconnected(_) =>
        IO.println("disconnected")
      case out.Empty() =>
        IO.unit
    }
    .compile
    .drain
}
```

`in.Value` is the write union of the `InStream` cases. Combining distinct cases needs that ascription, because Scala 3 widens the least upper bound of the tagged cases. Hover on `in.Connect` shows `Constructor` of that case. A constructed case prints like a case class, as in `Connect(u1,PORTAL_APP,None)`. The extractor binds the case, so `message.messagePayload` is selectable.

`sbt example/compile` loads both schemas from the servers. `sbt "example/run"` runs the IM chat, then the project search. Both channels are plaintext.

## What the macro stages

Reflection uses `grpc.reflection.v1alpha.ServerReflection` and follows the descriptor files the server returns. Unary and streaming RPCs are staged. Recursive messages are skipped.

Each unary RPC returns `F`. Streaming responses are `Stream[F, Response]`. `client` binds the value to a channel and dispatcher it acquires itself. On release it requests an orderly shutdown, waits up to 30 seconds, then calls `shutdownNow` if the channel is still open.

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
| sealed `oneof sealed_value` message | the union of its cases, including `Empty` |

Named tuples use `Tuple1` through `Tuple22`. A message with more fields uses `*:`. An empty result is `F[EmptyTuple]`, so `.void` works. `pager.current` in this schema is 1-based.

Enum constants are members of the yielded value, at the enum's full name. `enums.Direction.ASC` has type `"ASC"`, and that literal fits the enum field. The same literal union is used for optional, repeated, map, and oneof enums.

A message whose only field is named `underlying` is staged as that field. `Code` and `Text` are `String`. `I18nText` is `List[(locale: String, content: String)]`. The protobuf payload is still the message. `Some` stays on an optional wrapper field, because an unset field and an empty wrapper differ.

A nested sealed message field reads as that union. An absent non-optional sealed field reads as `Empty`.

## Ordinary oneofs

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

`response.payload.user` is `Option[(id: String, name: String)]`. `response.payload.note` is `Option[String]`. The case that was not selected is `None`. Ordinary oneof constructors keep the proto case field name.

## Service type names

When the reflected file has one service, its type name is the service name: `client.SteySwitchReconlineService`. When two services share a simple name, the type name is the full name with the dots turned into `_`.
