package jing.grpc.staging

import cats.effect.{Async, Resource}
import cats.effect.std.Dispatcher
import com.google.protobuf.Descriptors.FileDescriptor
import com.google.protobuf.DynamicMessage
import fs2.Stream
import io.grpc.{Channel, ManagedChannel, ManagedChannelBuilder}
import jing.grpc.ServiceClient
import java.util.concurrent.TimeUnit
import jing.grpc.call.DynamicCall
import jing.grpc.codec.{DescriptorCodec, Hex}
import jing.grpc.dispatch.{
  Case,
  Constructor,
  Dispatch,
  Empty,
  Record,
  ProtoValue
}
import jing.grpc.schema.*
import scala.quoted.*

/** Type pass then term pass.
  *
  * Scalars, enums, nested messages, repeated fields, maps, optional fields, and
  * oneofs become a structural refinement. A message is a named tuple, so a
  * nested message is written `(city = "paris")`. A oneof case is built from the
  * oneof name. An enum value is a member of the enum's full name, and an enum
  * field accepts only those value names. On the way back, each oneof case is an
  * `Option`. A message whose only member is `oneof sealed_value` is the union
  * of its cases. Constructors and extractors sit on that message's full name.
  */
private[grpc] object Stage {
  // A class file string constant is at most 65535 bytes. The descriptor hex is split
  // below that and joined again when the client opens.
  private val DescriptorChunk = 48000

  // `usePlaintext` returns the builder's self type, which does not satisfy the
  // fs2-grpc `ManagedChannelBuilder` extension. Shutdown matches that extension:
  // orderly, then 30 seconds, then `shutdownNow`.
  private def plaintext[F[_]: Async](
      host: String,
      port: Int
  ): Resource[F, ManagedChannel] = {
    val F = Async[F]
    Resource.make(
      F.delay(
        ManagedChannelBuilder.forAddress(host, port).usePlaintext().build()
      )
    ) { channel =>
      F.productR(F.delay(channel.shutdown()))(
        F.flatMap(
          F.interruptible(channel.awaitTermination(30, TimeUnit.SECONDS))
        ) { terminated =>
          if terminated then F.unit else F.void(F.delay(channel.shutdownNow()))
        }
      )
    }
  }

  def stagedClient[F[_]: Type](
      schema: Schema,
      host: Expr[String],
      port: Expr[Int],
      async: Expr[Async[F]]
  )(using Quotes): Expr[Any] =
    expand[F](schema, host, port, async)

  private def expand[F[_]: Type](
      schema: Schema,
      host: Expr[String],
      port: Expr[Int],
      async: Expr[Async[F]]
  )(using Quotes): Expr[Any] = {
    import quotes.reflect.*

    def effect(result: TypeRepr): TypeRepr =
      TypeRepr.of[F[Any]] match {
        case AppliedType(constructor, _) => constructor.appliedTo(result)
        case other                       => report.errorAndAbort(other.show)
      }

    def streamOf(elem: TypeRepr): TypeRepr =
      TypeRepr.of[Stream[F, Any]] match {
        case AppliedType(constructor, List(effectType, _)) =>
          constructor.appliedTo(List(effectType, elem))
        case other => report.errorAndAbort(other.show)
      }

    final class Staged(val tpe: TypeRepr, val record: Expr[Record])
    final class StagedMethod(
        val name: String,
        val tpe: TypeRepr,
        val body: Expr[Seq[Any] => Any]
    )

    val keywords: Set[String] = Set(
      "abstract",
      "as",
      "case",
      "catch",
      "class",
      "def",
      "derives",
      "do",
      "else",
      "end",
      "enum",
      "export",
      "extends",
      "false",
      "final",
      "finally",
      "for",
      "given",
      "if",
      "implicit",
      "import",
      "inline",
      "lazy",
      "match",
      "new",
      "null",
      "object",
      "override",
      "package",
      "private",
      "protected",
      "return",
      "sealed",
      "super",
      "then",
      "this",
      "throw",
      "trait",
      "transparent",
      "true",
      "try",
      "type",
      "using",
      "val",
      "var",
      "while",
      "with",
      "yield"
    )

    def scalaIdent(name: String): Boolean = {
      val head = name.headOption
      head.exists(ch => ch == '_' || ch.isLetter) &&
      name.forall(ch => ch == '_' || ch.isLetterOrDigit) &&
      !keywords.contains(name)
    }

    def camelName(name: String): String =
      if name.isEmpty then "request" else name.head.toLower.toString + name.tail

    def streamParam(rpc: Rpc): String = {
      val name = camelName(rpc.input.name)
      if scalaIdent(name) then name else "request"
    }

    def writeMessage(message: Message): TypeRepr =
      SealedOneof.from(message.members) match {
        case Some(sealedOneof) => writeSealed(sealedOneof)
        case None              =>
          underlying(message.members) match {
            case Some(field) => writeType(field.shape, field.optional)
            case None        => writeRecord(message.members)
          }
      }

    def readMessage(message: Message): TypeRepr =
      SealedOneof.from(message.members) match {
        case Some(sealedOneof) => readSealed(sealedOneof)
        case None              =>
          underlying(message.members) match {
            case Some(field) => readType(field.shape, field.optional)
            case None        => readRecord(message.members)
          }
      }

    def stageRpc(
        service: Service,
        rpc: Rpc,
        channel: Expr[Channel],
        dispatcher: Expr[Dispatcher[F]],
        descriptors: Expr[List[FileDescriptor]]
    ): StagedMethod = {
      val responseTpe = readMessage(rpc.output)
      val requestTpe = writeMessage(rpc.input)
      val unaryInputNames =
        if SealedOneof.from(rpc.input.members).isDefined then
          List(streamParam(rpc))
        else paramNames(rpc.input.members)
      val unaryInputTypes =
        if SealedOneof.from(rpc.input.members).isDefined then List(requestTpe)
        else paramTypes(rpc.input.members)
      val unaryOutput =
        if SealedOneof.from(rpc.output.members).isDefined then responseTpe
        else readRecord(rpc.output.members)
      val methodType = (rpc.clientStreaming, rpc.serverStreaming) match {
        case (false, false) =>
          MethodType(unaryInputNames)(
            _ => unaryInputTypes,
            _ => effect(unaryOutput)
          )
        case (true, false) =>
          MethodType(List(streamParam(rpc)))(
            _ => List(streamOf(requestTpe)),
            _ => effect(unaryOutput)
          )
        case (false, true) =>
          MethodType(unaryInputNames)(
            _ => unaryInputTypes,
            _ => streamOf(responseTpe)
          )
        case (true, true) =>
          MethodType(List(streamParam(rpc)))(
            _ => List(streamOf(requestTpe)),
            _ => streamOf(responseTpe)
          )
      }
      val body = (rpc.clientStreaming, rpc.serverStreaming) match {
        case (false, false) =>
          unaryOutput.asType match {
            case '[response] =>
              '{ (args: Seq[Any]) =>
                ${
                  call[response](
                    service,
                    rpc,
                    '{ args },
                    channel,
                    dispatcher,
                    descriptors
                  )
                }
              }
          }
        case (true, false) =>
          unaryOutput.asType match {
            case '[response] =>
              '{ (args: Seq[Any]) =>
                ${
                  callClient[response](
                    service,
                    rpc,
                    '{ args },
                    channel,
                    dispatcher,
                    descriptors
                  )
                }
              }
          }
        case (false, true) =>
          responseTpe.asType match {
            case '[response] =>
              '{ (args: Seq[Any]) =>
                ${
                  callServer[response](
                    service,
                    rpc,
                    '{ args },
                    channel,
                    dispatcher,
                    descriptors
                  )
                }
              }
          }
        case (true, true) =>
          responseTpe.asType match {
            case '[response] =>
              '{ (args: Seq[Any]) =>
                ${
                  callBidi[response](
                    service,
                    rpc,
                    '{ args },
                    channel,
                    dispatcher,
                    descriptors
                  )
                }
              }
          }
      }
      new StagedMethod(rpc.name, methodType, body)
    }

    def call[Response: Type](
        service: Service,
        rpc: Rpc,
        args: Expr[Seq[Any]],
        channel: Expr[Channel],
        dispatcher: Expr[Dispatcher[F]],
        descriptors: Expr[List[FileDescriptor]]
    ): Expr[F[Response]] = {
      '{
        given Async[F] = $async
        Async[F].map(
          DynamicCall
            .invoke[F](
              $descriptors,
              ${ Expr(service.fullName) },
              ${ Expr(rpc.name) },
              ${ wireCall(args, rpc.input.members) }
            )(
              $channel,
              $dispatcher
            )
        ) { (message: DynamicMessage) =>
          ${
            if SealedOneof.from(rpc.output.members).isDefined then
              readResponse[Response]('{ message }, rpc.output)
            else readMembers[Response]('{ message }, rpc.output.members)
          }
        }
      }
    }

    def callClient[Response: Type](
        service: Service,
        rpc: Rpc,
        args: Expr[Seq[Any]],
        channel: Expr[Channel],
        dispatcher: Expr[Dispatcher[F]],
        descriptors: Expr[List[FileDescriptor]]
    ): Expr[F[Response]] = {
      val requests = '{ $args(${ Expr(0) }).asInstanceOf[Stream[F, Any]] }
      '{
        given Async[F] = $async
        Async[F].map(
          DynamicCall
            .invokeClient[F](
              $descriptors,
              ${ Expr(service.fullName) },
              ${ Expr(rpc.name) },
              $requests.map(item => ${ wireMessage(rpc.input.members, 'item) })
            )(
              $channel,
              $dispatcher
            )
        ) { (message: DynamicMessage) =>
          ${
            if SealedOneof.from(rpc.output.members).isDefined then
              readResponse[Response]('{ message }, rpc.output)
            else readMembers[Response]('{ message }, rpc.output.members)
          }
        }
      }
    }

    def callServer[Response: Type](
        service: Service,
        rpc: Rpc,
        args: Expr[Seq[Any]],
        channel: Expr[Channel],
        dispatcher: Expr[Dispatcher[F]],
        descriptors: Expr[List[FileDescriptor]]
    ): Expr[Stream[F, Response]] = {
      '{
        given Async[F] = $async
        DynamicCall
          .invokeServer[F](
            $descriptors,
            ${ Expr(service.fullName) },
            ${ Expr(rpc.name) },
            ${ wireCall(args, rpc.input.members) }
          )(
            $channel,
            $dispatcher
          )
          .map { (message: DynamicMessage) =>
            ${ readResponse[Response]('{ message }, rpc.output) }
          }
      }
    }

    def callBidi[Response: Type](
        service: Service,
        rpc: Rpc,
        args: Expr[Seq[Any]],
        channel: Expr[Channel],
        dispatcher: Expr[Dispatcher[F]],
        descriptors: Expr[List[FileDescriptor]]
    ): Expr[Stream[F, Response]] = {
      val requests = '{ $args(${ Expr(0) }).asInstanceOf[Stream[F, Any]] }
      '{
        given Async[F] = $async
        DynamicCall
          .invokeBidi[F](
            $descriptors,
            ${ Expr(service.fullName) },
            ${ Expr(rpc.name) },
            $requests.map(item => ${ wireMessage(rpc.input.members, 'item) })
          )(
            $channel,
            $dispatcher
          )
          .map { (message: DynamicMessage) =>
            ${ readResponse[Response]('{ message }, rpc.output) }
          }
      }
    }

    def wireCall(
        args: Expr[Seq[Any]],
        members: List[Member]
    ): Expr[List[(String, ProtoValue)]] =
      if SealedOneof.from(members).isDefined then
        wireMessage(members, at(args, 0))
      else wireEntries(args, members)

    def wireMessage(
        members: List[Member],
        value: Expr[Any]
    ): Expr[List[(String, ProtoValue)]] =
      SealedOneof.from(members) match {
        case Some(_) => wireSealed(value)
        case None    =>
          underlying(members) match {
            case Some(field) =>
              '{ ${ packedMember(Member.Value(field), value) }.toList }
            case None => wireFromTuple(value, members)
          }
      }

    def wireSealed(value: Expr[Any]): Expr[List[(String, ProtoValue)]] =
      '{
        $value match {
          case Empty             => List.empty[(String, ProtoValue)]
          case selected: Case[?] =>
            List((selected.jingGrpcCase, selected.jingGrpcValue))
          case other =>
            throw new IllegalArgumentException(
              s"jing.grpc: expected a sealed oneof case, found $other"
            )
        }
      }

    def readResponse[A: Type](
        message: Expr[DynamicMessage],
        output: Message
    ): Expr[A] =
      SealedOneof.from(output.members) match {
        case Some(_) =>
          '{ ${ readRecordValue(message, output.members) }.asInstanceOf[A] }
        case None =>
          underlying(output.members) match {
            case Some(field) =>
              '{ ${ readField(message, field) }.asInstanceOf[A] }
            case None => readMembers[A](message, output.members)
          }
      }

    def wireEntries(
        args: Expr[Seq[Any]],
        members: List[Member]
    ): Expr[List[(String, ProtoValue)]] = {
      val entries = members.zipWithIndex.map { (member, index) =>
        packedMember(member, at(args, index))
      }
      if entries.isEmpty then '{ List.empty[(String, ProtoValue)] }
      else '{ List(${ Varargs(entries) }*).flatten }
    }

    def underlying(members: List[Member]): Option[Field] = members match {
      case List(Member.Value(field)) if field.name == "underlying" =>
        Some(field)
      case _ => None
    }

    def packOptional(
        shape: Shape,
        optional: Boolean,
        value: Expr[Any]
    ): Expr[Option[ProtoValue]] =
      SealedOneof.from(shape) match {
        case Some(sealedOneof) if !sealedOneof.optional =>
          '{ if $value == Empty then None else Some(${ pack(shape, value) }) }
        case _ =>
          if !optional then '{ Some(${ pack(shape, value) }) }
          else
            '{
              $value
                .asInstanceOf[Option[Any]]
                .map(inner => ${ pack(shape, 'inner) })
            }
      }

    def pack(shape: Shape, value: Expr[Any]): Expr[ProtoValue] = shape match {
      case Shape.Scalar(scalar) => packScalar(scalar, value)
      case Shape.EnumType(_, _) =>
        '{ ProtoValue.EnumName(DynamicCall.asString($value)) }
      case Shape.Record(_, members) =>
        SealedOneof.from(members) match {
          case Some(_) => '{ ProtoValue.Msg(${ wireSealed(value) }) }
          case None    =>
            underlying(members) match {
              case Some(field) =>
                '{
                  ProtoValue.Msg(${
                    packedMember(Member.Value(field), value)
                  }.toList)
                }
              case None =>
                '{ ProtoValue.Msg(${ wireFromTuple(value, members) }) }
            }
        }
      case Shape.Repeated(element) =>
        '{
          ProtoValue.Repeated(
            $value
              .asInstanceOf[List[Any]]
              .map(item => ${ pack(element, 'item) })
          )
        }
      case Shape.Dict(keyScalar, itemShape) =>
        '{
          ProtoValue.Pairs(
            $value.asInstanceOf[Map[Any, Any]].toList.map { pair =>
              val key = pair._1
              val item = pair._2
              (
                ${ pack(Shape.Scalar(keyScalar), 'key) },
                ${ pack(itemShape, 'item) }
              )
            }
          )
        }
    }

    def packScalar(scalar: Scalar, value: Expr[Any]): Expr[ProtoValue] =
      scalar match {
        case Scalar.Str  => '{ ProtoValue.Str(DynamicCall.asString($value)) }
        case Scalar.Bool => '{ ProtoValue.Bool(DynamicCall.asBool($value)) }
        case Scalar.I32 | Scalar.U32 | Scalar.S32 | Scalar.Fixed32 |
            Scalar.Sfixed32 =>
          '{ ProtoValue.I32(DynamicCall.asInt($value)) }
        case Scalar.I64 | Scalar.U64 | Scalar.S64 | Scalar.Fixed64 |
            Scalar.Sfixed64 =>
          '{ ProtoValue.I64(DynamicCall.asLong($value)) }
        case Scalar.F32   => '{ ProtoValue.F32(DynamicCall.asFloat($value)) }
        case Scalar.F64   => '{ ProtoValue.F64(DynamicCall.asDouble($value)) }
        case Scalar.Bytes => '{ ProtoValue.Bytes(DynamicCall.asBytes($value)) }
      }

    def readMembers[A: Type](
        message: Expr[DynamicMessage],
        members: List[Member]
    ): Expr[A] = {
      val elems = members.map {
        case Member.Value(field)     => readField(message, field)
        case Member.Choice(_, cases) => readChoice(message, cases)
      }
      tupleValue[A](elems)
    }

    def tupleValue[A: Type](elems: List[Expr[Any]]): Expr[A] = {
      val tuple = elems.foldRight[Expr[Tuple]]('{ EmptyTuple }) { (elem, acc) =>
        '{ $acc.*:($elem) }
      }
      '{ $tuple.asInstanceOf[A] }
    }

    def wireFromTuple(
        value: Expr[Any],
        members: List[Member]
    ): Expr[List[(String, ProtoValue)]] = {
      val entries = members.zipWithIndex.map { (member, index) =>
        val elem = '{
          $value.asInstanceOf[Tuple].productElement(${ Expr(index) })
        }
        packedMember(member, elem)
      }
      if entries.isEmpty then '{ List.empty[(String, ProtoValue)] }
      else '{ List(${ Varargs(entries) }*).flatten }
    }

    def packedMember(
        member: Member,
        value: Expr[Any]
    ): Expr[Option[(String, ProtoValue)]] = member match {
      case Member.Value(field) =>
        '{
          ${ packOptional(field.shape, field.optional, value) }.map(packed =>
            (${ Expr(field.name) }, packed)
          )
        }
      case Member.Choice(_, _) =>
        '{
          val selected = $value.asInstanceOf[Case[String]]
          Some((selected.jingGrpcCase, selected.jingGrpcValue))
        }
    }

    def readField(message: Expr[DynamicMessage], field: Field): Expr[Any] = {
      val name = Expr(field.name)
      val value = readShape(message, field.shape, name)
      SealedOneof.from(field.shape) match {
        case Some(sealedOneof) if !sealedOneof.optional =>
          '{ if DynamicCall.hasField($message, $name) then $value else Empty }
        case _ =>
          if field.optional then
            '{
              if DynamicCall.hasField($message, $name) then Some($value)
              else None
            }
          else value
      }
    }

    def readShape(
        message: Expr[DynamicMessage],
        shape: Shape,
        name: Expr[String]
    ): Expr[Any] = shape match {
      case Shape.Scalar(scalar) => readScalar(message, scalar, name)
      case Shape.EnumType(_, _) => '{ DynamicCall.readEnum($message, $name) }
      case Shape.Record(_, members) =>
        readRecordValue('{ DynamicCall.readMessage($message, $name) }, members)
      case Shape.Repeated(element) =>
        '{
          DynamicCall
            .readRepeated($message, $name)
            .map(item => ${ decode(element, 'item) })
        }
      case Shape.Dict(keyScalar, itemShape) =>
        '{
          DynamicCall
            .readPairs($message, $name)
            .map { pair =>
              val key = pair._1
              val item = pair._2
              (
                ${ decode(Shape.Scalar(keyScalar), 'key) },
                ${ decode(itemShape, 'item) }
              )
            }
            .toMap
        }
    }

    def decode(shape: Shape, value: Expr[Any]): Expr[Any] = shape match {
      case Shape.Scalar(scalar)     => decodeScalar(scalar, value)
      case Shape.EnumType(_, _)     => '{ DynamicCall.asEnum($value) }
      case Shape.Record(_, members) =>
        readRecordValue('{ DynamicCall.asMessage($value) }, members)
      case Shape.Repeated(element) =>
        '{ DynamicCall.asList($value).map(item => ${ decode(element, 'item) }) }
      case Shape.Dict(_, _) =>
        report.errorAndAbort("a map cannot contain a map")
    }

    def readChoice(
        message: Expr[DynamicMessage],
        cases: List[OneOfCase]
    ): Expr[Any] = {
      val entries = cases.map { choice =>
        val name = Expr(choice.name)
        val value = choice.shape match {
          case Shape.Record(_, members) =>
            readRecordValue(
              '{ DynamicCall.readMessage($message, $name) },
              members
            )
          case other => readShape(message, other, name)
        }
        '{
          (
            $name,
            if DynamicCall.hasField($message, $name) then Some($value) else None
          )
        }
      }
      readChoiceType(cases).asType match {
        case '[choice] =>
          '{
            new Record(
              scala.collection.immutable.ListMap[String, Any](
                ${ Varargs(entries) }*
              )
            )
              .asInstanceOf[choice]
          }
      }
    }

    def readRecordValue(
        message: Expr[DynamicMessage],
        members: List[Member]
    ): Expr[Any] =
      SealedOneof.from(members) match {
        case Some(sealedOneof) => readSealedValue(message, sealedOneof)
        case None              =>
          underlying(members) match {
            case Some(field) => readField(message, field)
            case None        =>
              readRecord(members).asType match {
                case '[record] => readMembers[record](message, members)
              }
          }
      }

    def readSealedValue(
        message: Expr[DynamicMessage],
        sealedOneof: SealedOneof
    ): Expr[Any] = {
      val missing: Expr[Any] =
        if sealedOneof.optional then
          '{
            throw new IllegalArgumentException(
              "jing.grpc: sealed oneof is unset"
            )
          }
        else '{ Empty }
      sealedOneof.cases.foldRight(missing) { (choice, otherwise) =>
        val name = Expr(choice.name)
        '{
          if DynamicCall.hasField($message, $name) then
            ${ readSealedCase(message, choice) }
          else $otherwise
        }
      }
    }

    def readSealedCase(
        message: Expr[DynamicMessage],
        choice: OneOfCase
    ): Expr[Any] = choice.shape match {
      case Shape.Record(_, members) if underlying(members).isDefined =>
        val field = underlying(members).get
        val nested = '{
          DynamicCall.readMessage($message, ${ Expr(choice.name) })
        }
        val value = readField(nested, field)
        '{
          new Case(
            ${ Expr(choice.name) },
            scala.collection.immutable.ListMap(
              ${ Expr(choice.name) } -> $value
            ),
            ${ pack(choice.shape, value) },
            ${ Expr(sealedCaseName(choice)) }
          )
        }
      case Shape.Record(_, members) =>
        val nested = '{
          DynamicCall.readMessage($message, ${ Expr(choice.name) })
        }
        val elems = members.map {
          case Member.Value(field)     => readField(nested, field)
          case Member.Choice(_, cases) => readChoice(nested, cases)
        }
        val tuple = tupleAny(elems)
        '{
          new Case(
            ${ Expr(choice.name) },
            ${ valueMapFromTuple(tuple, members) },
            ProtoValue.Msg(${ wireFromTuple(tuple, members) }),
            ${ Expr(sealedCaseName(choice)) }
          )
        }
      case other =>
        report.errorAndAbort(
          s"sealed oneof case `${choice.name}` is not a message"
        )
    }

    def valueMapFromTuple(
        value: Expr[Any],
        members: List[Member]
    ): Expr[Map[String, Any]] = {
      val entries = members.zipWithIndex.map { (member, index) =>
        '{
          (
            ${ Expr(memberName(member)) },
            $value.asInstanceOf[Tuple].productElement(${ Expr(index) })
          )
        }
      }
      if entries.isEmpty then
        '{ scala.collection.immutable.ListMap.empty[String, Any] }
      else
        '{
          scala.collection.immutable.ListMap[String, Any](
            ${ Varargs(entries) }*
          )
        }
    }

    def tupleAny(elems: List[Expr[Any]]): Expr[Any] = {
      val tuple = elems.foldRight[Expr[Tuple]]('{ EmptyTuple }) { (elem, acc) =>
        '{ $acc.*:($elem) }
      }
      tuple
    }

    def readScalar(
        message: Expr[DynamicMessage],
        scalar: Scalar,
        name: Expr[String]
    ): Expr[Any] = scalar match {
      case Scalar.Str  => '{ DynamicCall.readString($message, $name) }
      case Scalar.Bool => '{ DynamicCall.readBool($message, $name) }
      case Scalar.I32 | Scalar.U32 | Scalar.S32 | Scalar.Fixed32 |
          Scalar.Sfixed32 =>
        '{ DynamicCall.readInt($message, $name) }
      case Scalar.I64 | Scalar.U64 | Scalar.S64 | Scalar.Fixed64 |
          Scalar.Sfixed64 =>
        '{ DynamicCall.readLong($message, $name) }
      case Scalar.F32   => '{ DynamicCall.readFloat($message, $name) }
      case Scalar.F64   => '{ DynamicCall.readDouble($message, $name) }
      case Scalar.Bytes => '{ DynamicCall.readBytes($message, $name) }
    }

    def decodeScalar(scalar: Scalar, value: Expr[Any]): Expr[Any] =
      scalar match {
        case Scalar.Str  => '{ DynamicCall.asString($value) }
        case Scalar.Bool => '{ DynamicCall.asBool($value) }
        case Scalar.I32 | Scalar.U32 | Scalar.S32 | Scalar.Fixed32 |
            Scalar.Sfixed32 =>
          '{ DynamicCall.asInt($value) }
        case Scalar.I64 | Scalar.U64 | Scalar.S64 | Scalar.Fixed64 |
            Scalar.Sfixed64 =>
          '{ DynamicCall.asLong($value) }
        case Scalar.F32   => '{ DynamicCall.asFloat($value) }
        case Scalar.F64   => '{ DynamicCall.asDouble($value) }
        case Scalar.Bytes => '{ DynamicCall.asBytes($value) }
      }

    def choiceConstructors(): List[(String, Staged)] = {
      val sites = scala.collection.mutable.ListBuffer
        .empty[(String, String, List[OneOfCase])]
      def walk(owner: String, shape: Shape): Unit = shape match {
        case Shape.Record(fullName, members) =>
          val ownerName = scalaMessageName(fullName)
          if SealedOneof.from(members).isDefined then
            members.foreach {
              case Member.Choice(_, cases) =>
                cases.foreach(choice => walk(ownerName, choice.shape))
              case Member.Value(field) => walk(ownerName, field.shape)
            }
          else
            members.foreach {
              case Member.Value(field)        => walk(ownerName, field.shape)
              case Member.Choice(name, cases) =>
                sites += ((ownerName, name, cases))
                cases.foreach(choice => walk(ownerName, choice.shape))
            }
        case Shape.Repeated(element) => walk(owner, element)
        case Shape.Dict(_, value)    => walk(owner, value)
        case _                       => ()
      }
      schema.services.flatMap(_.rpcs).foreach { rpc =>
        if SealedOneof.from(rpc.input.members).isEmpty then
          rpc.input.members.foreach {
            case Member.Value(field)        => walk(rpc.input.name, field.shape)
            case Member.Choice(name, cases) =>
              sites += ((rpc.input.name, name, cases))
              cases.foreach(choice => walk(rpc.input.name, choice.shape))
          }
        else
          rpc.input.members.foreach {
            case Member.Choice(_, cases) =>
              cases.foreach(choice => walk(rpc.input.name, choice.shape))
            case Member.Value(field) => walk(rpc.input.name, field.shape)
          }
      }
      val grouped = sites.toList.groupBy(_._2)
      grouped.toList.sortBy(_._1).flatMap { (name, group) =>
        val shapes = group.map { case (_, _, cases) =>
          shapeKey(cases)
        }.distinct
        if shapes.length == 1 then List(name -> stageChoice(group.head._3))
        else
          group
            .map { case (owner, _, cases) =>
              s"${owner}_$name" -> stageChoice(cases)
            }
            .distinctBy(_._1)
      }
    }

    def stageChoice(cases: List[OneOfCase]): Staged =
      named("oneof", cases.map(stageCase))

    def sealedConstructors(): List[(String, Staged)] = {
      val found =
        scala.collection.mutable.LinkedHashMap.empty[String, SealedOneof]
      def walk(fullName: String, members: List[Member]): Unit = {
        SealedOneof.from(members).foreach { sealedOneof =>
          found.update(fullName, sealedOneof)
          sealedOneof.cases.foreach(choice => walkShape(choice.shape))
        }
        if SealedOneof.from(members).isEmpty then
          members.foreach {
            case Member.Value(field)     => walkShape(field.shape)
            case Member.Choice(_, cases) =>
              cases.foreach(choice => walkShape(choice.shape))
          }
      }
      def walkShape(shape: Shape): Unit = shape match {
        case Shape.Record(fullName, members) => walk(fullName, members)
        case Shape.Repeated(element)         => walkShape(element)
        case Shape.Dict(_, value)            => walkShape(value)
        case _                               => ()
      }
      schema.services.foreach { service =>
        service.rpcs.foreach { rpc =>
          walk(rpc.input.fullName, rpc.input.members)
          walk(rpc.output.fullName, rpc.output.members)
        }
      }
      found.toList.map { (fullName, sealedOneof) =>
        fullName -> stageSealed(sealedOneof)
      }
    }

    def stageSealed(sealedOneof: SealedOneof): Staged = {
      sealedOneof.cases.foreach { choice =>
        val name = sealedCaseName(choice)
        if choice.name == "Empty" || name == "Empty" then
          report.errorAndAbort(
            "sealed oneof case `Empty` collides with the unset case"
          )
      }
      val ctors = sealedOneof.cases.map(stageSealedCase)
      val members =
        if sealedOneof.optional then ctors
        else ctors :+ (("Empty", TypeRepr.of[Empty.type], '{ Empty }))
      val staged = namedValues("sealed oneof", members)
      val union = writeSealed(sealedOneof)
      new Staged(
        Refinement(staged.tpe, "Value", TypeBounds(union, union)),
        staged.record
      )
    }

    def stageSealedCase(choice: OneOfCase): (String, TypeRepr, Expr[Any]) = {
      val names = choice.shape match {
        case Shape.Record(_, members) =>
          underlying(members) match {
            case Some(_) => List(choice.name)
            case None    => paramNames(members)
          }
        case _ => List(choice.name)
      }
      val result = caseType(choice, sealedCaseName(choice))
      val tpe = TypeRepr.of[Constructor[Any]] match {
        case AppliedType(tycon, _) => tycon.appliedTo(List(result))
        case other                 => report.errorAndAbort(other.show)
      }
      val body = '{
        new Constructor[Any](
          ${ Expr(names) },
          (args: Seq[Any]) =>
            ${ buildCase[Any](choice, '{ args }, sealedCaseName(choice)) },
          (value: Any) => ${ extractCase(choice, '{ value }) }
        )
      }
      (sealedCaseName(choice), tpe, body)
    }

    def extractCase(choice: OneOfCase, value: Expr[Any]): Expr[Option[Any]] =
      '{
        $value match {
          case selected: Case[?] if selected.jingGrpcCase == ${
                Expr(choice.name)
              } =>
            Some(selected)
          case _ => None
        }
      }

    def namedValues(
        kind: String,
        members: List[(String, TypeRepr, Expr[Any])]
    ): Staged = {
      val taken = scala.collection.mutable.Set.empty[String]
      members.foreach { (name, _, _) =>
        if !taken.add(name) then
          report.errorAndAbort(s"duplicate $kind member `$name`")
      }
      val tpe = members.foldLeft(TypeRepr.of[Dispatch]) { (acc, member) =>
        Refinement(acc, member._1, member._2)
      }
      val entries = members.map { (name, _, value) =>
        '{ (${ Expr(name) }, $value: Any) }
      }
      new Staged(tpe, record(entries))
    }

    def stageCase(choice: OneOfCase): StagedMethod = {
      val (names, types) = choice.shape match {
        case Shape.Record(_, members) =>
          underlying(members) match {
            case Some(field) =>
              (List(choice.name), List(writeType(field.shape, field.optional)))
            case None => (paramNames(members), paramTypes(members))
          }
        case other => (List(choice.name), List(writeType(other, false)))
      }
      val result = caseType(choice)
      val methodType = MethodType(names)(_ => types, _ => result)
      val body = result.asType match {
        case '[selected] =>
          '{ (args: Seq[Any]) =>
            ${ buildCase[selected](choice, '{ args }, choice.name) }
          }
      }
      new StagedMethod(choice.name, methodType, body)
    }

    def buildCase[A: Type](
        choice: OneOfCase,
        args: Expr[Seq[Any]],
        caseName: String
    ): Expr[A] =
      choice.shape match {
        case Shape.Record(_, members) if underlying(members).isDefined =>
          val value = at(args, 0)
          '{
            new Case(
              ${ Expr(choice.name) },
              scala.collection.immutable.ListMap(
                ${ Expr(choice.name) } -> $value
              ),
              ${ pack(choice.shape, value) },
              ${ Expr(caseName) }
            )
              .asInstanceOf[A]
          }
        case Shape.Record(_, members) =>
          '{
            new Case(
              ${ Expr(choice.name) },
              ${ valueMap(args, members) },
              ProtoValue.Msg(${ wireEntries(args, members) }),
              ${ Expr(caseName) }
            )
              .asInstanceOf[A]
          }
        case other =>
          val value = at(args, 0)
          '{
            new Case(
              ${ Expr(choice.name) },
              scala.collection.immutable.ListMap(
                ${ Expr(choice.name) } -> $value
              ),
              ${ pack(other, value) },
              ${ Expr(caseName) }
            ).asInstanceOf[A]
          }
      }

    def valueMap(
        args: Expr[Seq[Any]],
        members: List[Member]
    ): Expr[Map[String, Any]] = {
      val entries = members.zipWithIndex.map { (member, index) =>
        '{ (${ Expr(memberName(member)) }, ${ at(args, index) }) }
      }
      if entries.isEmpty then
        '{ scala.collection.immutable.ListMap.empty[String, Any] }
      else
        '{
          scala.collection.immutable.ListMap[String, Any](
            ${ Varargs(entries) }*
          )
        }
    }

    def named(kind: String, methods: List[StagedMethod]): Staged = {
      val taken = scala.collection.mutable.Set.empty[String]
      methods.foreach { method =>
        if !taken.add(method.name) then
          report.errorAndAbort(s"duplicate $kind member `${method.name}`")
      }
      val tpe = methods.foldLeft(TypeRepr.of[Dispatch]) { (acc, method) =>
        Refinement(acc, method.name, method.tpe)
      }
      val entries = methods.map { method =>
        '{ (${ Expr(method.name) }, ${ method.body }: Any) }
      }
      new Staged(tpe, record(entries))
    }

    def combine(parts: List[(String, Staged)]): Staged = {
      val taken = scala.collection.mutable.Set.empty[String]
      parts.foreach { (name, _) =>
        if !taken.add(name) then
          report.errorAndAbort(s"duplicate member `$name`")
      }
      val tpe = parts.foldLeft(TypeRepr.of[Dispatch]) {
        case (acc, (name, staged)) =>
          Refinement(acc, name, staged.tpe)
      }
      val entries = parts.map { (name, staged) =>
        '{ (${ Expr(name) }, ${ staged.record }: Any) }
      }
      new Staged(tpe, record(entries))
    }

    def record(entries: List[Expr[(String, Any)]]): Expr[Record] =
      if entries.isEmpty then
        '{ new Record(scala.collection.immutable.ListMap.empty[String, Any]) }
      else
        '{
          new Record(
            scala.collection.immutable.ListMap[String, Any](
              ${ Varargs(entries) }*
            )
          )
        }

    def at(args: Expr[Seq[Any]], index: Int): Expr[Any] =
      '{ $args(${ Expr(index) }) }

    def memberName(member: Member): String = member match {
      case Member.Value(field)    => field.name
      case Member.Choice(name, _) => name
    }

    def paramNames(members: List[Member]): List[String] =
      members.map(memberName)

    def paramTypes(members: List[Member]): List[TypeRepr] = members.map {
      case Member.Value(field)     => writeType(field.shape, field.optional)
      case Member.Choice(_, cases) => choiceUnion(cases)
    }

    def writeRecord(members: List[Member]): TypeRepr =
      namedTuple(paramNames(members), paramTypes(members))

    def readRecord(members: List[Member]): TypeRepr = {
      val types = members.map {
        case Member.Value(field)     => readType(field.shape, field.optional)
        case Member.Choice(_, cases) => readChoiceType(cases)
      }
      namedTuple(paramNames(members), types)
    }

    def namedTuple(names: List[String], types: List[TypeRepr]): TypeRepr = {
      val labels = tupleOf(
        names.map(name => ConstantType(StringConstant(name)))
      )
      val values = tupleOf(types)
      if names.isEmpty then values
      else {
        val ctor = TypeRepr
          .of[scala.NamedTuple.NamedTuple[EmptyTuple, EmptyTuple]] match {
          case AppliedType(tycon, _) => tycon
          case other                 => report.errorAndAbort(other.show)
        }
        ctor.appliedTo(List(labels, values))
      }
    }

    def tupleOf(elems: List[TypeRepr]): TypeRepr =
      if elems.isEmpty then TypeRepr.of[EmptyTuple]
      else if elems.length <= 22 then
        Symbol
          .requiredClass(s"scala.Tuple${elems.length}")
          .typeRef
          .appliedTo(elems)
      else
        elems.foldRight(TypeRepr.of[EmptyTuple]) { (elem, acc) =>
          TypeRepr.of[*:].appliedTo(List(elem, acc))
        }

    def writeType(shape: Shape, optional: Boolean): TypeRepr =
      SealedOneof.from(shape) match {
        case Some(sealedOneof) if !sealedOneof.optional =>
          writeSealed(sealedOneof)
        case Some(sealedOneof) =>
          val base = writeSealed(sealedOneof)
          if optional then TypeRepr.of[Option].appliedTo(base) else base
        case None =>
          val base = shape match {
            case Shape.Scalar(scalar)      => scalarType(scalar)
            case Shape.EnumType(_, values) => enumUnion(values)
            case Shape.Record(_, members)  =>
              underlying(members) match {
                case Some(field) => writeType(field.shape, field.optional)
                case None        => writeRecord(members)
              }
            case Shape.Repeated(element) =>
              TypeRepr.of[List].appliedTo(writeType(element, false))
            case Shape.Dict(key, value) =>
              TypeRepr
                .of[Map]
                .appliedTo(List(scalarType(key), writeType(value, false)))
          }
          if optional then TypeRepr.of[Option].appliedTo(base) else base
      }

    def readType(shape: Shape, optional: Boolean): TypeRepr =
      SealedOneof.from(shape) match {
        case Some(sealedOneof) if !sealedOneof.optional =>
          readSealed(sealedOneof)
        case Some(sealedOneof) =>
          val base = readSealed(sealedOneof)
          if optional then TypeRepr.of[Option].appliedTo(base) else base
        case None =>
          val base = shape match {
            case Shape.Scalar(scalar)      => scalarType(scalar)
            case Shape.EnumType(_, values) => enumUnion(values)
            case Shape.Record(_, members)  =>
              underlying(members) match {
                case Some(field) => readType(field.shape, field.optional)
                case None        => readRecord(members)
              }
            case Shape.Repeated(element) =>
              TypeRepr.of[List].appliedTo(readType(element, false))
            case Shape.Dict(key, value) =>
              TypeRepr
                .of[Map]
                .appliedTo(List(scalarType(key), readType(value, false)))
          }
          if optional then TypeRepr.of[Option].appliedTo(base) else base
      }

    def writeSealed(sealedOneof: SealedOneof): TypeRepr = {
      val union = sealedOneof.cases
        .map(choice => caseType(choice, sealedCaseName(choice)))
        .reduceLeft((left, right) => OrType(left, right))
      if sealedOneof.optional then union
      else OrType(union, TypeRepr.of[Empty.type])
    }

    def readSealed(sealedOneof: SealedOneof): TypeRepr = {
      val union = sealedOneof.cases
        .map(choice => readCaseType(choice, sealedCaseName(choice)))
        .reduceLeft((left, right) => OrType(left, right))
      if sealedOneof.optional then union
      else OrType(union, TypeRepr.of[Empty.type])
    }

    def readCaseType(
        choice: OneOfCase,
        tag: String = ""
    ): TypeRepr = {
      val caseTag = if tag.isEmpty then choice.name else tag
      choice.shape match {
        case Shape.Record(_, members) if underlying(members).nonEmpty =>
          val field = underlying(members).get
          Refinement(
            taggedCase(caseTag),
            choice.name,
            readType(field.shape, field.optional)
          )
        case Shape.Record(_, members) =>
          members.foldLeft(taggedCase(caseTag)) { (acc, member) =>
            Refinement(acc, memberName(member), readMemberType(member))
          }
        case other =>
          Refinement(taggedCase(caseTag), choice.name, readType(other, false))
      }
    }

    def readMemberType(member: Member): TypeRepr = member match {
      case Member.Value(field)     => readType(field.shape, field.optional)
      case Member.Choice(_, cases) => readChoiceType(cases)
    }

    def choiceUnion(cases: List[OneOfCase]): TypeRepr =
      cases
        .map(choice => caseType(choice))
        .reduceLeft((left, right) => OrType(left, right))

    def taggedCase(name: String): TypeRepr =
      TypeRepr.of[Case[String]] match {
        case AppliedType(tycon, _) =>
          tycon.appliedTo(
            List(ConstantType(StringConstant(name)))
          )
        case other => report.errorAndAbort(other.show)
      }

    def caseType(choice: OneOfCase, tag: String = ""): TypeRepr = {
      val caseTag = if tag.isEmpty then choice.name else tag
      choice.shape match {
        case Shape.Record(_, members) if underlying(members).nonEmpty =>
          val field = underlying(members).get
          Refinement(
            taggedCase(caseTag),
            choice.name,
            writeType(field.shape, field.optional)
          )
        case Shape.Record(_, members) =>
          members.foldLeft(taggedCase(caseTag)) { (acc, member) =>
            Refinement(acc, memberName(member), paramTypes(List(member)).head)
          }
        case other =>
          Refinement(taggedCase(caseTag), choice.name, writeType(other, false))
      }
    }

    def sealedCaseName(choice: OneOfCase): String = choice.shape match {
      case Shape.Record(fullName, _) =>
        val name = fullName.split('.').lastOption.getOrElse(fullName)
        if scalaIdent(name) then name
        else
          report.errorAndAbort(
            s"sealed oneof case `${choice.name}` message `$name` is not a Scala member name"
          )
      case _ =>
        report.errorAndAbort(
          s"sealed oneof case `${choice.name}` is not a message"
        )
    }

    def readChoiceType(cases: List[OneOfCase]): TypeRepr =
      cases.foldLeft(TypeRepr.of[Dispatch]) { (acc, choice) =>
        val value = readType(choice.shape, false)
        Refinement(acc, choice.name, TypeRepr.of[Option].appliedTo(value))
      }

    def enumUnion(values: List[String]): TypeRepr =
      values match {
        case Nil   => report.errorAndAbort("enum has no values")
        case names =>
          names
            .map(name => ConstantType(StringConstant(name)))
            .reduceLeft((left, right) => OrType(left, right))
      }

    def stageEnum(values: List[String]): Staged = {
      values.foreach { name =>
        if !scalaIdent(name) then
          report.errorAndAbort(s"enum value `$name` is not a Scala member name")
      }
      val tpe = values.foldLeft(TypeRepr.of[Dispatch]) { (acc, name) =>
        Refinement(acc, name, ConstantType(StringConstant(name)))
      }
      val entries = values.map { name =>
        val value = ConstantType(StringConstant(name)).asType match {
          case '[t] => '{ ${ Expr(name) }.asInstanceOf[t] }
        }
        '{ (${ Expr(name) }, $value: Any) }
      }
      new Staged(tpe, record(entries))
    }

    def scalarType(scalar: Scalar): TypeRepr = scalar match {
      case Scalar.Str  => TypeRepr.of[String]
      case Scalar.Bool => TypeRepr.of[Boolean]
      case Scalar.I32 | Scalar.U32 | Scalar.S32 | Scalar.Fixed32 |
          Scalar.Sfixed32 =>
        TypeRepr.of[Int]
      case Scalar.I64 | Scalar.U64 | Scalar.S64 | Scalar.Fixed64 |
          Scalar.Sfixed64 =>
        TypeRepr.of[Long]
      case Scalar.F32   => TypeRepr.of[Float]
      case Scalar.F64   => TypeRepr.of[Double]
      case Scalar.Bytes => TypeRepr.of[Array[Byte]]
    }

    def scalaMessageName(fullName: String): String = {
      val prefix =
        if schema.packageName.isEmpty then "" else schema.packageName + "."
      val relative =
        if prefix.nonEmpty && fullName.startsWith(prefix) then
          fullName.stripPrefix(prefix)
        else fullName
      relative.replace('.', '_')
    }

    def shapeKey(cases: List[OneOfCase]): String =
      cases
        .map { choice =>
          choice.name + ":" + choice.shape.toString
        }
        .mkString("|")

    sealed trait Node
    final class Tip(val staged: Staged) extends Node
    final class Branch(
        val children: scala.collection.mutable.LinkedHashMap[String, Node] =
          scala.collection.mutable.LinkedHashMap.empty
    ) extends Node

    def assemble(
        channel: Expr[Channel],
        dispatcher: Expr[Dispatcher[F]],
        descriptors: Expr[List[FileDescriptor]]
    ): (Staged, List[(List[String], TypeRepr)], List[String]) = {
      val tree = new Branch
      val services = List.newBuilder[(List[String], TypeRepr)]
      def insert(path: List[String], staged: Staged): Unit = {
        def loop(node: Branch, rest: List[String], walked: List[String]): Unit =
          rest match {
            case Nil         => report.errorAndAbort("empty name")
            case name :: Nil =>
              val full = (walked :+ name).mkString(".")
              if !scalaIdent(name) then
                report.errorAndAbort(s"`$full` is not a Scala member name")
              if node.children.contains(name) then
                report.errorAndAbort(s"duplicate member `$full`")
              node.children.update(name, new Tip(staged))
            case name :: tail =>
              val full = (walked :+ name).mkString(".")
              if !scalaIdent(name) then
                report.errorAndAbort(s"`$full` is not a Scala member name")
              node.children.get(name) match {
                case Some(_: Tip) =>
                  report.errorAndAbort(s"duplicate member `$full`")
                case Some(branch: Branch) => loop(branch, tail, walked :+ name)
                case None                 =>
                  val branch = new Branch
                  node.children.update(name, branch)
                  loop(branch, tail, walked :+ name)
              }
          }
        if path.nonEmpty then loop(tree, path, Nil)
      }
      def segments(fullName: String): List[String] =
        fullName.split('.').filter(_.nonEmpty).toList
      val packagePath = segments(schema.packageName)
      schema.services.foreach { service =>
        val methods = service.rpcs.map(rpc =>
          stageRpc(service, rpc, channel, dispatcher, descriptors)
        )
        val staged = named(service.name, methods)
        val path = packagePath :+ service.name
        services += (path -> staged.tpe)
        insert(path, staged)
      }
      choiceConstructors().foreach { (name, staged) =>
        insert(packagePath :+ name, staged)
      }
      sealedConstructors().foreach { (fullName, staged) =>
        insert(segments(fullName), staged)
      }
      schema.enums.foreach { declared =>
        insert(segments(declared.fullName), stageEnum(declared.values))
      }
      def render(node: Node): Staged = node match {
        case tip: Tip       => tip.staged
        case branch: Branch =>
          combine(branch.children.toList.map { (name, child) =>
            name -> render(child)
          })
      }
      (render(tree), services.result(), tree.children.keys.toList)
    }

    def serviceTypes(
        client: TypeRepr,
        services: List[(List[String], TypeRepr)]
    ): TypeRepr = {
      val simpleNames = services.map(_._1.lastOption.getOrElse(""))
      val unique = simpleNames.groupBy(identity).forall(_._2.sizeIs == 1)
      services.foldLeft(client) { (parent, entry) =>
        val (path, tpe) = entry
        val simple =
          path.lastOption.getOrElse(report.errorAndAbort("empty service type"))
        val name =
          if unique && scalaIdent(simple) then simple
          else {
            val qualified = path.mkString("_")
            if scalaIdent(qualified) then qualified
            else
              report.errorAndAbort(
                s"`$qualified` is not a legal service type name"
              )
          }
        Refinement(parent, name, TypeBounds(tpe, tpe))
      }
    }

    def rpcMethods(
        channel: Expr[Channel],
        dispatcher: Expr[Dispatcher[F]],
        descriptors: Expr[List[FileDescriptor]]
    ): List[StagedMethod] =
      schema.services match {
        case List(service) =>
          service.rpcs.map(rpc =>
            stageRpc(service, rpc, channel, dispatcher, descriptors)
          )
        case other =>
          report.errorAndAbort(
            s"reflection staged ${other.length} services; `client` binds one service"
          )
      }

    def bind(
        channel: Expr[Channel],
        dispatcher: Expr[Dispatcher[F]],
        descriptors: Expr[List[FileDescriptor]]
    ): Staged = {
      val (root, _, top) = assemble(channel, dispatcher, descriptors)
      val methods = rpcMethods(channel, dispatcher, descriptors)
      val taken = top.toSet
      methods.foreach { method =>
        if taken.contains(method.name) then
          report.errorAndAbort(
            s"rpc `${method.name}` collides with schema member `${method.name}`"
          )
      }
      val tpe = methods.foldLeft(root.tpe) { (acc, method) =>
        Refinement(acc, method.name, method.tpe)
      }
      val entries = methods.map { method =>
        '{ (${ Expr(method.name) }, ${ method.body }: Any) }
      }
      val merged =
        if entries.isEmpty then root.record
        else
          '{
            ${ root.record }.merge(
              scala.collection.immutable.ListMap[String, Any](
                ${ Varargs(entries) }*
              )
            )
          }
      new Staged(tpe, merged)
    }

    val encoded = Hex.encode(DescriptorCodec.encode(schema.descriptor))
    val chunks = encoded.grouped(DescriptorChunk).toList
    val descriptorParts =
      if chunks.isEmpty then '{ Seq.empty[String] }
      else '{ Seq[String](${ Varargs(chunks.map(Expr(_))) }*) }
    val bound = bind(
      '{ null.asInstanceOf[Channel] },
      '{ null.asInstanceOf[Dispatcher[F]] },
      '{ null.asInstanceOf[List[FileDescriptor]] }
    )
    val declared = schema.services.head
    val path =
      schema.packageName.split('.').filter(_.nonEmpty).toList :+ declared.name
    bound.tpe.asType match {
      case '[svc] =>
        val built = '{
          given Async[F] = $async
          val open = (
              channel: Channel,
              dispatcher: Dispatcher[F],
              descriptors: List[FileDescriptor]
          ) =>
            ${ bind('channel, 'dispatcher, 'descriptors).record }
              .asInstanceOf[svc]
          new ServiceClient[F, svc](
            for {
              dispatcher <- Dispatcher.parallel[F]
              channel <- plaintext[F]($host, $port)
            } yield open(
              channel,
              dispatcher,
              DynamicCall.filesFrom($descriptorParts)
            )
          )
        }
        val effectCtor = TypeRepr.of[F[Any]] match {
          case AppliedType(constructor, _) => constructor
          case other                       => report.errorAndAbort(other.show)
        }
        val base = TypeRepr.of[ServiceClient[F, Any]] match {
          case AppliedType(constructor, _) =>
            constructor.appliedTo(List(effectCtor, TypeRepr.of[svc]))
          case other => report.errorAndAbort(other.show)
        }
        val typedRepr =
          if declared.name == "Service" then base
          else serviceTypes(base, List(path -> bound.tpe))
        typedRepr.asType match {
          case '[typed] => '{ $built.asInstanceOf[typed] }
        }
    }
  }
}
