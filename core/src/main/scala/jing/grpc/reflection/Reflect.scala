package jing.grpc.reflection

import com.google.protobuf.DescriptorProtos.FileDescriptorProto
import jing.grpc.codec.DescriptorCodec
import jing.grpc.schema.*
import com.google.protobuf.Descriptors.{Descriptor, FieldDescriptor, FileDescriptor}
import io.grpc.reflection.v1alpha.{ServerReflectionGrpc, ServerReflectionRequest, ServerReflectionResponse}
import io.grpc.stub.StreamObserver
import io.grpc.{Channel, ManagedChannelBuilder}
import java.util.concurrent.{ArrayBlockingQueue, TimeUnit}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

object Reflect {
  def load(host: String, port: Int, service: String): Schema = {
    val channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build()
    try load(channel, service)
    finally {
      channel.shutdownNow()
      channel.awaitTermination(3, TimeUnit.SECONDS)
    }
  }

  def load(channel: Channel, service: String): Schema = {
    val session = Session(channel)
    try {
      val protos = mutable.LinkedHashMap.empty[String, FileDescriptorProto]
      def absorb(response: ServerReflectionResponse): Unit =
        response.getFileDescriptorResponse.getFileDescriptorProtoList.asScala.foreach { bytes =>
          val file = FileDescriptorProto.parseFrom(bytes)
          protos.update(file.getName, file)
        }
      absorb(session.fileContainingSymbol(service))
      if protos.isEmpty then throw new IllegalArgumentException(s"reflection has no descriptor for $service")
      val files = link(protos, session.fileByFilename)
      val descriptor = files.flatMap(_.getServices.asScala).find(_.getFullName == service) match {
        case Some(found) => found
        case None        => throw new IllegalArgumentException(s"reflection descriptors do not contain $service")
      }
      schema(descriptor)
    } finally session.close()
  }

  private def link(
      protos: mutable.LinkedHashMap[String, FileDescriptorProto],
      fetch: String => List[FileDescriptorProto],
  ): List[FileDescriptor] = {
    val built = mutable.Map.empty[String, FileDescriptor]
    def build(name: String, stack: Set[String]): FileDescriptor =
      built.get(name).orElse(DescriptorCodec.wellKnown.get(name)) match {
        case Some(file) => file
        case None =>
          if stack.contains(name) then throw new IllegalArgumentException(s"cyclic descriptor import $name")
          if !protos.contains(name) then
            fetch(name).foreach { file =>
              protos.update(file.getName, file)
            }
          val proto = protos.getOrElse(name, throw new IllegalArgumentException(s"reflection did not return $name"))
          val dependencies = proto.getDependencyList.asScala.map(dependency => build(dependency, stack + name)).toArray
          val file = FileDescriptor.buildFrom(proto, dependencies)
          built.update(name, file)
          file
      }
    val names = protos.keys.toList
    names.foreach(name => build(name, Set.empty))
    built.values.toList
  }

  private def schema(service: com.google.protobuf.Descriptors.ServiceDescriptor): Schema = {
    val kept = List.newBuilder[Rpc]
    val skipped = List.newBuilder[String]
    service.getMethods.asScala.foreach { method =>
      accept(method) match {
        case Right(rpc)   => kept += rpc
        case Left(reason) => skipped += s"${method.getName}: $reason"
      }
    }
    val rpcs = kept.result()
    if rpcs.isEmpty then
      throw new IllegalArgumentException(
        s"no staged unary rpcs in ${service.getFullName}; skipped ${skipped.result().mkString(", ")}"
      )
    Schema(
      packageName = service.getFile.getPackage,
      messages = rpcs.flatMap(rpc => List(rpc.input, rpc.output)).distinctBy(_.name),
      services = List(Service(service.getName, service.getFullName, rpcs)),
      descriptor = service.getFile,
      skipped = skipped.result(),
      enums = enumsIn(service.getFile).distinctBy(_.fullName),
    )
  }

  private def accept(method: com.google.protobuf.Descriptors.MethodDescriptor): Either[String, Rpc] =
    if method.isClientStreaming || method.isServerStreaming then Left("streaming is outside this proof")
    else if !scalaName(method.getName) then Left(s"`${method.getName}` is not a Scala member name")
    else
      (message(method.getInputType), message(method.getOutputType)) match {
        case (Right(input), Right(output)) => Right(Rpc(method.getName, input, output))
        case (Left(reason), _)             => Left(reason)
        case (_, Left(reason))             => Left(reason)
      }

  private def message(descriptor: Descriptor): Either[String, Message] =
    if !scalaName(descriptor.getName) then Left(s"message `${descriptor.getName}` is not a Scala member name")
    else membersOf(descriptor, Set.empty).map(members => Message(descriptor.getName, members))

  private def membersOf(descriptor: Descriptor, stack: Set[String]): Either[String, List[Member]] = {
    val fullName = descriptor.getFullName
    if stack.contains(fullName) then Left(s"recursive message `$fullName`")
    else {
      val seen = mutable.Set.empty[com.google.protobuf.Descriptors.OneofDescriptor]
      val members = List.newBuilder[Member]
      val fields = descriptor.getFields.asScala.toList.sortBy(_.getNumber)
      fields.foldLeft(Right(()): Either[String, Unit]) { (acc, field) =>
        acc.flatMap { _ =>
          Option(field.getRealContainingOneof) match {
            case Some(oneof) if seen.add(oneof) =>
              choice(oneof, stack + fullName).map { member =>
                members += member
                ()
              }
            case Some(_) => Right(())
            case None =>
              if !scalaName(field.getName) then Left(s"field `${field.getName}` is not a Scala member name")
              else
                fieldShape(field, stack + fullName).map { (shape, optional) =>
                  members += Member.Value(Field(field.getName, field.getNumber, shape, optional))
                  ()
                }
          }
        }
      }.map(_ => members.result())
    }
  }

  private def choice(
      oneof: com.google.protobuf.Descriptors.OneofDescriptor,
      stack: Set[String],
  ): Either[String, Member] =
    if !scalaName(oneof.getName) then Left(s"oneof `${oneof.getName}` is not a Scala member name")
    else {
      val cases = oneof.getFields.asScala.toList.sortBy(_.getNumber)
      cases.foldLeft(Right(Nil): Either[String, List[OneOfCase]]) { (acc, field) =>
        acc.flatMap { previous =>
          if field.isRepeated || field.isMapField then Left(s"oneof `${field.getName}` cannot be repeated or a map")
          else if !scalaName(field.getName) then Left(s"field `${field.getName}` is not a Scala member name")
          else
            element(field, stack).map(shape => previous :+ OneOfCase(field.getName, field.getNumber, shape))
        }
      }.map(converted => Member.Choice(oneof.getName, converted))
    }

  private def fieldShape(field: FieldDescriptor, stack: Set[String]): Either[String, (Shape, Boolean)] =
    if field.getType == FieldDescriptor.Type.GROUP then Left(s"field `${field.getName}` is a group")
    else if field.isMapField then mapShape(field, stack).map(shape => (shape, false))
    else if field.isRepeated then element(field, stack).map(shape => (Shape.Repeated(shape), false))
    else element(field, stack).map(shape => (shape, field.hasPresence))

  private def mapShape(field: FieldDescriptor, stack: Set[String]): Either[String, Shape] = {
    val entry = field.getMessageType
    val key = entry.findFieldByName("key")
    val value = entry.findFieldByName("value")
    scalarOf(key).flatMap { keyScalar =>
      element(value, stack).map(valueShape => Shape.Dict(keyScalar, valueShape))
    }
  }

  private def element(field: FieldDescriptor, stack: Set[String]): Either[String, Shape] =
    field.getType match {
      case FieldDescriptor.Type.GROUP   => Left(s"field `${field.getName}` is a group")
      case FieldDescriptor.Type.ENUM =>
        val declared = field.getEnumType
        Right(Shape.EnumType(declared.getFullName, declared.getValues.asScala.toList.map(_.getName)))
      case FieldDescriptor.Type.MESSAGE =>
        val nested = field.getMessageType
        if !scalaName(nested.getName) then Left(s"message `${nested.getName}` is not a Scala member name")
        else membersOf(nested, stack).map(members => Shape.Record(nested.getFullName, members))
      case _ => scalarOf(field).map(Shape.Scalar(_))
    }

  private def enumsIn(file: FileDescriptor): List[EnumDef] =
    if DescriptorCodec.wellKnown.contains(file.getName) then Nil
    else {
      def from(descriptor: Descriptor): List[EnumDef] =
        descriptor.getEnumTypes.asScala.toList.map(enumDef) ++
          descriptor.getNestedTypes.asScala.toList.flatMap(from)
      file.getEnumTypes.asScala.toList.map(enumDef) ++
        file.getMessageTypes.asScala.toList.flatMap(from) ++
        file.getDependencies.asScala.toList.flatMap(enumsIn)
    }

  private def enumDef(declared: com.google.protobuf.Descriptors.EnumDescriptor): EnumDef =
    EnumDef(declared.getFullName, declared.getValues.asScala.toList.map(_.getName))

  private def scalarOf(field: FieldDescriptor): Either[String, Scalar] =
    field.getType match {
      case FieldDescriptor.Type.STRING   => Right(Scalar.Str)
      case FieldDescriptor.Type.BOOL     => Right(Scalar.Bool)
      case FieldDescriptor.Type.INT32    => Right(Scalar.I32)
      case FieldDescriptor.Type.INT64    => Right(Scalar.I64)
      case FieldDescriptor.Type.UINT32   => Right(Scalar.U32)
      case FieldDescriptor.Type.UINT64   => Right(Scalar.U64)
      case FieldDescriptor.Type.SINT32   => Right(Scalar.S32)
      case FieldDescriptor.Type.SINT64   => Right(Scalar.S64)
      case FieldDescriptor.Type.FIXED32  => Right(Scalar.Fixed32)
      case FieldDescriptor.Type.FIXED64  => Right(Scalar.Fixed64)
      case FieldDescriptor.Type.SFIXED32 => Right(Scalar.Sfixed32)
      case FieldDescriptor.Type.SFIXED64 => Right(Scalar.Sfixed64)
      case FieldDescriptor.Type.FLOAT    => Right(Scalar.F32)
      case FieldDescriptor.Type.DOUBLE   => Right(Scalar.F64)
      case FieldDescriptor.Type.BYTES    => Right(Scalar.Bytes)
      case _                             => Left(s"field `${field.getName}` is not a scalar")
    }

  private val keywords: Set[String] = Set(
    "abstract", "as", "case", "catch", "class", "def", "derives", "do", "else", "end", "enum",
    "export", "extends", "false", "final", "finally", "for", "given", "if", "implicit", "import",
    "inline", "lazy", "match", "new", "null", "object", "override", "package", "private",
    "protected", "return", "sealed", "super", "then", "this", "throw", "trait", "transparent",
    "true", "try", "type", "using", "val", "var", "while", "with", "yield",
  )

  private def scalaName(name: String): Boolean = {
    val head = name.headOption
    head.exists(ch => ch == '_' || ch.isLetter) &&
    name.forall(ch => ch == '_' || ch.isLetterOrDigit) &&
    !keywords.contains(name)
  }

  private final class Session(channel: Channel) {
    private val queue = new ArrayBlockingQueue[Either[Throwable, ServerReflectionResponse]](16)
    private val requests = ServerReflectionGrpc
      .newStub(channel)
      .withDeadlineAfter(15, TimeUnit.SECONDS)
      .serverReflectionInfo(new StreamObserver[ServerReflectionResponse] {
        def onNext(value: ServerReflectionResponse): Unit = queue.put(Right(value))
        def onError(error: Throwable): Unit = queue.put(Left(error))
        def onCompleted(): Unit = ()
      })

    def fileContainingSymbol(symbol: String): ServerReflectionResponse =
      ask(ServerReflectionRequest.newBuilder().setFileContainingSymbol(symbol).build())

    def fileByFilename(name: String): List[FileDescriptorProto] = {
      val response = ask(ServerReflectionRequest.newBuilder().setFileByFilename(name).build())
      response.getFileDescriptorResponse.getFileDescriptorProtoList.asScala.map(FileDescriptorProto.parseFrom).toList
    }

    def close(): Unit = requests.onCompleted()

    private def ask(request: ServerReflectionRequest): ServerReflectionResponse =
      requests.onNext(request)
      queue.poll(15, TimeUnit.SECONDS) match {
        case null => throw new IllegalArgumentException("reflection timed out")
        case Left(error) => throw error
        case Right(response) if response.hasErrorResponse =>
          val error = response.getErrorResponse
          throw new IllegalArgumentException(s"reflection ${error.getErrorCode}: ${error.getErrorMessage}")
        case Right(response) => response
      }
  }
}
