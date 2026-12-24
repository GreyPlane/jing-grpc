package jing.grpc.call

import cats.effect.Async
import jing.grpc.codec.{DescriptorCodec, Hex}
import jing.grpc.dispatch.ProtoValue
import cats.effect.std.Dispatcher
import com.google.protobuf.ByteString
import com.google.protobuf.Descriptors.{EnumValueDescriptor, FieldDescriptor, FileDescriptor, MethodDescriptor as ProtoMethod}
import com.google.protobuf.DynamicMessage
import fs2.Stream
import fs2.grpc.client.{ClientOptions, Fs2ClientCall}
import io.grpc.{Channel, Metadata, MethodDescriptor}
import io.grpc.protobuf.ProtoUtils
import scala.jdk.CollectionConverters.*

object DynamicCall {
  private val files = new java.util.concurrent.ConcurrentHashMap[String, List[FileDescriptor]]

  def filesFrom(parts: Seq[String]): List[FileDescriptor] =
    load(parts.mkString)

  private def load(hex: String): List[FileDescriptor] =
    files.computeIfAbsent(hex, key => DescriptorCodec.decode(Hex.decode(key)))

  def methodDescriptor(method: ProtoMethod): MethodDescriptor[DynamicMessage, DynamicMessage] = {
    val request = DynamicMessage.getDefaultInstance(method.getInputType)
    val response = DynamicMessage.getDefaultInstance(method.getOutputType)
    MethodDescriptor
      .newBuilder(ProtoUtils.marshaller(request), ProtoUtils.marshaller(response))
      .setType(methodType(method))
      .setFullMethodName(MethodDescriptor.generateFullMethodName(method.getService.getFullName, method.getName))
      .build()
  }

  def invoke[F[_]: Async](
      descriptors: List[FileDescriptor],
      serviceFullName: String,
      methodName: String,
      fields: List[(String, ProtoValue)],
  )(channel: Channel, dispatcher: Dispatcher[F]): F[DynamicMessage] = {
    val F = Async[F]
    F.defer {
      val method = findMethod(descriptors, serviceFullName, methodName)
      val request = encode(method.getInputType, fields)
      F.flatMap(
        Fs2ClientCall[F].apply(channel, methodDescriptor(method), dispatcher, ClientOptions.default)
      )(_.unaryToUnaryCall(request, new Metadata()))
    }
  }

  def invokeClient[F[_]: Async](
      descriptors: List[FileDescriptor],
      serviceFullName: String,
      methodName: String,
      requests: Stream[F, List[(String, ProtoValue)]],
  )(channel: Channel, dispatcher: Dispatcher[F]): F[DynamicMessage] = {
    val F = Async[F]
    F.defer {
      val method = findMethod(descriptors, serviceFullName, methodName)
      val encoded = requests.map(fields => encode(method.getInputType, fields))
      F.flatMap(
        Fs2ClientCall[F].apply(channel, methodDescriptor(method), dispatcher, ClientOptions.default)
      )(_.streamingToUnaryCall(encoded, new Metadata()))
    }
  }

  def invokeServer[F[_]: Async](
      descriptors: List[FileDescriptor],
      serviceFullName: String,
      methodName: String,
      fields: List[(String, ProtoValue)],
  )(channel: Channel, dispatcher: Dispatcher[F]): Stream[F, DynamicMessage] =
    Stream.eval(Async[F].delay(findMethod(descriptors, serviceFullName, methodName))).flatMap { method =>
      val request = encode(method.getInputType, fields)
      Stream
        .eval(Fs2ClientCall[F].apply(channel, methodDescriptor(method), dispatcher, ClientOptions.default))
        .flatMap(_.unaryToStreamingCall(request, new Metadata()))
    }

  def invokeBidi[F[_]: Async](
      descriptors: List[FileDescriptor],
      serviceFullName: String,
      methodName: String,
      requests: Stream[F, List[(String, ProtoValue)]],
  )(channel: Channel, dispatcher: Dispatcher[F]): Stream[F, DynamicMessage] =
    Stream.eval(Async[F].delay(findMethod(descriptors, serviceFullName, methodName))).flatMap { method =>
      val encoded = requests.map(fields => encode(method.getInputType, fields))
      Stream
        .eval(Fs2ClientCall[F].apply(channel, methodDescriptor(method), dispatcher, ClientOptions.default))
        .flatMap(_.streamingToStreamingCall(encoded, new Metadata()))
    }

  private def methodType(method: ProtoMethod): MethodDescriptor.MethodType =
    if method.isClientStreaming && method.isServerStreaming then MethodDescriptor.MethodType.BIDI_STREAMING
    else if method.isClientStreaming then MethodDescriptor.MethodType.CLIENT_STREAMING
    else if method.isServerStreaming then MethodDescriptor.MethodType.SERVER_STREAMING
    else MethodDescriptor.MethodType.UNARY

  private def findMethod(
      descriptors: List[FileDescriptor],
      serviceFullName: String,
      methodName: String,
  ): ProtoMethod = {
    val service = descriptors
      .flatMap(_.getServices.asScala)
      .find(_.getFullName == serviceFullName)
      .getOrElse(throw new IllegalArgumentException(s"service $serviceFullName not found"))
    Option(service.findMethodByName(methodName))
      .getOrElse(throw new IllegalArgumentException(s"method $methodName not found"))
  }

  private def encode(
      input: com.google.protobuf.Descriptors.Descriptor,
      fields: List[(String, ProtoValue)],
  ): DynamicMessage = {
    val builder = DynamicMessage.newBuilder(input)
    fields.foreach { (fieldName, value) =>
      val field = Option(input.findFieldByName(fieldName))
        .getOrElse(throw new IllegalArgumentException(s"field $fieldName not found"))
      builder.setField(field, javaValue(field, value))
    }
    builder.build()
  }

  def hasField(message: DynamicMessage, field: String): Boolean =
    message.hasField(required(message, field))

  def readMessage(message: DynamicMessage, field: String): DynamicMessage =
    message.getField(required(message, field)).asInstanceOf[DynamicMessage]

  def readString(message: DynamicMessage, field: String): String =
    message.getField(required(message, field)).asInstanceOf[String]

  def readBool(message: DynamicMessage, field: String): Boolean =
    message.getField(required(message, field)).asInstanceOf[java.lang.Boolean].booleanValue

  def readInt(message: DynamicMessage, field: String): Int =
    message.getField(required(message, field)).asInstanceOf[java.lang.Integer].intValue

  def readLong(message: DynamicMessage, field: String): Long =
    message.getField(required(message, field)).asInstanceOf[java.lang.Long].longValue

  def readFloat(message: DynamicMessage, field: String): Float =
    message.getField(required(message, field)).asInstanceOf[java.lang.Float].floatValue

  def readDouble(message: DynamicMessage, field: String): Double =
    message.getField(required(message, field)).asInstanceOf[java.lang.Double].doubleValue

  def readBytes(message: DynamicMessage, field: String): Array[Byte] =
    message.getField(required(message, field)).asInstanceOf[ByteString].toByteArray

  def readEnum(message: DynamicMessage, field: String): String =
    message.getField(required(message, field)).asInstanceOf[EnumValueDescriptor].getName

  def readRepeated(message: DynamicMessage, field: String): List[Any] =
    repeated(message, field).asScala.toList

  def readPairs(message: DynamicMessage, field: String): List[(Any, Any)] = {
    val descriptor = required(message, field)
    val key = descriptor.getMessageType.findFieldByName("key")
    val value = descriptor.getMessageType.findFieldByName("value")
    repeated(message, field).asScala.toList.map { entry =>
      val item = entry.asInstanceOf[DynamicMessage]
      item.getField(key) -> item.getField(value)
    }
  }

  def asString(value: Any): String = value.asInstanceOf[String]
  def asBool(value: Any): Boolean = value.asInstanceOf[java.lang.Boolean].booleanValue
  def asInt(value: Any): Int = value.asInstanceOf[java.lang.Integer].intValue
  def asLong(value: Any): Long = value.asInstanceOf[java.lang.Long].longValue
  def asFloat(value: Any): Float = value.asInstanceOf[java.lang.Float].floatValue
  def asDouble(value: Any): Double = value.asInstanceOf[java.lang.Double].doubleValue
  def asBytes(value: Any): Array[Byte] = value.asInstanceOf[ByteString].toByteArray
  def asEnum(value: Any): String = value.asInstanceOf[EnumValueDescriptor].getName
  def asMessage(value: Any): DynamicMessage = value.asInstanceOf[DynamicMessage]
  def asList(value: Any): List[Any] =
    value.asInstanceOf[java.util.List[?]].asScala.toList

  private def required(message: DynamicMessage, name: String): FieldDescriptor =
    Option(message.getDescriptorForType.findFieldByName(name))
      .getOrElse(throw new IllegalArgumentException(s"field $name not found"))

  private def javaValue(field: FieldDescriptor, value: ProtoValue): AnyRef = value match {
    case ProtoValue.Str(text)    => text
    case ProtoValue.Bool(value)  => Boolean.box(value)
    case ProtoValue.I32(value)   => Int.box(value)
    case ProtoValue.I64(value)   => Long.box(value)
    case ProtoValue.F32(value)   => Float.box(value)
    case ProtoValue.F64(value)   => Double.box(value)
    case ProtoValue.Bytes(bytes) => ByteString.copyFrom(bytes)
    case ProtoValue.EnumName(name) =>
      Option(field.getEnumType.findValueByName(name))
        .getOrElse(throw new IllegalArgumentException(s"enum value `$name` is not valid for ${field.getEnumType.getFullName}"))
    case ProtoValue.Msg(fields) =>
      val nested = DynamicMessage.newBuilder(field.getMessageType)
      fields.foreach { (name, inner) =>
        val child = Option(field.getMessageType.findFieldByName(name))
          .getOrElse(throw new IllegalArgumentException(s"field $name not found"))
        nested.setField(child, javaValue(child, inner))
      }
      nested.build()
    case ProtoValue.Repeated(values) =>
      val list = new java.util.ArrayList[AnyRef]
      values.foreach(value => list.add(javaValue(field, value)))
      list
    case ProtoValue.Pairs(entries) =>
      val keyField = field.getMessageType.findFieldByName("key")
      val valueField = field.getMessageType.findFieldByName("value")
      val list = new java.util.ArrayList[AnyRef]
      entries.foreach { (key, value) =>
        list.add(
          DynamicMessage.newBuilder(field.getMessageType)
            .setField(keyField, javaValue(keyField, key))
            .setField(valueField, javaValue(valueField, value))
            .build()
        )
      }
      list
  }

  private def repeated(message: DynamicMessage, field: String): java.util.List[?] =
    message.getField(required(message, field)).asInstanceOf[java.util.List[?]]
}
