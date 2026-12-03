package jing.grpc.codec

import com.google.protobuf.DescriptorProtos.FileDescriptorSet
import com.google.protobuf.Descriptors.{DescriptorValidationException, FileDescriptor}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

object DescriptorCodec {
  val wellKnown: Map[String, FileDescriptor] = {
    val roots = List(
      com.google.protobuf.AnyProto.getDescriptor,
      com.google.protobuf.DescriptorProtos.getDescriptor,
      com.google.protobuf.DurationProto.getDescriptor,
      com.google.protobuf.EmptyProto.getDescriptor,
      com.google.protobuf.FieldMaskProto.getDescriptor,
      com.google.protobuf.StructProto.getDescriptor,
      com.google.protobuf.TimestampProto.getDescriptor,
      com.google.protobuf.WrappersProto.getDescriptor,
    )
    val files = mutable.LinkedHashMap.empty[String, FileDescriptor]
    def walk(file: FileDescriptor): Unit =
      if !files.contains(file.getName) then {
        file.getDependencies.asScala.foreach(walk)
        files.update(file.getName, file)
      }
    roots.foreach(walk)
    files.toMap
  }

  def encode(root: FileDescriptor): Array[Byte] = {
    val files = mutable.LinkedHashSet.empty[FileDescriptor]
    def walk(file: FileDescriptor): Unit =
      if !wellKnown.contains(file.getName) && files.add(file) then
        file.getDependencies.asScala.foreach(walk)
    walk(root)
    val set = FileDescriptorSet.newBuilder()
    files.foreach(file => set.addFile(file.toProto))
    set.build().toByteArray
  }

  def decode(bytes: Array[Byte]): List[FileDescriptor] =
    try {
      val set = FileDescriptorSet.parseFrom(bytes)
      val protos = set.getFileList.asScala.map(file => file.getName -> file).toMap
      val built = mutable.Map.empty[String, FileDescriptor]
      def build(name: String, stack: Set[String]): FileDescriptor =
        built.get(name).orElse(wellKnown.get(name)) match {
          case Some(file) => file
          case None =>
            val proto = protos.getOrElse(name, throw new IllegalArgumentException(s"missing descriptor file $name"))
            if stack.contains(name) then throw new IllegalArgumentException(s"cyclic descriptor import $name")
            val dependencies = proto.getDependencyList.asScala.map(dependency => build(dependency, stack + name)).toArray
            val file = FileDescriptor.buildFrom(proto, dependencies)
            built.update(name, file)
            file
        }
      protos.keys.foreach(name => build(name, Set.empty))
      protos.keys.map(name => built.getOrElse(name, wellKnown(name))).toList
    } catch {
      case error: DescriptorValidationException =>
        throw new IllegalArgumentException(error.getMessage, error)
      case error: IllegalArgumentException =>
        throw error
    }
}
