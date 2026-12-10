package org.apache.flinkx.api.serializer

import org.apache.flink.api.common.typeutils.{TypeSerializer, TypeSerializerSchemaCompatibility, TypeSerializerSnapshot}
import org.apache.flink.core.memory.{DataInputView, DataOutputView}
import org.apache.flink.util.InstantiationUtil
import org.apache.flinkx.api.serializer.MappedSerializer.{MappedSerializerSnapshot, TypeMapper}

case class MappedSerializer[A, B](mapper: TypeMapper[A, B], ser: TypeSerializer[B]) extends MutableSerializer[A] {

  override val isImmutableType: Boolean = ser.isImmutableType

  override def copy(from: A): A = {
    if (from == null || isImmutableType) {
      from
    } else {
      mapper.contramap(ser.copy(mapper.map(from)))
    }
  }

  override def duplicate(): MappedSerializer[A, B] = {
    val duplicatedSer = ser.duplicate()
    if (duplicatedSer.eq(ser)) {
      this
    } else {
      MappedSerializer[A, B](mapper, duplicatedSer)
    }
  }

  override def equals(other: Any): Boolean = other match {
    // Mappers are compared by class: a snapshot restores a new instance of the mapper.
    case that: MappedSerializer[_, _] =>
      mapper.getClass == that.mapper.getClass &&
      ser == that.ser
    case _ => false
  }

  override def toString = s"MappedSerializer($mapper, $ser)"

  override def hashCode(): Int = 31 * mapper.getClass.hashCode + ser.hashCode

  override def getLength: Int = ser.getLength

  override def serialize(record: A, target: DataOutputView): Unit = ser.serialize(map(record), target)

  override def deserialize(reuse: A, source: DataInputView): A = contramap(ser.deserialize(map(reuse), source))

  override def deserialize(source: DataInputView): A = contramap(ser.deserialize(source))

  override def copy(source: DataInputView, target: DataOutputView): Unit = ser.copy(source, target)

  override def snapshotConfiguration(): TypeSerializerSnapshot[A] =
    new MappedSerializerSnapshot[A, B](mapper, ser.snapshotConfiguration())

  override def createInstance(): A = contramap(ser.createInstance())

  // Null is passed through untouched: the underlying serializer decides whether it supports it.
  private def map(a: A): B = if (a == null) null.asInstanceOf[B] else mapper.map(a)

  private def contramap(b: B): A = if (b == null) null.asInstanceOf[A] else mapper.contramap(b)

}

object MappedSerializer {

  trait TypeMapper[A, B] extends Serializable {
    def map(a: A): B
    def contramap(b: B): A
  }

  private val CurrentVersion = 2

  class MappedSerializerSnapshot[A, B](
      var mapper: TypeMapper[A, B],
      var snapshot: TypeSerializerSnapshot[B]
  ) extends TypeSerializerSnapshot[A] {

    // Empty constructor is required to instantiate this class during deserialization.
    def this() = this(null, null)

    override def readSnapshot(readVersion: Int, in: DataInputView, userCodeClassLoader: ClassLoader): Unit = {
      val mapperClazz = InstantiationUtil.resolveClassByName[TypeMapper[A, B]](in, userCodeClassLoader)
      mapper = InstantiationUtil.instantiate(mapperClazz)
      snapshot = TypeSerializerSnapshot.readVersionedSnapshot[B](in, userCodeClassLoader)
    }

    /** Compatible when the data are mapped by the same mapper and the serializer of the mapped type is compatible. */
    override def resolveSchemaCompatibility(
        restoredSnapshot: TypeSerializerSnapshot[A]
    ): TypeSerializerSchemaCompatibility[A] = restoredSnapshot match {
      case restored: MappedSerializerSnapshot[_, _] if restored.mapper.getClass.getName == mapper.getClass.getName =>
        SerializerUtil.resolveNestedSchemaCompatibility(
          Array(snapshot),
          Array(restored.snapshot),
          restoreSerializerWith
        )
      case _ =>
        TypeSerializerSchemaCompatibility.incompatible()
    }

    private def restoreSerializerWith(nestedSerializers: Array[TypeSerializer[_]]): TypeSerializer[A] =
      new MappedSerializer[A, B](mapper, nestedSerializers(0).asInstanceOf[TypeSerializer[B]])

    override def writeSnapshot(out: DataOutputView): Unit = {
      out.writeUTF(mapper.getClass.getName)
      TypeSerializerSnapshot.writeVersionedSnapshot(out, snapshot)
    }

    override def restoreSerializer(): TypeSerializer[A] =
      restoreSerializerWith(Array(snapshot.restoreSerializer()))

    override def getCurrentVersion: Int = CurrentVersion

  }

}
