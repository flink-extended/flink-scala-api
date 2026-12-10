/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.flinkx.api.serializer

import org.apache.flink.annotation.Internal
import org.apache.flink.api.common.typeutils.CompositeTypeSerializerSnapshot.OuterSchemaCompatibility
import org.apache.flink.api.common.typeutils.{
  CompositeTypeSerializerSnapshot,
  CompositeTypeSerializerUtil,
  TypeSerializer,
  TypeSerializerSchemaCompatibility,
  TypeSerializerSnapshot
}
import org.apache.flink.api.java.typeutils.runtime.NullableSerializer.NullableSerializerSnapshot
import org.apache.flink.api.java.typeutils.runtime.{NullableSerializer, TupleSerializerBase}
import org.apache.flink.core.memory.{DataInputView, DataOutputView}
import org.apache.flink.types.NullFieldException
import org.apache.flink.util.InstantiationUtil
import org.apache.flinkx.api.serializer.CaseClassSerializer.EmptyByteArray
import org.apache.flink.api.common.typeutils.CompositeTypeSerializerUtil.setNestedSerializersSnapshots
import org.apache.flinkx.api.serializer.ScalaCaseClassSerializerSnapshot.{CurrentVersion, unwrapNullability}
import org.apache.flinkx.api.{NullMarker, VariableLengthDataType}
import org.slf4j.{Logger, LoggerFactory}

/** Serializer for Case Classes. Creation and access is different from our Java Tuples so we have to treat them
  * differently. Copied from Flink 1.14 and merged with ScalaCaseClassSerializer.
  */
@Internal
@SerialVersionUID(7341356073446263475L)
class CaseClassSerializer[T <: Product](
    clazz: Class[T],
    scalaFieldSerializers: Array[TypeSerializer[_]],
    val isCaseClassImmutable: Boolean
) extends TupleSerializerBase[T](clazz, scalaFieldSerializers)
    with Cloneable
    with ConstructorCompat {

  @transient private lazy val log: Logger = LoggerFactory.getLogger(this.getClass)

  private val nullPadding: Array[Byte] = if (super.getLength > 0) new Array(super.getLength) else EmptyByteArray

  override val isImmutableType: Boolean = isCaseClassImmutable && fieldSerializers.forall(_.isImmutableType)
  val isImmutableSerializer: Boolean    = fieldSerializers.forall(s => s.duplicate().eq(s))

  // In Flink, serializers & serializer snapshotters have strict ser/de requirements.
  // Both need to be capable of creating one another.
  // Anything passed to a serializer therefore needs to be ser/de compatible.
  // The easiest method is to serialize class names during the snapshotting phase.
  // During restoration, those class names are deserialized and instantiated via a class loader.
  // The underlying implementation is major version-specific (Scala 2 vs. Scala 3).
  @transient private lazy val constructor = lookupConstructor(tupleClass)

  override def duplicate(): CaseClassSerializer[T] = {
    if (isImmutableSerializer) {
      this
    } else {
      clone().asInstanceOf[CaseClassSerializer[T]]
    }
  }

  @throws[CloneNotSupportedException]
  override protected def clone(): Object = {
    val result = super.clone().asInstanceOf[CaseClassSerializer[T]]
    // achieve a deep copy by duplicating the field serializers
    result.fieldSerializers = result.fieldSerializers.map(_.duplicate())
    result
  }

  def createInstance: T =
    try {
      val fields = new Array[AnyRef](arity)
      var i      = 0
      while (i < arity) {
        fields(i) = fieldSerializers(i).createInstance()
        i += 1
      }
      createInstance(fields)
    } catch {
      case t: Throwable =>
        log.warn(s"Failed to create an instance returning null", t)
        null.asInstanceOf[T]
    }

  override def createOrReuseInstance(fields: Array[Object], reuse: T): T =
    createInstance(fields)

  def copy(from: T, reuse: T): T =
    copy(from)

  def copy(from: T): T =
    if (from == null || isImmutableType) {
      from
    } else {
      val fields = new Array[AnyRef](arity)
      var i      = 0
      while (i < arity) {
        fields(i) = fieldSerializers(i).copy(from.productElement(i).asInstanceOf[AnyRef])
        i += 1
      }
      createInstance(fields)
    }

  override val getLength: Int =
    if (super.getLength == VariableLengthDataType) VariableLengthDataType
    else super.getLength + 4 // +4 bytes for the arity field

  def serialize(value: T, target: DataOutputView): Unit = {
    // Write a negative arity to indicate null value
    val sourceArity = if (value == null) NullMarker else arity
    target.writeInt(sourceArity)
    if (value == null) target.write(nullPadding)

    var i = 0
    while (i < sourceArity) {
      val serializer = fieldSerializers(i).asInstanceOf[TypeSerializer[Any]]
      val o          = value.productElement(i)
      try serializer.serialize(o, target)
      catch {
        case e: NullPointerException =>
          throw new NullFieldException(i, e)
      }
      i += 1
    }
  }

  def deserialize(reuse: T, source: DataInputView): T =
    deserialize(source)

  def deserialize(source: DataInputView): T = {
    val sourceArity = source.readInt()
    if (sourceArity < 0) {
      source.skipBytesToRead(nullPadding.length)
      null.asInstanceOf[T]
    } else {
      val fields = new Array[AnyRef](sourceArity)
      var i      = 0
      while (i < sourceArity) {
        fields(i) = fieldSerializers(i).deserialize(source)
        i += 1
      }
      createInstance(fields)
    }
  }

  override def copy(source: DataInputView, target: DataOutputView): Unit = {
    val sourceArity = source.readInt()
    target.writeInt(sourceArity)
    if (sourceArity < 0) {
      source.skipBytesToRead(nullPadding.length)
      target.skipBytesToWrite(nullPadding.length)
    } else {
      super.copy(source, target)
    }
  }

  override def createInstance(fields: Array[AnyRef]): T = {
    constructor(fields)
  }

  override def snapshotConfiguration(): TypeSerializerSnapshot[T] =
    new ScalaCaseClassSerializerSnapshot[T](Some(this))

}

object CaseClassSerializer {
  private val EmptyByteArray: Array[Byte] = new Array(0)
}

/** [[TypeSerializerSnapshot]] for [[CaseClassSerializer]]. */
final class ScalaCaseClassSerializerSnapshot[T <: scala.Product](
    serializer: Option[CaseClassSerializer[T]]
) extends CompositeTypeSerializerSnapshot[T, CaseClassSerializer[T]] {

  // Empty constructor is required to instantiate this class during deserialization.
  def this() = this(None)

  private var serializedClass: Option[Class[T]] = None
  private var isCaseClassImmutable: Boolean     = false

  serializer.foreach { s =>
    // Scala limitation: can't call parent constructor used for writing the snapshot, reproduce its behavior instead
    setNestedSerializersSnapshots(this, getNestedSerializers(s).map(_.snapshotConfiguration()): _*)
    serializedClass = Some(s.getTupleClass)
    isCaseClassImmutable = s.isCaseClassImmutable
  }

  override protected def getCurrentOuterSnapshotVersion: Int = CurrentVersion

  override protected def getNestedSerializers(outerSerializer: CaseClassSerializer[T]): Array[TypeSerializer[_]] =
    outerSerializer.getFieldSerializers.asInstanceOf[Array[TypeSerializer[_]]]

  override protected def createOuterSerializerWithNestedSerializers(
      nestedSerializers: Array[TypeSerializer[_]]
  ): CaseClassSerializer[T] = serializedClass match {
    case Some(clazz) => new CaseClassSerializer[T](clazz, nestedSerializers, isCaseClassImmutable)
    case None        => throw new IllegalStateException("type can not be NULL")
  }

  override protected def writeOuterSnapshot(out: DataOutputView): Unit = serializedClass match {
    case Some(clazz) =>
      out.writeUTF(clazz.getName)
      out.writeBoolean(isCaseClassImmutable)
    case None => throw new IllegalStateException("type can not be NULL")
  }

  override protected def readOuterSnapshot(
      readOuterSnapshotVersion: Int,
      in: DataInputView,
      userCodeClassLoader: ClassLoader
  ): Unit = {
    serializedClass = Some(InstantiationUtil.resolveClassByName(in, userCodeClassLoader))
    // If reading a version of 2 or below, don't read the boolean and set isCaseClassImmutable to false
    isCaseClassImmutable = readOuterSnapshotVersion > 2 && in.readBoolean
  }

  override protected def resolveOuterSchemaCompatibility(
      oldSerializerSnapshot: TypeSerializerSnapshot[T]
  ): CompositeTypeSerializerSnapshot.OuterSchemaCompatibility = {
    if (!oldSerializerSnapshot.isInstanceOf[ScalaCaseClassSerializerSnapshot[T]]) {
      return OuterSchemaCompatibility.INCOMPATIBLE
    }
    val caseClassSerializerSnapshot = oldSerializerSnapshot.asInstanceOf[ScalaCaseClassSerializerSnapshot[T]]
    val currentTypeName             = serializedClass.map(_.getName)
    val newTypeName                 = caseClassSerializerSnapshot.serializedClass.map(_.getName)
    if (currentTypeName == newTypeName) {
      OuterSchemaCompatibility.COMPATIBLE_AS_IS
    } else {
      OuterSchemaCompatibility.INCOMPATIBLE
    }
  }

  /** Relaxes [[CompositeTypeSerializerSnapshot]]'s strict arity check: its own compatibility resolution rejects any
    * change in the number of nested serializers outright, which would forbid appending a field. We reuse everything
    * else from the base class and only re-decide the nested-serializer comparison here.
    */
  override def resolveSchemaCompatibility(
      oldSerializerSnapshot: TypeSerializerSnapshot[T]
  ): TypeSerializerSchemaCompatibility[T] = oldSerializerSnapshot match {
    case old: ScalaCaseClassSerializerSnapshot[T] @unchecked =>
      if (resolveOuterSchemaCompatibility(old) == OuterSchemaCompatibility.INCOMPATIBLE) {
        TypeSerializerSchemaCompatibility.incompatible()
      } else {
        val oldNested = old.getNestedSerializerSnapshots
        val newNested = getNestedSerializerSnapshots

        if (newNested.length < oldNested.length) {
          // Removing fields is not supported.
          TypeSerializerSchemaCompatibility.incompatible()
        } else {
          // Compare only the shared leading fields; any extra trailing fields in the new schema are what we migrate
          // (old data is read with fewer fields and the constructor supplies their defaults).
          val shared       = newNested.zip(oldNested).map { case (n, o) => unwrapNullability(n, o) }
          val intermediate = CompositeTypeSerializerUtil.constructIntermediateCompatibilityResult[T](
            shared.map(_._1),
            shared.map(_._2)
          )
          val nullabilityChanged = shared.exists(_._3)

          if (intermediate.isIncompatible) {
            TypeSerializerSchemaCompatibility.incompatible()
          } else if (newNested.length == oldNested.length && intermediate.isCompatibleAsIs && !nullabilityChanged) {
            TypeSerializerSchemaCompatibility.compatibleAsIs()
          } else {
            // Trailing fields were added, a shared field gained or lost @nullable, or needs migration/reconfiguration.
            // Migration covers all: the serializer restored from the savepoint reads the old bytes, then the new
            // serializer takes over.
            TypeSerializerSchemaCompatibility.compatibleAfterMigration()
          }
        }
      }

    case _ =>
      TypeSerializerSchemaCompatibility.incompatible()
  }

}

object ScalaCaseClassSerializerSnapshot {
  private val CurrentVersion = 3

  /** Unwraps the serializer of a field that gained or lost `@nullable`, telling whether its data must be migrated. */
  private def unwrapNullability(
      newSnapshot: TypeSerializerSnapshot[_],
      oldSnapshot: TypeSerializerSnapshot[_]
  ): (TypeSerializerSnapshot[_], TypeSerializerSnapshot[_], Boolean) = (newSnapshot, oldSnapshot) match {
    // Made @nullable: the old data hold no null.
    case (n: NullableSerializerSnapshot[_], o) if !isNullable(o) =>
      (n.getNestedSerializerSnapshots()(0), o, true)
    // No longer @nullable: the old data may hold nulls, the new serializer must support them.
    case (n, o: NullableSerializerSnapshot[_]) if !isNullable(n) && supportsNull(n) =>
      (n, o.getNestedSerializerSnapshots()(0), true)
    case _ =>
      (newSnapshot, oldSnapshot, false)
  }

  private def isNullable(snapshot: TypeSerializerSnapshot[_]): Boolean =
    snapshot.isInstanceOf[NullableSerializerSnapshot[_]]

  private def supportsNull(snapshot: TypeSerializerSnapshot[_]): Boolean =
    NullableSerializer.checkIfNullSupported(snapshot.restoreSerializer())
}
