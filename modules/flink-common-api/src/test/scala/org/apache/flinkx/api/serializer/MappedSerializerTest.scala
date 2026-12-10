package org.apache.flinkx.api.serializer

import org.apache.flink.api.common.typeutils.base.array.BytePrimitiveArraySerializer
import org.apache.flink.api.common.typeutils.base.StringSerializer
import org.apache.flink.api.java.typeutils.runtime.RowSerializer
import org.apache.flink.core.memory.{DataInputDeserializer, DataOutputSerializer}
import org.apache.flink.types.Row
import org.apache.flinkx.api.mapper.UuidMapper
import org.apache.flinkx.api.serializer.MappedSerializer.TypeMapper
import org.apache.flinkx.api.serializer.MappedSerializerTest._
import org.apache.flinkx.api.semiauto.intSerializer
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class MappedSerializerTest extends AnyFlatSpec with Matchers {

  private val wrappedMapper     = new WrappedMapper
  private val wrappedSerializer = MappedSerializer(wrappedMapper, StringSerializer.INSTANCE)
  private val uuidSerializer    = MappedSerializer(new UuidMapper, BytePrimitiveArraySerializer.INSTANCE)

  "isImmutableType" should "be true when the mapped type is immutable" in {
    wrappedSerializer.isImmutableType shouldEqual true
  }

  it should "be false when the mapped type is mutable" in {
    uuidSerializer.isImmutableType shouldEqual false
  }

  "copy" should "return null when the given record is null" in {
    uuidSerializer.copy(null) shouldEqual null
  }

  it should "return the same instance when the mapped type is immutable" in {
    val expectedData = Wrapped("a")

    wrappedSerializer.copy(expectedData) should be theSameInstanceAs expectedData
  }

  it should "copy the instance when the mapped type is mutable" in {
    val expectedData = UUID.randomUUID()

    val resultData = uuidSerializer.copy(expectedData)

    resultData shouldNot be theSameInstanceAs expectedData
    resultData shouldEqual expectedData
  }

  it should "copy a serialized record from a source to a target" in {
    val source = new DataOutputSerializer(64)
    wrappedSerializer.serialize(Wrapped("a"), source)
    val target = new DataOutputSerializer(64)

    wrappedSerializer.copy(new DataInputDeserializer(source.getSharedBuffer), target)

    wrappedSerializer.deserialize(new DataInputDeserializer(target.getSharedBuffer)) shouldEqual Wrapped("a")
  }

  "duplicate" should "return itself when the serializer of the mapped type is stateless" in {
    wrappedSerializer.duplicate() should be theSameInstanceAs wrappedSerializer
  }

  it should "duplicate itself when the serializer of the mapped type is stateful" in {
    val rowSerializer = MappedSerializer(new RowMapper, new RowSerializer(Array(StringSerializer.INSTANCE)))

    val duplicatedSerializer = rowSerializer.duplicate()

    duplicatedSerializer shouldNot be theSameInstanceAs rowSerializer
    duplicatedSerializer shouldEqual rowSerializer
  }

  "equals" should "be true when the mappers have the same class and the serializers of the mapped type are equal" in {
    val otherSerializer = MappedSerializer(new WrappedMapper, StringSerializer.INSTANCE)

    otherSerializer shouldEqual wrappedSerializer
    otherSerializer.hashCode shouldEqual wrappedSerializer.hashCode
  }

  it should "be false when the serializer of the mapped type differs" in {
    wrappedSerializer shouldNot equal(MappedSerializer(wrappedMapper, new SnapshotTestUtil.VersionedSerializer(0)))
  }

  it should "be false when the mappers have different classes" in {
    wrappedSerializer shouldNot equal(MappedSerializer(new OtherWrappedMapper, StringSerializer.INSTANCE))
  }

  "getLength" should "be the length of the mapped type" in {
    MappedSerializer(new CountMapper, intSerializer).getLength shouldEqual 4
  }

  "createInstance" should "map an instance of the mapped type" in {
    wrappedSerializer.createInstance() shouldEqual Wrapped("")
  }

  "serialize" should "write a record that deserialize reads back" in {
    val out = new DataOutputSerializer(64)
    wrappedSerializer.serialize(Wrapped("a"), out)

    wrappedSerializer.deserialize(new DataInputDeserializer(out.getSharedBuffer)) shouldEqual Wrapped("a")
  }

  it should "delegate a null record to the serializer of the mapped type" in {
    val out = new DataOutputSerializer(64)
    wrappedSerializer.serialize(null, out)

    wrappedSerializer.deserialize(new DataInputDeserializer(out.getSharedBuffer)) shouldEqual null
  }

  "deserialize" should "read a record ignoring the reuse" in {
    val out = new DataOutputSerializer(64)
    wrappedSerializer.serialize(Wrapped("a"), out)

    wrappedSerializer.deserialize(Wrapped("b"), new DataInputDeserializer(out.getSharedBuffer)) shouldEqual Wrapped("a")
  }

  it should "read a null record with a null reuse" in {
    val out = new DataOutputSerializer(64)
    wrappedSerializer.serialize(null, out)

    wrappedSerializer.deserialize(null, new DataInputDeserializer(out.getSharedBuffer)) shouldEqual null
  }

  "snapshotConfiguration" should "restore an equal serializer from a savepoint" in {
    val restored = SnapshotTestUtil.savepointed[Wrapped](wrappedSerializer).restoreSerializer()

    restored shouldEqual wrappedSerializer
  }

}

object MappedSerializerTest {

  case class Wrapped(value: String)

  /** Fails on null, like most mappers. */
  class WrappedMapper extends TypeMapper[Wrapped, String] {
    override def map(a: Wrapped): String       = a.value
    override def contramap(b: String): Wrapped = Wrapped(b.trim)
  }

  class OtherWrappedMapper extends WrappedMapper

  class RowMapper extends TypeMapper[Wrapped, Row] {
    override def map(a: Wrapped): Row       = Row.of(a.value)
    override def contramap(b: Row): Wrapped = Wrapped(b.getField(0).asInstanceOf[String])
  }

  case class Count(value: Int)

  class CountMapper extends TypeMapper[Count, Int] {
    override def map(a: Count): Int       = a.value
    override def contramap(b: Int): Count = Count(b)
  }

}
