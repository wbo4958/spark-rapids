package org.apache.spark.sql.avro.rapids

import java.io.{IOException, InputStream}
import java.nio.charset.StandardCharsets

import scala.collection.mutable.ArrayBuffer

import org.apache.avro.{InvalidAvroMagicException, Schema}
import org.apache.avro.file.DataFileConstants.MAGIC
import org.apache.avro.file.{DataFileConstants, SeekableInput}
import org.apache.avro.io.{BinaryDecoder, DecoderFactory}

private[avro] class SeekableInputStream(in: SeekableInput) extends InputStream with SeekableInput {
  var oneByte = new Array[Byte](1)

  override def read(): Int = {
    val n = read(oneByte, 0, 1)
    if (n == 1) return oneByte(0) & 0xff else return n
  }

  override def read(b: Array[Byte]): Int = in.read(b, 0, b.length)

  override def read(b: Array[Byte], off: Int, len: Int): Int = in.read(b, off, len)

  override def seek(p: Long): Unit = {
    if (p < 0) throw new IOException("Illegal seek: " + p)
    in.seek(p)
  }

  override def tell(): Long = in.tell()

  override def length(): Long = in.length()

  override def close(): Unit = {
    in.close()
    super.close()
  }

  override def available(): Int = {
    val remaining = in.length() - in.tell()
    if (remaining > Int.MaxValue) Int.MaxValue else remaining.toInt
  }
}

private[avro] class Header{
  var meta = Map[String, Array[Byte]]()
  var metaKeyList = ArrayBuffer[String]()
  var sync = new Array[Byte](DataFileConstants.SYNC_SIZE)
  var schema: Schema = _

  def update(schemaValue: String) = {
    schema =  new Schema.Parser().setValidate(false).setValidateDefaults(false)
      .parse(schemaValue)
  }
}

class AvroDataFileReader(si: SeekableInput) extends AutoCloseable {
  val sin = new SeekableInputStream(si)
  sin.seek(0) // seek to the start of file and get some meta info.
  var vin: BinaryDecoder = DecoderFactory.get.binaryDecoder(sin, vin);
  var header: Header = new Header()

  initialize()

  def initialize() = {
    val magic = new Array[Byte](MAGIC.length)
    vin.readFixed(magic)

    magic match {
      case Array(79, 98, 106, 1) => // current avro format
      case Array(79, 98, 106, 0) => // old format
        throw new UnsupportedOperationException("avro 1.2 format is not support by GPU")
      case _ => throw new InvalidAvroMagicException("Not an Avro data file.")
    }

    var l = vin.readMapStart().toInt
    var count = 0
    if (l > 0) {
      do {
        for (i <- 1 to l) {
          val key = vin.readString(null).toString
          val value = vin.readBytes(null)
          val bb = new Array[Byte](value.remaining())
          value.get(bb)
          header.meta += (key -> bb)
          header.metaKeyList += key
        }

        l = vin.mapNext().toInt
      } while (l != 0)
    }
    vin.readFixed(header.sync)
    header.update(getMetaString(DataFileConstants.SCHEMA))
  }

  def seek(position: Long): Unit = {
    sin.seek(position)
    vin = DecoderFactory.get().binaryDecoder(this.sin, vin);
  }

  /** Return the value of a metadata property. */
  def getMeta(key: String): Array[Byte] = header.meta.getOrElse(key, null)

  def getMetaString(key: String): String = {
    val value = getMeta(key)
    if (value == null) return null
    new String(value, StandardCharsets.UTF_8)
  }

  override def close(): Unit = {

  }
}

object AvroDataFileReader {

  def openReader(si: SeekableInput): AvroDataFileReader = {
    new AvroDataFileReader(si)
  }
}
