/*
 * Copyright (c) 2026, NVIDIA CORPORATION.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.nvidia.spark.rapids.parquet

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, IOException}
import java.util.{Arrays, Collections}
import java.util.concurrent.{CyclicBarrier, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

import com.nvidia.spark.rapids.shims.parquet.GpuParquetUtilsShims.FooterReader
import org.apache.parquet.bytes.BytesUtils
import org.apache.parquet.column.Encoding
import org.apache.parquet.column.statistics.Statistics
import org.apache.parquet.format.Util
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.format.converter.ParquetMetadataConverter.{range, NO_FILTER}
import org.apache.parquet.hadoop.ParquetFileWriter.MAGIC
import org.apache.parquet.hadoop.metadata.{BlockMetaData, ColumnChunkMetaData, ColumnPath, CompressionCodecName, FileMetaData, ParquetMetadata}
import org.apache.parquet.io.{DelegatingSeekableInputStream, InputFile, SeekableInputStream}
import org.apache.parquet.schema.MessageTypeParser
import org.scalatest.funsuite.AnyFunSuite

class ParquetFooterReaderSuite extends AnyFunSuite {
  // Like the scan's framed buffer, this contains the footer without the original data pages.
  private val framedFooter = {
    val schema = MessageTypeParser.parseMessageType("message test { required int64 id; }")
    val primitive = schema.getType(0).asPrimitiveType()
    def block(start: Long, rows: Long): BlockMetaData = {
      val result = new BlockMetaData()
      result.addColumn(ColumnChunkMetaData.get(ColumnPath.get("id"), primitive,
        CompressionCodecName.UNCOMPRESSED, null, Collections.singleton(Encoding.PLAIN),
        Statistics.createStats(primitive), start, 0L, rows, 64L, 64L))
      result.setRowCount(rows)
      result.setTotalByteSize(64L)
      result
    }
    val metadata = new ParquetMetadata(
      new FileMetaData(schema, Collections.emptyMap[String, String](), "test"),
      Arrays.asList(block(100L, 3L), block(200L, 7L)))
    val out = new ByteArrayOutputStream()
    out.write(MAGIC)
    Util.writeFileMetaData(new ParquetMetadataConverter().toParquetMetadata(1, metadata), out)
    BytesUtils.writeIntLittleEndian(out, out.size() - MAGIC.length)
    out.write(MAGIC)
    out.toByteArray
  }

  private class TrackedInput(failSeek: Boolean = false) extends InputFile {
    val closes = new AtomicInteger()
    override def getLength: Long = framedFooter.length
    override def newStream(): SeekableInputStream = {
      val bytes = new ByteArrayInputStream(framedFooter)
      new DelegatingSeekableInputStream(bytes) {
        override def getPos: Long = framedFooter.length - bytes.available()
        override def seek(offset: Long): Unit = {
          if (failSeek) throw new IOException("Injected footer seek failure")
          bytes.reset()
          require(bytes.skip(offset) == offset)
        }
        override def close(): Unit = {
          super.close()
          closes.incrementAndGet()
        }
      }
    }
  }

  private val cases = Seq(
    range(0L, 200L) -> Seq(3L),
    range(200L, 300L) -> Seq(7L),
    range(300L, 400L) -> Seq.empty[Long],
    NO_FILTER -> Seq(3L, 7L))

  test("alternating split ranges and unfiltered reads replace the previous filter") {
    val reader = new FooterReader()
    val input = new TrackedInput()
    (cases ++ cases.reverse).foreach { case (filter, expected) =>
      val blocks = reader.read(input, filter).getBlocks
      assert(blocks.asScala.map(_.getRowCount) == expected)
    }
    assert(input.closes.get() == 2 * cases.size)
  }

  test("concurrent footer reads on one handler use independent split ranges") {
    val reader = new FooterReader()
    val input = new TrackedInput()
    val pool = ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(cases.size))
    val barrier = new CyclicBarrier(cases.size)
    val rounds = 16
    try {
      val tasks = cases.map { case (filter, expected) =>
        Future {
          for (_ <- 0 until rounds) {
            barrier.await(30, TimeUnit.SECONDS)
            val blocks = reader.read(input, filter).getBlocks
            assert(blocks.asScala.map(_.getRowCount) == expected)
          }
        }(pool)
      }
      tasks.foreach(Await.result(_, 60.seconds))
      assert(input.closes.get() == rounds * cases.size)
    } finally {
      pool.shutdownNow()
    }
  }

  test("a failed footer read closes the stream and leaves the reader usable") {
    val reader = new FooterReader()
    val broken = new TrackedInput(failSeek = true)
    val failure = intercept[IOException](reader.read(broken, range(0L, 200L)))
    assert(failure.getMessage == "Injected footer seek failure")
    assert(broken.closes.get() == 1)
    val next = new TrackedInput()
    assert(reader.read(next, NO_FILTER).getBlocks.asScala.map(_.getRowCount) == Seq(3L, 7L))
    assert(next.closes.get() == 1)
  }
}
