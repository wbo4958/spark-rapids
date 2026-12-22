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

package com.nvidia.spark.rapids

import java.io.{ByteArrayInputStream, DataInputStream}
import java.nio.ByteBuffer

import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.jni.kudo.KudoTableHeader
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.vectorized.ColumnarBatch

/** Exercise admission and lookahead using real Kudo headers without allocating GPU buffers. */
class KudoGpuBatchBudgetSuite extends AnyFunSuite {
  private val gpuRead = CoalesceReadOption(kudoEnabled = true,
    kudoMode = RapidsConf.ShuffleKudoMode.GPU, useAsync = false)

  private def fragment(id: Int, columns: Int, bytes: Int, rows: Int = 1): ColumnarBatch = {
    // The Kudo header includes a bit for each flattened column. Use its row offset as an ID.
    val buf = ByteBuffer.allocate(KudoTableHeader.getSerializedSize((columns + 7) / 8))
    buf.putInt(0x4B554430).putInt(id).putInt(rows) // KUD0, row offset, row count
    buf.putInt(0).putInt(0).putInt(bytes).putInt(columns)
    withResource(new DataInputStream(new ByteArrayInputStream(buf.array()))) { in =>
      KudoSerializedTableColumn.from(KudoTableHeader.readFrom(in).get(), null)
    }
  }

  private class BufferedTables(input: Iterator[ColumnarBatch], target: Long, floor: Long = 1L)
      extends KudoGpuShuffleCoalesceIterator(input, target, Array.empty,
        readOption = gpuRead, minSplitSize = floor) {
    var freeBytes: Long = 0L
    var snapshots: Int = 0
    override protected def poolHeadroom: Long = {
      snapshots += 1
      freeBytes
    }

    def nextIds(): Seq[Int] = {
      bufferNextBatch()
      withResource(extractAndUpdateBatch()) { tables =>
        tables.iterator.map(_.spillableKudoTable.header.getOffset).toList
      }
    }
  }

  // 256 columns give a 60-byte header. Each table has 72 bytes of scratch per column and
  // one 8-byte offset. One additional offset terminates the group.
  private val twoWideTables = 2L * (256 * 72 + 60 + 8) + 8
  private def wideFragments = (1 to 5).iterator.map(id => fragment(id, 256, 1024))

  test("an exact metadata fit preserves the next fragment once and in order") {
    withResource(new BufferedTables(wideFragments, 8 * twoWideTables)) { it =>
      assert(it.nextIds() == Seq(1, 2))
      assert(it.nextIds() == Seq(3, 4))
      assert(it.nextIds() == Seq(5))
      assert(!it.hasNext)
    }
  }

  test("headroom relaxes the budget once per batch and is reevaluated after lookahead") {
    val target = 8 * twoWideTables
    val input = (1 to 8).iterator.map(id => fragment(id, 256, 1024))
    withResource(new BufferedTables(input, target)) { it =>
      it.freeBytes = 16 * (2 * twoWideTables)
      assert(it.nextIds() == Seq(1, 2, 3, 4))
      assert(it.snapshots == 1)
      it.freeBytes = 0L
      assert(it.nextIds() == Seq(5, 6))
      assert(it.snapshots == 2)
      assert(it.nextIds() == Seq(7, 8))
      assert(it.snapshots == 2)
    }
  }

  test("headroom can expand the metadata budget only up to the target") {
    withResource(new BufferedTables(wideFragments, twoWideTables)) { it =>
      it.freeBytes = Long.MaxValue
      assert(it.nextIds() == Seq(1, 2))
      assert(it.snapshots == 1)
    }
  }

  test("one byte over budget still admits the first table and respects the retry floor") {
    val target = 8 * (twoWideTables - 1)
    withResource(new BufferedTables(wideFragments, target)) { it =>
      assert(it.nextIds() == Seq(1))
      assert(it.nextIds() == Seq(2))
    }
    withResource(new BufferedTables(wideFragments, target, floor = twoWideTables)) { it =>
      assert(it.nextIds() == Seq(1, 2))
    }
    // A retry floor larger than the target never relaxes the original payload limit.
    withResource(new BufferedTables(wideFragments, 2048, floor = twoWideTables * 2)) { it =>
      assert(it.nextIds() == Seq(1, 2))
      assert(it.nextIds() == Seq(3, 4))
      assert(it.nextIds() == Seq(5))
      assert(it.snapshots == 0)
    }
  }

  test("host admission remains payload based for the same wide headers") {
    class HostTables extends KudoHostShuffleCoalesceIterator(wideFragments, 8 * twoWideTables,
        Array.empty, readOption = gpuRead.copy(kudoMode = RapidsConf.ShuffleKudoMode.CPU),
        minSplitSize = 1L) {
      def countBuffered(): Int = {
        bufferNextBatch()
        numTablesInBatch
      }
    }
    withResource(new HostTables) { it =>
      assert(it.countBuffered() == 5)
    }
  }

  test("payload limits still apply and an oversized fragment makes progress") {
    val input = Iterator(5000, 2048, 2048, 64).zipWithIndex.map {
      case (bytes, id) => fragment(id, 1, bytes)
    }
    withResource(new BufferedTables(input, 4096)) { it =>
      assert(it.nextIds() == Seq(0))
      assert(it.nextIds() == Seq(1, 2))
      assert(it.nextIds() == Seq(3))
      assert(!it.hasNext)
    }
  }

  test("row-count-only tables skip metadata checks and retain the row limit") {
    val input = Iterator(0, Int.MaxValue - 1, 1, 1).zipWithIndex.map {
      case (rows, id) => fragment(id, 0, 0, rows)
    }
    withResource(new BufferedTables(input, 1)) { it =>
      assert(it.nextIds() == Seq(1, 2))
      assert(it.nextIds() == Seq(3))
      assert(!it.hasNext)
    }
  }
}
