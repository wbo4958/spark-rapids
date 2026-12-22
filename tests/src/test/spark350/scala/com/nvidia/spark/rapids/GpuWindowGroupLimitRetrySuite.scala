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

/*** spark-rapids-shim-json-lines
{"spark":["350","400","420"],"carryForward":"all"}
{"spark":["400db173","410db183"],"carryForward":"none"}
spark-rapids-shim-json-lines ***/

package com.nvidia.spark.rapids

import scala.collection.mutable.ArrayBuffer

import ai.rapids.cudf.Table
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.jni.RmmSpark
import com.nvidia.spark.rapids.shims.{DenseRankFunction, GpuWindowGroupLimitExec, GpuWindowGroupLimitingIterator, RankFunction, RankFunctionType, RowNumberFunction}
import com.nvidia.spark.rapids.window.{GpuRank, GpuRowNumber}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Ascending, AttributeReference, Descending, ExprId, SortOrder}
import org.apache.spark.sql.execution.window.{Final, Partial}
import org.apache.spark.sql.types.{DataType, IntegerType, LongType}
import org.apache.spark.sql.vectorized.ColumnarBatch

/**
 * Split-and-retry tests for GpuWindowGroupLimitingIterator. A SplitAndRetryOOM must not drop
 * rows: all rows kept by the rank limit are produced exactly once, and every produced batch is
 * counted in the output metrics.
 * The default limit keeps all rows. Smaller limits exercise cross-batch state.
 */
class GpuWindowGroupLimitRetrySuite extends RmmSparkRetrySuiteBase {
  private val taskId = 1L

  override def beforeEach(): Unit = {
    super.beforeEach()
    // GpuSemaphore.acquireIfNecessary (reached from the iterators) needs a SparkEnv.
    SparkSession.builder.appName("retryRepro").master("local[1]").getOrCreate()
    resetRetryCounters()
  }

  override def afterEach(): Unit = {
    resetRetryCounters()
    super.afterEach()
  }

  private def resetRetryCounters(): Unit = {
    RmmSpark.getAndResetNumRetryThrow(taskId)
    RmmSpark.getAndResetNumSplitRetryThrow(taskId)
  }

  private val partRef = GpuBoundReference(0, IntegerType, nullable = true)(ExprId(0), "p")
  private val ordRef = GpuBoundReference(1, LongType, nullable = false)(ExprId(1), "o")

  private def buildBatch(parts: Seq[Int], ords: Seq[Long]): ColumnarBatch = {
    withResource(new Table.TestBuilder()
        .column(parts.map(Int.box): _*)
        .column(ords.map(Long.box): _*)
        .build()) { tbl =>
      GpuColumnVector.from(tbl, Array[DataType](IntegerType, LongType))
    }
  }

  /**
   * Runs body in a mock task that is completed at the end, so the task completion callbacks of
   * the retry framework close any pending split pieces. All input batches are built before body
   * runs, because the iterator reads its input outside of the retry block and a GPU allocation
   * there would consume the injected OOM. The batches that the iterator did not take are closed
   * at the end.
   */
  private def withInput[T](batches: (Seq[Int], Seq[Long])*)(
      body: Iterator[ColumnarBatch] => T): T = {
    TestUtils.withMockTaskContext(completesTask = true) {
      val built = ArrayBuffer[ColumnarBatch]()
      var taken = 0
      try {
        batches.foreach { case (p, o) => built += buildBatch(p, o) }
        body(new Iterator[ColumnarBatch] {
          override def hasNext: Boolean = taken < built.length
          override def next(): ColumnarBatch = {
            if (!hasNext) {
              throw new NoSuchElementException()
            }
            taken += 1
            built(taken - 1)
          }
        })
      } finally {
        built.drop(taken).foreach(_.close())
      }
    }
  }

  private class Harness(input: Iterator[ColumnarBatch], fn: RankFunctionType,
      partitioned: Boolean, limit: Int = 100, carry: Boolean = false) {
    val numOutputBatches = new LocalGpuMetric
    val numOutputRows = new LocalGpuMetric
    val it = new GpuWindowGroupLimitingIterator(input,
      if (partitioned) Seq(partRef) else Seq.empty,
      Seq(SortOrder(ordRef, Ascending)), fn, limit, numOutputBatches, numOutputRows, carry)
    val out = ArrayBuffer[Long]()
    var batchesSeen = 0

    def drainOne(): Unit = {
      withResource(it.next()) { b =>
        batchesSeen += 1
        withResource(b.column(1).asInstanceOf[GpuColumnVector].copyToHost()) { h =>
          (0 until h.getRowCount.toInt).foreach(i => out += h.getLong(i))
        }
      }
    }

    def drain(): Seq[Long] = {
      while (it.hasNext) {
        drainOne()
      }
      out.toSeq
    }

    def assertMetrics(): Unit = {
      assertResult(batchesSeen)(numOutputBatches.value)
      assertResult(out.length)(numOutputRows.value)
    }
  }

  private def inject(skip: Int): Unit = {
    RmmSpark.forceSplitAndRetryOOM(RmmSpark.getCurrentThreadId, 1,
      RmmSpark.OomInjectionType.GPU.ordinal, skip)
  }

  private def assertSplit(): Unit = {
    assert(RmmSpark.getAndResetNumSplitRetryThrow(taskId) >= 1, "the batch was not split")
  }

  private val b1 = (Seq(1, 1, 1, 2), Seq(1L, 2L, 3L, 1L))
  private val b2 = (Seq(2, 2, 3, 3), Seq(2L, 3L, 1L, 2L))
  // Without PARTITION BY the whole input is one group, sorted by the order column.
  private val u1 = (Seq(1, 1, 1, 1), Seq(1L, 2L, 3L, 4L))
  private val u2 = (Seq(1, 1, 1, 1), Seq(5L, 6L, 7L, 8L))

  test("only a partition-wide sort satisfying the complete partial row_number order can carry") {
    val p = AttributeReference("p", LongType)()
    val alias = GpuAlias(p, "o")()
    val o = alias.toAttribute
    val range = GpuRangeExec(0L, 10L, 1L, 1, Seq(p), 1024L)
    val child = GpuProjectExec(List(p, alias), range)()
    val order = Seq(SortOrder(o, Ascending))
    val full = SortOrder(p, Ascending) +: order
    val sorted = GpuSortExec(full, false, child, OutOfCoreSort)(full)
    val exec = GpuWindowGroupLimitExec(Seq(p), order, GpuRowNumber, 2, Partial, sorted)
    assert(exec.canCarryRowNumber)
    assert(!exec.copy(mode = Final).canCarryRowNumber)
    assert(!exec.copy(rankLikeFunction = GpuRank(Seq(o))).canCarryRowNumber)
    assert(!exec.copy(child = child).canCarryRowNumber)
    assert(!exec.copy(gpuOrderSpec = Seq(SortOrder(o, Descending))).canCarryRowNumber)
    val byBatch = GpuSortExec(full, false, child, SortEachBatch)(full)
    assert(!exec.copy(child = byBatch).canCarryRowNumber)
    val noGroups = GpuSortExec(order, false, child, OutOfCoreSort)(order)
    assert(exec.copy(gpuPartitionSpec = Seq.empty, child = noGroups).canCarryRowNumber)
  }

  test("row_number resumes a group, drops exhausted groups and keeps a fresh group") {
    val last = (Seq(1, 2, 2, 2), Seq(9L, 10L, 11L, 12L))
    withInput(u1, u2, last) { input =>
      val h = new Harness(input, RowNumberFunction, partitioned = true, limit = 2, carry = true)
      assertResult(Seq(1L, 2L, 10L, 11L))(h.drain())
      h.assertMetrics()
    }
  }

  test("row_number carries a null group across a one-row piece and an empty batch") {
    TestUtils.withMockTaskContext(completesTask = true) {
      val input = Seq(Seq(1L), Seq.empty[Long], Seq(2L, 3L), Seq(4L)).iterator.map { ords =>
        withResource(new Table.TestBuilder()
            .column(Seq.fill[Integer](ords.length)(null): _*)
            .column(ords.map(Long.box): _*)
            .build()) { tbl =>
          GpuColumnVector.from(tbl, Array[DataType](IntegerType, LongType))
        }
      }
      val h = new Harness(input, RowNumberFunction, partitioned = true, limit = 2, carry = true)
      assertResult(Seq(1L, 2L))(h.drain())
      h.assertMetrics()
    }
  }

  test("a batch with many groups resets the carry before the next long run") {
    val mixed = (Seq(1, 2, 3, 4), Seq(5L, 6L, 7L, 8L))
    val more = (Seq(4, 4), Seq(9L, 10L))
    val end = (Seq(4, 4), Seq(11L, 12L))
    withInput(u1, mixed, more, end) { input =>
      val h = new Harness(input, RowNumberFunction, partitioned = true, limit = 1, carry = true)
      // The partial stage conservatively emits one extra candidate (9) after the reset.
      // Carry resumes for the last piece, and the final window still selects 8 for group 4.
      assertResult(Seq(1L, 6L, 7L, 8L, 9L))(h.drain())
      h.assertMetrics()
    }
  }

  test("row_number commits carry once per successful retry piece") {
    withInput(u1, u2) { input =>
      val h = new Harness(input, RowNumberFunction, partitioned = true, limit = 5, carry = true)
      h.drainOne()
      inject(0)
      assertResult(Seq(1L, 2L, 3L, 4L, 5L))(h.drain())
      assertSplit()
      h.assertMetrics()
    }
  }

  test("closing row_number early releases the tail and pending split pieces") {
    withInput(u1, u2) { input =>
      val h = new Harness(input, RowNumberFunction, partitioned = true, limit = 1, carry = true)
      inject(0)
      h.drainOne()
      assertSplit()
      assert(h.it.hasNext)
      h.it.close()
      h.it.close()
      assert(!h.it.hasNext)
      h.assertMetrics()
    }
  }

  test("batch-only ordering keeps candidates from later batches") {
    withInput(u2, u1) { input =>
      val h = new Harness(input, RowNumberFunction, partitioned = true, limit = 1)
      assertResult(Seq(5L, 1L))(h.drain())
      h.assertMetrics()
    }
  }

  for {
    (fnName, fn) <- Seq[(String, RankFunctionType)](
      ("row_number", RowNumberFunction), ("rank", RankFunction),
      ("dense_rank", DenseRankFunction))
    (layout, partitioned, d1, d2) <- Seq(
      ("partitioned", true, b1, b2), ("unpartitioned", false, u1, u2))
  } {
    val name = s"$fnName $layout"

    test(s"baseline: $name no injection, 1 batch") {
      withInput(d1) { input =>
        val h = new Harness(input, fn, partitioned)
        assertResult(d1._2)(h.drain())
        h.assertMetrics()
      }
    }

    test(s"$name split of the only (= last) input batch must not drop rows") {
      withInput(d1) { input =>
        val h = new Harness(input, fn, partitioned)
        inject(0)
        assertResult(d1._2)(h.drain())
        assertSplit()
        assert(h.batchesSeen >= 2, "split pieces were not returned as separate batches")
        h.assertMetrics()
      }
    }

    test(s"$name split of the last of 2 input batches must not drop rows") {
      withInput(d1, d2) { input =>
        val h = new Harness(input, fn, partitioned)
        h.drainOne() // first batch, whole, no injection
        inject(0)
        assertResult(d1._2 ++ d2._2)(h.drain())
        assertSplit()
        h.assertMetrics()
      }
    }

    test(s"control: $name split of the FIRST of 2 input batches is recovered") {
      withInput(d1, d2) { input =>
        val h = new Harness(input, fn, partitioned)
        inject(0)
        assertResult(d1._2 ++ d2._2)(h.drain())
        assertSplit()
        h.assertMetrics()
      }
    }
  }
}
