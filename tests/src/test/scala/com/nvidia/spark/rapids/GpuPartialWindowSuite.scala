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

import ai.rapids.cudf.{Rmm, Table}
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.RapidsPluginImplicits._
import com.nvidia.spark.rapids.jni.RmmSpark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Final, Partial, PartialMerge}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.rapids.aggregate.{GpuAggregateExpression, GpuAggregateFunction,
  GpuBasicMax, GpuBasicMin, GpuBasicSum, GpuCount}
import org.apache.spark.sql.rapids.execution.TrampolineUtil
import org.apache.spark.sql.rapids.metrics.source.MockTaskContext
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.ColumnarBatch

class GpuPartialWindowSuite extends RmmSparkRetrySuiteBase {
  private val first = AttributeReference("first", IntegerType)()
  private val second = AttributeReference("second", IntegerType)()
  private val value = AttributeReference("v", IntegerType)()
  private val keys = Seq(first, second)
  private val attrs = Seq(value, second, first)
  private val high = 2L << 30

  private def partial(fn: GpuAggregateFunction): GpuAggregateExpression =
    GpuAggregateExpression(fn, Partial, isDistinct = false, None, NamedExpression.newExprId)

  private val count = partial(GpuCount(Seq(value)))
  private val sum = partial(GpuBasicSum(value, LongType, failOnErrorOverride = false))
  private val functions = Seq(count, sum, partial(GpuBasicMin(value)), partial(GpuBasicMax(value)),
    partial(GpuCount(Seq(GpuLiteral(1, IntegerType)))))

  test("the strategy is opt-in and validates the configured mode") {
    val conf = new SQLConf()
    val setting = RapidsConf.PARTIAL_WINDOW_MODE
    assertResult("sort")(setting.get(conf))
    conf.setConfString(setting.key, "AUTO")
    assertResult("auto")(setting.get(conf))
    conf.setConfString(setting.key, "unknown")
    intercept[IllegalArgumentException](setting.get(conf))
  }

  test("window budget takes a quarter of positive headroom up to 384 MiB") {
    assertResult(0L)(GpuPartialWindow.budget(Long.MinValue))
    assertResult(0L)(GpuPartialWindow.budget(0L))
    assertResult(1L)(GpuPartialWindow.budget(7L))
    assertResult(128L << 20)(GpuPartialWindow.budget(512L << 20))
    assertResult(384L << 20)(GpuPartialWindow.budget(Long.MaxValue))
  }

  test("only supported integer attributes and mergeable plain partials qualify") {
    def eligible(aggs: Seq[GpuAggregateExpression]): Boolean =
      GpuPartialWindow.supported(keys, aggs, attrs)

    assert(eligible(functions))
    val wide = AttributeReference("wide", LongType)()
    val sumLong = partial(GpuBasicSum(wide, LongType, failOnErrorOverride = false))
    assert(GpuPartialWindow.supported(keys, Seq(sumLong), attrs :+ wide))
    assert(!eligible(Seq(sumLong)))
    assert(!GpuPartialWindow.supported(keys, functions, attrs.dropRight(1)))
    assert(!eligible(Seq(partial(GpuCount(Seq(GpuLiteral(null, IntegerType)))))))
    assert(!GpuPartialWindow.supported(Seq(first), functions, attrs))
    assert(!GpuPartialWindow.supported(Seq(first, wide), functions, attrs :+ wide))
    assert(!GpuPartialWindow.supported(Seq(Alias(first, "a")(), second), functions, attrs))
    val text = AttributeReference("text", StringType)()
    assert(!GpuPartialWindow.supported(keys, functions, attrs :+ text))
    assert(!eligible(Nil))
    assert(!eligible(Seq(count.copy(mode = Final))))
    assert(!eligible(Seq(sum, count.copy(mode = PartialMerge))))
    assert(!eligible(Seq(count.copy(isDistinct = true))))
    assert(!eligible(Seq(count.copy(filter = Some(GpuLiteral(true, BooleanType))))))
    assert(!eligible(Seq(partial(GpuCount(Seq(value, second))))))
    assert(!eligible(Seq(partial(GpuBasicSum(value, LongType, failOnErrorOverride = true)))))
    assert(!GpuPartialWindow.supported(keys, Seq(partial(GpuBasicMin(wide))), attrs :+ wide))
  }

  // Reorder the columns to exercise ordinal binding. Neither key alone identifies the group.
  private def batch(index: Int): ColumnarBatch = {
    val a = Seq[Integer](1, 1, 1, 1, null, null, -2, -2, null, null)
    val b = Seq[Integer](2, 2, 2, 3, 2, 2, null, null, null, null)
    val v = Seq[Integer](Int.MaxValue, 10 + index, null, null, 4, -6, Int.MinValue, -1, null, null)
    withResource(new Table.TestBuilder().column(v: _*).column(b: _*).column(a: _*).build()) { t =>
      GpuColumnVector.from(t, attrs.map(_.dataType).toArray)
    }
  }

  private def counters = Seq("NUM_WINDOW_BATCHES", "NUM_STREAM_WINDOWS", "NUM_DENSE_WINDOWS",
    "NUM_PARTITION_WINDOWS", "NUM_HASH_WINDOWS", "NUM_FUSED_WINDOWS", "NUM_WINDOW_FALLBACKS")
    .map(k => k -> new LocalGpuMetric).toMap

  private def newMetrics(): GpuHashAggregateMetrics =
    GpuHashAggregateMetrics(NoopMetric, NoopMetric, NoopMetric, NoopMetric,
      NoopMetric, NoopMetric, NoopMetric, NoopMetric, NoopMetric, new LocalGpuMetric,
      NoopMetric, NoopMetric, NoopMetric)

  private def window(input: Iterator[ColumnarBatch], mode: String, all: Map[String, GpuMetric],
      headroom: Long = high) = {
    val metrics = newMetrics()
    val helper = new AggHelper(attrs, keys, functions, forceMerge = false, new SQLConf(),
      isSorted = false, Map.empty[String, GpuMetric])
    GpuPartialWindow(input, helper, keys, functions, attrs, metrics, all, mode, () => headroom)
  }

  private type Key = (Option[Int], Option[Int])
  private type Buffer = (Long, Option[Long], Option[Int], Option[Int], Long)

  private def read(batch: SpillableColumnarBatch): Seq[(Key, Buffer)] = {
    withResource(batch.getColumnarBatch()) { cb =>
      assertResult(Seq(IntegerType, IntegerType, LongType, LongType, IntegerType, IntegerType,
        LongType))(GpuColumnVector.extractTypes(cb).toList)
      withResource(GpuColumnVector.extractBases(cb).safeMap(_.copyToHost())) { h =>
        (0 until cb.numRows()).map { i =>
          def int(j: Int): Option[Int] = if (h(j).isNull(i)) None else Some(h(j).getInt(i))
          assert(!h(2).isNull(i) && !h(6).isNull(i))
          val countValid = h(2).getLong(i)
          assert((3 to 5).forall(j => h(j).isNull(i) == (countValid == 0)))
          val total = if (h(3).isNull(i)) None else Some(h(3).getLong(i))
          (int(0), int(1)) -> ((countValid, total, int(4), int(5), h(6).getLong(i)))
        }
      }
    }
  }

  // Merge the buffers independently on the host. A fallback may emit multiple rows per group.
  private def verify(input: Iterator[SpillableColumnarBatch], batches: Int): Unit = {
    val rows = input.flatMap(sb => withResource(sb)(read)).toList
    val merged = rows.groupBy(_._1).map { case (key, pairs) =>
      val b = pairs.map(_._2)
      val total = b.flatMap(_._2)
      val values: Buffer = (b.map(_._1).sum, if (total.isEmpty) None else Some(total.sum),
        b.flatMap(_._3).sorted.headOption, b.flatMap(_._4).sorted.lastOption,
        b.map(_._5).sum)
      key -> values
    }
    val n = batches.toLong
    val expected = Map[Key, Buffer](
      (Some(1), Some(2)) -> ((2 * n, Some(n * (Int.MaxValue.toLong + 10) + n * (n - 1) / 2),
        Some(10), Some(Int.MaxValue), 3 * n)),
      (Some(1), Some(3)) -> ((0L, None, None, None, n)),
      (None, Some(2)) -> ((2 * n, Some(-2 * n), Some(-6), Some(4), 2 * n)),
      (Some(-2), None) -> ((2 * n, Some(n * (Int.MinValue.toLong - 1)),
        Some(Int.MinValue), Some(-1), 2 * n)),
      (None, None) -> ((0L, None, None, None, 2 * n)))
    assertResult(expected)(merged)
  }

  for (mode <- Seq("hash", "unfused", "partition", "auto", "dense", "stream")) {
    test(s"$mode preserves composite null keys, all-null groups and widened sums") {
      val before = Rmm.getTotalBytesAllocated
      val all = counters
      withResource(window(Iterator.range(0, 7).map(batch), mode, all))(verify(_, 7))
      if (mode == "hash") assert(all("NUM_FUSED_WINDOWS").value > 0)
      if (mode == "unfused") assertResult(0L)(all("NUM_FUSED_WINDOWS").value)
      if (mode == "partition") assert(all("NUM_PARTITION_WINDOWS").value > 0)
      assertResult(before)(Rmm.getTotalBytesAllocated)
    }
  }

  test("an oversized next batch stays queued and each window gets a fresh budget") {
    val before = Rmm.getTotalBytesAllocated
    val all = counters
    // Three ten-row batches fit, but the fourth must become the next window's first batch.
    val headroom = 4L * 30 * (64 + 2 * 12 + 24 * functions.size)
    withResource(window(Iterator.range(0, 8).map(batch), "hash", all, headroom))(verify(_, 8))
    assertResult(8L)(all("NUM_WINDOW_BATCHES").value)
    assertResult(3L)(all("NUM_HASH_WINDOWS").value)
    assertResult(0L)(all("NUM_WINDOW_FALLBACKS").value)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  test("task completion releases pre-split pieces after an early stop") {
    val before = Rmm.getTotalBytesAllocated
    SparkSession.builder().master("local[1]").appName("GpuPartialWindowSuite").getOrCreate()
    val context = new MockTaskContext(taskAttemptId = 1, partitionId = 0)
    TrampolineUtil.setTaskContext(context)
    try {
      val pieces = new AbstractProjectSplitIterator(Iterator(batch(0)), NoopMetric, NoopMetric) {
        override def calcNumSplits(cb: ColumnarBatch): Int = 3
      }
      withResource(pieces.next())(cb => assertResult(4)(cb.numRows()))
      assert(pieces.hasNext)
      context.markTaskComplete()
      assert(!pieces.hasNext)
      assertResult(before)(Rmm.getTotalBytesAllocated)
    } finally {
      TrampolineUtil.unsetTaskContext()
      ScalableTaskCompletion.reset()
    }
  }

  test("zero headroom falls back without losing rows or double counting") {
    val before = Rmm.getTotalBytesAllocated
    val all = counters
    withResource(window(Iterator.range(0, 3).map(batch), "hash", all, 0L))(verify(_, 3))
    assertResult(0L)(all("NUM_HASH_WINDOWS").value)
    assertResult(1L)(all("NUM_WINDOW_FALLBACKS").value)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  test("a full window followed by a single batch merges correctly across the fallback") {
    val before = Rmm.getTotalBytesAllocated
    val all = counters
    withResource(window(Iterator.range(0, 17).map(batch), "hash", all))(verify(_, 17))
    assertResult(16L)(all("NUM_WINDOW_BATCHES").value)
    assertResult(1L)(all("NUM_WINDOW_FALLBACKS").value)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  for (kind <- Seq("normal", "budget", "split")) {
    test(s"merge adjacent partial buffers including a tail with $kind admission") {
      val before = Rmm.getTotalBytesAllocated
      val merged = new LocalGpuMetric
      val input = window(Iterator.range(0, 17).map(batch), "hash", counters)
      withResource(input) { batches =>
        // Construct the two complete partials before the injection to target the concat.
        val partials = batches.toVector
        assertResult(2)(partials.size)
        val out = GpuPartialWindow.mergeAdjacent(partials.iterator,
          new AggHelper(attrs, keys, functions, forceMerge = true, new SQLConf(),
            isSorted = false, Map.empty[String, GpuMetric]), newMetrics(), merged,
          () => if (kind == "budget") 0L else high)
        val tid = RmmSpark.getCurrentThreadId
        if (kind == "split") {
          RmmSpark.forceSplitAndRetryOOM(tid, 1, RmmSpark.OomInjectionType.GPU.ordinal, 0)
        }
        try {
          verify(out, 17)
        } finally {
          RmmSpark.forceSplitAndRetryOOM(tid, 0)
        }
        assertResult(if (kind == "normal") 1L else 0L)(merged.value)
      }
      assertResult(before)(Rmm.getTotalBytesAllocated)
    }
  }

  test("empty input and early close leave no outstanding GPU batches") {
    val before = Rmm.getTotalBytesAllocated
    withResource(window(Iterator.empty, "hash", counters))(it => assert(!it.hasNext))
    var fetched = 0
    val input = Iterator.range(0, 100).map { i =>
      fetched += 1
      batch(i)
    }
    withResource(window(input, "partition", counters)) { it =>
      assert(it.hasNext)
      withResource(it.next())(sb => assert(sb.numRows() > 0))
      assert(fetched < 100)
    }
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  for (split <- Seq(false, true)) {
    val kind = if (split) "SplitAndRetryOOM" else "RetryOOM"
    test(s"$kind during a hash window contributes each input row exactly once") {
      val before = Rmm.getTotalBytesAllocated
      // Allocate inputs first to target the window's own GPU operations.
      withResource((0 until 4).safeMap(batch)) { held =>
        val input = held.iterator.map(cb => GpuColumnVector.incRefCounts(cb))
        val tid = RmmSpark.getCurrentThreadId
        val gpu = RmmSpark.OomInjectionType.GPU.ordinal
        val task = 1L
        RmmSpark.getAndResetNumRetryThrow(task)
        RmmSpark.getAndResetNumSplitRetryThrow(task)
        try {
          if (split) RmmSpark.forceSplitAndRetryOOM(tid, 1, gpu, 0)
          else RmmSpark.forceRetryOOM(tid, 1, gpu, 0)
          withResource(window(input, "hash", counters))(verify(_, 4))
        } finally {
          RmmSpark.forceRetryOOM(tid, 0)
          RmmSpark.forceSplitAndRetryOOM(tid, 0)
        }
        if (split) assertResult(1L)(RmmSpark.getAndResetNumSplitRetryThrow(task))
        else assertResult(1L)(RmmSpark.getAndResetNumRetryThrow(task))
      }
      assertResult(before)(Rmm.getTotalBytesAllocated)
    }
  }
}
