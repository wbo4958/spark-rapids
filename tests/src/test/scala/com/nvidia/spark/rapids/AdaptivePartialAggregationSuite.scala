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

import ai.rapids.cudf.{DType, Rmm, Table}
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.jni.RmmSpark

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Complete, Final, Partial, PartialMerge}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.rapids.aggregate.{GpuAggregateExpression, GpuAggregateFunction,
  GpuBasicMax, GpuBasicMin, GpuBasicSum, GpuCount}
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.ColumnarBatch

class AdaptivePartialAggregationSuite extends RmmSparkRetrySuiteBase {
  private val key = AttributeReference("k", IntegerType)()
  private val value = AttributeReference("v", IntegerType)()

  private def partial(fn: GpuAggregateFunction): GpuAggregateExpression =
    GpuAggregateExpression(fn, Partial, isDistinct = false, None, NamedExpression.newExprId)

  private val count = partial(GpuCount(Seq(value)))
  private val sum = partial(GpuBasicSum(value, LongType, failOnErrorOverride = false))
  private val functions = Seq(count, sum, partial(GpuBasicMin(value)), partial(GpuBasicMax(value)),
    partial(GpuCount(Seq(GpuLiteral(1, IntegerType)))))

  private def policy(
      metric: GpuMetric = NoopMetric,
      ratio: Double = 0.85,
      aggs: Seq[GpuAggregateExpression] = functions): AdaptivePartialAggregation =
    AdaptivePartialAggregation.create(Seq(key), aggs, allowDuplicates = true, ratio, metric).get

  private def prime(p: AdaptivePartialAggregation): Unit = {
    p.skipMerge()
    p.record(50000, 50000, bypassed = false)
    p.record(50000, 50000, bypassed = false)
    assert(p.shouldBypass)
  }

  test("only eligible grouped partial stages can emit singleton buffers") {
    def eligible(
        aggs: Seq[GpuAggregateExpression] = functions,
        keys: Seq[NamedExpression] = Seq(key),
        duplicates: Boolean = true,
        ratio: Double = 0.85): Boolean =
      AdaptivePartialAggregation.create(keys, aggs, duplicates, ratio, NoopMetric).isDefined

    assert(eligible())
    assert(!eligible(keys = Nil))
    assert(!eligible(aggs = Nil))
    assert(!eligible(duplicates = false))
    assert(!eligible(ratio = 1.0))
    assert(!eligible(keys = Seq(AttributeReference("text", StringType)())))
    Seq(PartialMerge, Final, Complete).foreach { mode =>
      assert(!eligible(Seq(count.copy(mode = mode))))
      assert(!eligible(Seq(sum, count.copy(mode = mode))))
    }
    assert(!eligible(Seq(count.copy(isDistinct = true))))
    assert(!eligible(Seq(count.copy(filter = Some(GpuLiteral(true, BooleanType))))))
    assert(!eligible(Seq(partial(GpuCount(Seq(key, value))))))
    assert(!eligible(Seq(partial(GpuBasicSum(value, LongType, failOnErrorOverride = true)))))
    assert(!eligible(Seq(partial(GpuBasicMax(AttributeReference("d", DoubleType)())))))
    assert(!eligible(Seq(partial(GpuBasicMin(AttributeReference("n", DecimalType(9, 2))())))))
  }

  test("require the merge opt-out, enough rows and two nonempty observations") {
    val p = policy()
    p.record(50000, 47500, bypassed = false)
    p.record(50000, 47500, bypassed = false)
    assert(!p.shouldBypass)
    p.skipMerge()
    assert(p.shouldBypass)

    val small = policy()
    small.skipMerge()
    small.record(50000, 50000, bypassed = false)
    small.record(49999, 49999, bypassed = false)
    assert(!small.shouldBypass)

    val large = policy()
    large.skipMerge()
    large.record(100000, 100000, bypassed = false)
    large.record(0, 0, bypassed = false)
    assert(!large.shouldBypass)
    large.record(1, 1, bypassed = false)
    assert(large.shouldBypass)
  }

  test("respect the higher of the configured threshold and the retention floor") {
    Seq(0.85 -> 47500, 0.98 -> 49000).foreach { case (ratio, boundary) =>
      val p = policy(ratio = ratio)
      p.skipMerge()
      p.record(50000, boundary - 1, bypassed = false)
      p.record(50000, boundary, bypassed = false)
      assert(!p.shouldBypass)
      p.record(50000, boundary, bypassed = false)
      assert(p.shouldBypass)
    }
  }

  test("periodic grouping restores aggregation when the key distribution changes") {
    val rows = new LocalGpuMetric
    val p = policy(rows)
    prime(p)
    p.record(0, 0, bypassed = true)
    assert(p.shouldBypass)
    p.record(100, 100, bypassed = true)
    assert(!p.shouldBypass)
    p.record(50000, 50000, bypassed = false)
    for (_ <- 1 to 3) {
      assert(p.shouldBypass)
      p.record(100, 100, bypassed = true)
    }
    assert(!p.shouldBypass)
    p.record(50000, 10, bypassed = false)
    p.record(50000, 50000, bypassed = false)
    assert(!p.shouldBypass)
    p.record(50000, 50000, bypassed = false)
    assert(p.shouldBypass)
    assertResult(400L)(rows.value)
  }

  test("a low-cardinality prefix restores normal grouping before emitting a large batch") {
    val before = Rmm.getTotalBytesAllocated
    val rows = new LocalGpuMetric
    val p = policy(rows)
    prime(p)
    val m = metrics
    val repeated = Array.tabulate(4096)(i => Int.box(i % 32))
    withResource(new Table.TestBuilder().column(repeated: _*).column(repeated: _*).build()) { t =>
      val cb = GpuColumnVector.from(t, Array[DataType](IntegerType, IntegerType))
      val first = GpuAggFirstPassIterator(Iterator.single(cb), helper(), m, Some(p))
      withResource(first.next()) { result =>
        assertResult(32)(result.numRows())
        assert(readRows(result).forall(r => r._2 == 128L && r._6 == 128L))
      }
      assert(!first.hasNext)
    }
    assert(!p.shouldBypass)
    assertResult(0L)(rows.value)
    assertResult(1L)(m.numAggOps.value)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  test("the prefix check uses the whole key for a composite group") {
    val p = AdaptivePartialAggregation.create(Seq(key, value), functions, true,
      0.85, NoopMetric).get
    val constant = Array.fill(2048)(Int.box(1))
    val distinct = Array.tabulate(2048)(Int.box)
    withResource(new Table.TestBuilder().column(constant: _*).column(distinct: _*).build()) { t =>
      withResource(GpuColumnVector.from(t, Array[DataType](IntegerType, IntegerType))) { cb =>
        assert(p.sampleRetainsKeys(cb))
      }
    }
  }

  private def metrics: GpuHashAggregateMetrics =
    GpuHashAggregateMetrics(NoopMetric, NoopMetric, NoopMetric, NoopMetric, NoopMetric,
      NoopMetric, NoopMetric, NoopMetric, NoopMetric, new LocalGpuMetric, NoopMetric,
      NoopMetric, NoopMetric)

  private def helper(merge: Boolean = false, aggs: Seq[GpuAggregateExpression] = functions) =
    new AggHelper(Seq(key, value), Seq(key), aggs, forceMerge = merge, new SQLConf(),
      isSorted = false, Map.empty[String, GpuMetric])

  // Both halves have repeated keys. The null key has non-null values and key 2 only has nulls.
  private val keys = Seq[Integer](1, 1, null, 2, 1, 1, null, 2)
  private val values = Seq[Integer](Int.MaxValue, null, 4, null, 10, -1, -6, null)
  private def input(): ColumnarBatch =
    withResource(new Table.TestBuilder().column(keys: _*).column(values: _*).build()) { t =>
      GpuColumnVector.from(t, Array[DataType](IntegerType, IntegerType))
    }

  private type Row = (Option[Int], Long, Option[Long], Option[Int], Option[Int], Long)
  private def singletons: Seq[Row] = keys.zip(values).map { case (k, v) =>
    val n = Option(v).map(_.intValue())
    (Option(k).map(_.intValue()), n.size.toLong, n.map(_.toLong), n, n, 1L)
  }

  private def readRows(batch: SpillableColumnarBatch): Seq[Row] = {
    withResource(batch.getColumnarBatch()) { cb =>
      val bases = GpuColumnVector.extractBases(cb)
      assertResult(Seq(IntegerType, LongType, LongType, IntegerType, IntegerType, LongType))(
        GpuColumnVector.extractTypes(cb).toList)
      assertResult(Seq(DType.INT32, DType.INT64, DType.INT64, DType.INT32, DType.INT32,
        DType.INT64))(bases.map(_.getType).toList)
      withResource(bases.map(_.copyToHost())) { host =>
        assert(host(1).getNullCount == 0 && host(5).getNullCount == 0)
        (0 until cb.numRows()).map { i =>
          def int(col: Int) = if (host(col).isNull(i)) None else Some(host(col).getInt(i))
          val total = if (host(2).isNull(i)) None else Some(host(2).getLong(i))
          (int(0), host(1).getLong(i), total, int(3), int(4), host(5).getLong(i))
        }
      }
    }
  }

  test("singletons preserve null counts, widened sums and repeated keys through a merge") {
    val before = Rmm.getTotalBytesAllocated
    val rows = new LocalGpuMetric
    val p = policy(rows)
    prime(p)
    val m = metrics
    val first = GpuAggFirstPassIterator(Iterator.single(input()), helper(), m, Some(p))
    withResource(first.next()) { partials =>
      assertResult(singletons)(readRows(partials))
      assertResult(0L)(m.numAggOps.value)
      assertResult(keys.length.toLong)(rows.value)
      withResource(GpuAggregateIterator.computeAggregateAndClose(
          m, partials.getColumnarBatch(), helper(merge = true))) { merged =>
        val expected: Set[Row] = Set(
          (Some(1), 3L, Some(Int.MaxValue.toLong + 9), Some(-1), Some(Int.MaxValue), 4L),
          (None, 2L, Some(-2L), Some(-6), Some(4), 2L),
          (Some(2), 0L, None, None, None, 2L))
        assertResult(expected.size)(merged.numRows())
        assertResult(expected)(readRows(merged).toSet)
      }
    }
    assert(!first.hasNext)
    assertResult(1L)(m.numAggOps.value)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  test("without counts the projected columns remain valid after their input is closed") {
    val before = Rmm.getTotalBytesAllocated
    val p = policy(aggs = Seq(sum))
    prime(p)
    val m = metrics
    val first = GpuAggFirstPassIterator(Iterator.single(input()), helper(aggs = Seq(sum)),
      m, Some(p))
    withResource(first.next()) { batch =>
      withResource(batch.getColumnarBatch()) { cb =>
        withResource(GpuColumnVector.extractBases(cb)(1).copyToHost()) { h =>
          assertResult(keys.length)(cb.numRows())
          assertResult(Int.MaxValue.toLong)(h.getLong(0))
          assert(h.isNull(1))
        }
      }
    }
    assert(!first.hasNext)
    assertResult(0L)(m.numAggOps.value)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  for (split <- Seq(false, true)) {
    val kind = if (split) "SplitAndRetryOOM" else "RetryOOM"
    test(s"$kind during COUNT conversion records each successful row once") {
      val before = Rmm.getTotalBytesAllocated
      val rows = new LocalGpuMetric
      val p = policy(rows)
      prime(p)
      val h = helper()
      val m = metrics
      val projected = h.preProcess(input(), m)
      val attempts = h.aggregateWithoutCombine(m, Iterator.single(projected), Some(p))
      val tid = RmmSpark.getCurrentThreadId
      val gpu = RmmSpark.OomInjectionType.GPU.ordinal
      val taskId = 1L // RmmSparkRetrySuiteBase associates the current thread with this task.
      RmmSpark.getAndResetNumRetryThrow(taskId)
      RmmSpark.getAndResetNumSplitRetryThrow(taskId)
      val parts = try {
        if (split) RmmSpark.forceSplitAndRetryOOM(tid, 1, gpu, 0)
        else RmmSpark.forceRetryOOM(tid, 1, gpu, 0)
        h.postProcess(attempts, m).map(batch => withResource(batch)(readRows)).toList
      } finally {
        RmmSpark.forceRetryOOM(tid, 0)
        RmmSpark.forceSplitAndRetryOOM(tid, 0)
      }
      if (split) assertResult(1L)(RmmSpark.getAndResetNumSplitRetryThrow(taskId))
      else assertResult(1L)(RmmSpark.getAndResetNumRetryThrow(taskId))
      assertResult(if (split) 2 else 1)(parts.length)
      assertResult(singletons)(parts.flatten)
      assertResult(keys.length.toLong)(rows.value)
      assert(!p.shouldBypass)
      assertResult(0L)(m.numAggOps.value)
      assertResult(before)(Rmm.getTotalBytesAllocated)
    }
  }
}
