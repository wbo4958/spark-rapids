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

import ai.rapids.cudf.{ColumnVector, Rmm, Table}
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.RapidsPluginImplicits._
import com.nvidia.spark.rapids.jni.RmmSpark

import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Final, Partial, PartialMerge}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.rapids.aggregate.{GpuAggregateExpression, GpuBasicSum, GpuCount}
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.ColumnarBatch

class CompositePartialSortSuite extends RmmSparkRetrySuiteBase {
  private val first = AttributeReference("first", IntegerType)()
  private val second = AttributeReference("second", IntegerType)()
  private val payload = AttributeReference("payload", IntegerType)()
  private val keys = Seq(first, second)
  private val count = GpuAggregateExpression(GpuCount(Seq(payload)), Partial,
    isDistinct = false, None, NamedExpression.newExprId)
  private val metrics = GpuHashAggregateMetrics(NoopMetric, NoopMetric, NoopMetric,
    NoopMetric, NoopMetric, NoopMetric, NoopMetric, NoopMetric, NoopMetric,
    NoopMetric, NoopMetric, NoopMetric, NoopMetric)
  private val n = 16384
  private val window = Seq(0, n, 0)
  private val repeated = window ++ window

  test("only compact pairs of distinct attributes and safe partial functions qualify") {
    def eligible(k: Seq[NamedExpression], a: Seq[GpuAggregateExpression] = Seq(count)) =
      CompositePartialSort.eligible(k, a)

    assert(eligible(keys))
    assert(eligible(Seq(first, AttributeReference("day", DateType)())))
    assert(eligible(Seq(first, AttributeReference("code", ShortType)())))
    assert(!eligible(Seq(first)))
    assert(!eligible(Seq(first, second, payload)))
    assert(!eligible(Seq(first, first.withName("renamed"))))
    assert(!eligible(Seq(first, Alias(second, "alias")())))
    assert(!eligible(Seq(first, AttributeReference("wide", LongType)())))
    assert(!eligible(Seq(first, AttributeReference("float", FloatType)())))
    assert(!eligible(Seq(first, AttributeReference("text", StringType)())))
    assert(!eligible(keys, Nil))
    assert(!eligible(keys, Seq(count.copy(mode = Final))))
    assert(!eligible(keys, Seq(count, count.copy(mode = PartialMerge))))
    assert(!eligible(keys, Seq(count.copy(isDistinct = true))))
    assert(!eligible(keys, Seq(count.copy(filter = Some(GpuLiteral(true, BooleanType))))))
    val ansiSum = GpuBasicSum(payload, LongType, failOnErrorOverride = true)
    assert(!eligible(keys, Seq(count.copy(origAggregateFunction = ansiSum))))
  }

  // Neither key alone is unique. The payload identifies the original row even when a later
  // batch repeats an earlier batch's key pairs. Lay out the two keys in reverse order.
  private def batch(index: Int, start: Int, rows: Int, distinct: Int): ColumnarBatch = {
    def column(f: Int => Int) = ColumnVector.fromInts(Array.tabulate(rows)(f): _*)
    withResource(column(i => index * rows + i)) { v =>
      withResource(column(i => (start + i % distinct) % 128 - 64)) { b =>
        withResource(column(i => (start + i % distinct) / 128 - 64)) { a =>
          withResource(new Table(v, b, a)) { table =>
            GpuColumnVector.from(table, Array.fill[DataType](3)(IntegerType))
          }
        }
      }
    }
  }

  private def project = GpuBindReferences.bindGpuReferencesTieredNoMetrics(
    keys, Seq(payload, second, first), new SQLConf())

  private def checkReplay(result: (GpuColumnarBatchIterator, Boolean),
      sorted: Boolean, batches: Int, rows: Int): Unit = {
    withResource(result._1) { replay =>
      assertResult(sorted)(result._2)
      for (index <- 0 until batches) {
        assert(replay.hasNext)
        withResource(replay.next()) { cb =>
          assertResult(rows)(cb.numRows())
          assertResult(3)(cb.numCols())
          withResource(GpuColumnVector.extractBases(cb)(0).copyToHost()) { host =>
            assert((0 until rows).forall(i => host.getInt(i) == index * rows + i))
          }
        }
      }
      assert(!replay.hasNext)
    }
  }

  private def check(starts: Seq[Int], sorted: Boolean, rows: Int = n,
      distinct: Seq[Int] = Nil, ratio: Double = 0.85): Unit = {
    val before = Rmm.getTotalBytesAllocated
    val input = starts.iterator.zipWithIndex.map { case (start, index) =>
      batch(index, start, rows, if (distinct.isEmpty) rows else distinct(index))
    }
    val result = CompositePartialSort.choose(input, project, ratio, metrics)
    checkReplay(result, sorted, starts.length, rows)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  test("a repeat in the third batch selects sort and replays the prefix before the tail") {
    check(repeated ++ Seq(2 * n, 3 * n), sorted = true)
    check(Seq(0, n, 2 * n, 0), sorted = false)
  }

  test("cross-batch reuse must save at least one quarter of the distinct pairs") {
    check(window ++ Seq(0, n, n + n / 4), sorted = true)
    check(window ++ Seq(0, n, n + n / 4 + 1), sorted = false)
  }

  test("low and mixed cardinalities keep hash even when batches share keys") {
    check(Seq(0, 0, 0), sorted = false, distinct = Seq(32, 32, 32))
    check(window, sorted = false, distinct = Seq(n, 32, n))
    check(repeated, sorted = false, ratio = 1.0)
    val most = Seq.fill(6)(n * 9 / 10)
    check(repeated, sorted = true, distinct = most)
    check(repeated, sorted = false, distinct = most, ratio = 0.95)
  }

  test("one promising window must be confirmed before sorting the partition") {
    check(window, sorted = false)
    check(repeated.take(5), sorted = false)
    check(repeated, sorted = false, distinct = Seq(n, n, n, n, 32, 32))
    check(window ++ Seq(0, n, 2 * n), sorted = false)
  }

  test("low cardinality stops the probe before fetching the next batch") {
    val before = Rmm.getTotalBytesAllocated
    var fetched = 0
    val input = repeated.iterator.map { start =>
      fetched += 1
      batch(fetched - 1, start, n, 32)
    }
    val result = CompositePartialSort.choose(input, project, 0.85, metrics)
    val probed = fetched
    checkReplay(result, false, repeated.length, n)
    assertResult(1)(probed)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  test("empty and short inputs retain all rows without sorting") {
    check(Nil, sorted = false)
    check(Seq(0), sorted = false)
    check(Seq(0, 0), sorted = false)
    check(repeated, sorted = false, rows = n - 1)
  }

  test("a unique prefix cannot hide a repetitive tail in the first large batch") {
    val starts = Seq(0, 65536, 0)
    check(starts ++ starts, sorted = false, rows = 98304, distinct = Seq.fill(6)(65536))
    check(starts ++ starts, sorted = false, rows = 98304,
      distinct = Seq(98304, 98304, 98304, 65536, 65536, 65536))
  }

  test("large batches with sustained high retention still use the bounded overlap sample") {
    val starts = Seq(0, 98304, 0)
    check(starts ++ starts, sorted = true, rows = 98304)
  }

  test("closing after one batch releases the remaining probe without reading the tail") {
    val before = Rmm.getTotalBytesAllocated
    var fetched = 0
    val input = (repeated :+ 0).iterator.map { start =>
      fetched += 1
      batch(fetched - 1, start, n, n)
    }
    val (replay, sorted) = CompositePartialSort.choose(input, project, 0.85, metrics)
    withResource(replay) { batches =>
      assert(sorted)
      withResource(batches.next())(cb => assertResult(n)(cb.numRows()))
    }
    assertResult(6)(fetched)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  for (split <- Seq(false, true)) {
    val kind = if (split) "SplitAndRetryOOM" else "RetryOOM"
    test(s"$kind during the key probe preserves the entire input") {
      val before = Rmm.getTotalBytesAllocated
      // Allocate input before injecting the failure so that only the probe can consume it.
      withResource(repeated.zipWithIndex.safeMap { case (start, i) =>
        batch(i, start, n, n)
      }) { batches =>
        val input = batches.iterator.map(cb => GpuColumnVector.incRefCounts(cb))
        val grouping = project
        val tid = RmmSpark.getCurrentThreadId
        val gpu = RmmSpark.OomInjectionType.GPU.ordinal
        val taskId = 1L
        RmmSpark.getAndResetNumRetryThrow(taskId)
        RmmSpark.getAndResetNumSplitRetryThrow(taskId)
        val result = try {
          if (split) RmmSpark.forceSplitAndRetryOOM(tid, 1, gpu, 0)
          else RmmSpark.forceRetryOOM(tid, 1, gpu, 0)
          CompositePartialSort.choose(input, grouping, 0.85, metrics)
        } finally {
          RmmSpark.forceRetryOOM(tid, 0)
          RmmSpark.forceSplitAndRetryOOM(tid, 0)
        }
        checkReplay(result, !split, repeated.length, n)
        if (split) assertResult(1L)(RmmSpark.getAndResetNumSplitRetryThrow(taskId))
        else assertResult(1L)(RmmSpark.getAndResetNumRetryThrow(taskId))
      }
      assertResult(before)(Rmm.getTotalBytesAllocated)
    }
  }
}
