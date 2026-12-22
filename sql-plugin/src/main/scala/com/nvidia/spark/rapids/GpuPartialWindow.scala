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

import scala.collection.mutable

import ai.rapids.cudf
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.RapidsPluginImplicits._
import com.nvidia.spark.rapids.RmmRapidsRetryIterator.withRetryNoSplit
import com.nvidia.spark.rapids.ScalableTaskCompletion.onTaskCompletion
import com.nvidia.spark.rapids.jni.{CpuSplitAndRetryOOM, GpuSplitAndRetryOOM}

import org.apache.spark.TaskContext
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, NamedExpression}
import org.apache.spark.sql.rapids.aggregate.{GpuAggregateExpression, GpuBasicMax, GpuBasicMin,
  GpuBasicSum, GpuCount}
import org.apache.spark.sql.types.{IntegerType, LongType}
import org.apache.spark.sql.vectorized.ColumnarBatch

/** A bounded group of original batches is the unit of retry. Only use this path where
 * Spark will merge duplicate groups from successive windows in a later stage.
 */
private[rapids] object GpuPartialWindow {
  private val MaxBatches = 16
  private val MaxRows = 2 * 1024 * 1024

  def budget(headroom: Long): Long = math.min(384L << 20, math.max(0L, headroom) / 4)

  def poolHeadroom(): Long = {
    val pool = cudf.Rmm.getPoolSize
    if (pool > 0) math.max(0L, pool - cudf.Rmm.getTotalBytesAllocated) else 0L
  }

  def supported(
      keys: Seq[NamedExpression],
      aggs: Seq[GpuAggregateExpression],
      attrs: Seq[Attribute]): Boolean = {
    def bound(a: AttributeReference): Boolean =
      attrs.exists(in => in.exprId == a.exprId && in.dataType == a.dataType)
    CompositePartialSort.eligible(keys, aggs) &&
      attrs.forall(a => a.dataType == IntegerType || a.dataType == LongType) &&
      keys.forall {
        case a: AttributeReference => bound(a) && a.dataType == IntegerType
        case _ => false
      } && aggs.forall { e =>
        val fn = e.aggregateFunction
        fn.children.head match {
          case a: AttributeReference if bound(a) => fn match {
            case _: GpuCount | _: GpuBasicSum => true
            case _: GpuBasicMin | _: GpuBasicMax => a.dataType == IntegerType
            case _ => false
          }
          case GpuLiteral(value, IntegerType) if value != null => fn.isInstanceOf[GpuCount]
          case _ => false
        }
      }
  }

  def apply(
      input: Iterator[ColumnarBatch],
      helper: AggHelper,
      keys: Seq[NamedExpression],
      aggs: Seq[GpuAggregateExpression],
      attrs: Seq[Attribute],
      metrics: GpuHashAggregateMetrics,
      allMetrics: Map[String, GpuMetric],
      mode: String,
      headroom: () => Long): Iterator[SpillableColumnarBatch] with AutoCloseable = {
    require(supported(keys, aggs, attrs))
    helper.setSort(false)
    // Account for the original narrow input, projection, hash storage and output. This
    // estimate is an admission check. The spill/retry path is still needed under pressure.
    val bytesPerRow = 64L + 2L * attrs.map(_.dataType.defaultSize).sum + 24L * aggs.size
    new Iterator[SpillableColumnarBatch] with AutoCloseable {
      private val pending = mutable.Queue.empty[SpillableColumnarBatch]
      private var fallback: Iterator[SpillableColumnarBatch] = Iterator.empty
      private var closed = false
      Option(TaskContext.get()).foreach(tc => onTaskCompletion(tc)(close()))

      private def record(name: String, amount: Long = 1L): Unit =
        allMetrics.getOrElse(name, NoopMetric) += amount

      override def hasNext: Boolean =
        !closed && (fallback.hasNext || pending.nonEmpty || input.hasNext)

      private def takeWindow(): List[SpillableColumnarBatch] = {
        val limit = math.min(MaxRows.toLong, budget(headroom()) / bytesPerRow)
        var rows = 0L
        var n = 0
        var done = false
        while (!done && n < MaxBatches && rows < limit &&
            (pending.size > n || input.hasNext)) {
          if (pending.size == n) {
            pending.enqueue(SpillableColumnarBatch(input.next(),
              SpillPriorities.ACTIVE_ON_DECK_PRIORITY))
          }
          val batchSize = pending(n).numRows()
          if (rows + batchSize > limit) {
            done = true
          } else {
            rows += batchSize
            n += 1
          }
        }
        if (rows == 0) Nil else pending.take(n).toList
      }

      private def ordinary(): SpillableColumnarBatch = {
        record("NUM_WINDOW_FALLBACKS")
        val replay = new Iterator[ColumnarBatch] {
          override def hasNext: Boolean = pending.nonEmpty || input.hasNext
          override def next(): ColumnarBatch = {
            if (pending.nonEmpty) {
              withRetryNoSplit(pending.dequeue())(_.getColumnarBatch())
            } else {
              input.next()
            }
          }
        }
        fallback = GpuAggFirstPassIterator(replay, helper, metrics)
        fallback.next()
      }

      override def next(): SpillableColumnarBatch = {
        if (!hasNext) throw new NoSuchElementException()
        if (fallback.hasNext) return fallback.next()
        val window = takeWindow()
        if (window.size < 2) return ordinary()
        val result = try {
          withRetryNoSplit[SpillableColumnarBatch] {
            withResource(new MetricRange(metrics.computeAggTime, metrics.opTime)) { _ =>
              withResource(window.safeMap(_.getColumnarBatch())) { batches =>
                val output = withResource(batches.safeMap(GpuColumnVector.from)) { tables =>
                  withResource(cudf.Table.concatenate(tables: _*)) { joined =>
                    val types = attrs.map(_.dataType).toArray
                    withResource(GpuColumnVector.from(joined, types)) { cb =>
                      withResource(helper.preStepBound.project(cb))(helper.performGroupByAggregation)
                    }
                  }
                }
                SpillableColumnarBatch(output, SpillPriorities.ACTIVE_BATCHING_PRIORITY)
              }
            }
          }
        } catch {
          case _: GpuSplitAndRetryOOM | _: CpuSplitAndRetryOOM => return ordinary()
        }
        // Commit only a completed attempt. A retry must never reuse partially updated state.
        window.foreach(_ => pending.dequeue().close())
        record("NUM_WINDOW_BATCHES", window.size)
        record("NUM_HASH_WINDOWS")
        metrics.numAggOps += 1
        helper.postProcess(result, metrics)
      }

      override def close(): Unit = if (!closed) {
        closed = true
        pending.safeClose()
        pending.clear()
      }
    }
  }
}
