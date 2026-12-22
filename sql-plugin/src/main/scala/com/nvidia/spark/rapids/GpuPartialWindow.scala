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

import java.lang.reflect.InvocationTargetException

import scala.collection.mutable

import ai.rapids.cudf
import com.nvidia.spark.rapids.Arm.{closeOnExcept, withResource}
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

  private case class Result(batch: SpillableColumnarBatch, metric: String)

  // Older JNI distributions do not export these entry points. Resolve once per executor
  // and preserve the original RMM exception type for the outer retry loop.
  private class NativeWindow(name: String) {
    @volatile private var unavailable = false
    private lazy val method = try {
      val cls = Class.forName(s"com.nvidia.spark.rapids.jni.$name")
      Some(cls.getMethod("aggregate", classOf[Array[cudf.Table]], classOf[Int],
        classOf[Array[Int]], classOf[Int]))
    } catch {
      case _: ClassNotFoundException | _: NoSuchMethodException | _: UnsatisfiedLinkError => None
    }

    def available: Boolean = !unavailable && method.isDefined

    def apply(tables: Array[cudf.Table], numKeys: Int, ops: Array[Int]): Option[cudf.Table] = {
      val capacity = tables.map(_.getRowCount).sum.toInt
      method.flatMap { m =>
        try {
          Option(m.invoke(null, tables, Int.box(numKeys), ops, Int.box(capacity))
            .asInstanceOf[cudf.Table])
        } catch {
          case e: InvocationTargetException if e.getCause.isInstanceOf[UnsatisfiedLinkError] =>
            // A rolling deployment can have new Java wrappers and an older shared library.
            unavailable = true
            None
          case e: InvocationTargetException => throw e.getCause
        }
      }
    }
  }

  private val stream = new NativeWindow("StreamingGroupBy")
  private val dense = new NativeWindow("DenseGroupBy")

  // Resolve the input once per task. cuDF widens INT32 sums to INT64 and can count all
  // rows on any input column, including a nullable key. Neither needs an input projection.
  private class Layout(
      keys: Seq[NamedExpression],
      aggs: Seq[GpuAggregateExpression],
      attrs: Seq[Attribute],
      helper: AggHelper) {
    private def index(a: NamedExpression): Int = attrs.indexWhere(_.exprId == a.exprId)
    private val keyIndices = keys.map(index).toArray
    private val indices = aggs.map(_.aggregateFunction.children.head match {
      case a: AttributeReference => index(a)
      case _: GpuLiteral => keyIndices.head
    }).toArray
    // Operation IDs are shared with the JNI wrappers.
    private val ops = aggs.map(_.aggregateFunction match {
      case c: GpuCount if c.children.head.isInstanceOf[GpuLiteral] => 4
      case _: GpuCount => 0
      case _: GpuBasicSum => 1
      case _: GpuBasicMin => 2
      case _: GpuBasicMax => 3
    }).toArray
    private lazy val aggregations = ops.zip(indices).map { case (op, ordinal) =>
      val agg = op match {
        case 0 => cudf.GroupByAggregation.count(cudf.NullPolicy.EXCLUDE)
        case 1 => cudf.GroupByAggregation.sum()
        case 2 => cudf.GroupByAggregation.min()
        case 3 => cudf.GroupByAggregation.max()
        case 4 => cudf.GroupByAggregation.count(cudf.NullPolicy.INCLUDE)
      }
      agg.onColumn(ordinal)
    }
    private val options = cudf.GroupByOptions.builder().withIgnoreNullKeys(false).build()
    private val types = helper.postStepDataTypes.toArray

    private def hash(table: cudf.Table): cudf.Table =
      table.groupBy(options, keyIndices: _*).aggregate(aggregations: _*)

    private def wrap(table: cudf.Table): ColumnarBatch = GpuColumnVector.from(table, types)

    // Hash locally on both keys. Group tables one at a time to limit the live hash map.
    // The extra scatter and copies make this an explicit opt-in for now.
    private def partitioned(table: cudf.Table): ColumnarBatch = {
      val splits = withResource(table.onColumns(keyIndices: _*).hashPartition(4)) { parts =>
        parts.getTable.contiguousSplit(parts.getPartitions.tail: _*)
      }
      withResource(splits) { chunks =>
        withResource(chunks.filter(_.getRowCount > 0).safeMap(c => hash(c.getTable))) { groups =>
          if (groups.length == 1) wrap(groups.head)
          else withResource(cudf.Table.concatenate(groups: _*))(wrap)
        }
      }
    }

    private def nativeAggregate(
        tables: Seq[cudf.Table],
        backend: NativeWindow,
        metric: String): Option[Result] = {
      if (!backend.available) return None
      val columns = keyIndices ++ indices
      // Table retains each column. Repeated operations on one column only share a view.
      withResource(tables.safeMap(t => new cudf.Table(columns.map(t.getColumn): _*))) { inputs =>
        backend(inputs.toArray, keyIndices.length, ops).map { table =>
          val output = withResource(table)(wrap)
          Result(SpillableColumnarBatch(output, SpillPriorities.ACTIVE_BATCHING_PRIORITY), metric)
        }
      }
    }

    def aggregate(tables: Seq[cudf.Table], mode: String): Result = {
      val native = mode match {
        case "stream" => nativeAggregate(tables, stream, "NUM_STREAM_WINDOWS")
        case "dense" | "auto" => nativeAggregate(tables, dense, "NUM_DENSE_WINDOWS")
        case _ => None
      }
      native.getOrElse(localAggregate(tables, mode))
    }

    private def localAggregate(tables: Seq[cudf.Table], mode: String): Result = {
      val output = withResource(cudf.Table.concatenate(tables: _*)) { joined =>
        if (mode == "unfused") {
          withResource(GpuColumnVector.from(joined, attrs.map(_.dataType).toArray)) { cb =>
            withResource(helper.preStepBound.project(cb))(helper.performGroupByAggregation)
          }
        } else if (mode == "partition") {
          partitioned(joined)
        } else {
          withResource(hash(joined))(wrap)
        }
      }
      Result(SpillableColumnarBatch(output, SpillPriorities.ACTIVE_BATCHING_PRIORITY),
        if (mode == "partition") "NUM_PARTITION_WINDOWS" else "NUM_HASH_WINDOWS")
    }
  }

  // A single tail batch can repeat almost every group in the preceding window. Merge
  // at most two spillable partials per output. Reserve space for the concat, hash state,
  // scratch space and result. Keep both originals available until the merge succeeds.
  def mergeAdjacent(
      partials: Iterator[SpillableColumnarBatch],
      mergeHelper: => AggHelper,
      metrics: GpuHashAggregateMetrics,
      merged: GpuMetric,
      headroom: () => Long): Iterator[SpillableColumnarBatch] = {
    val bufferedPartials = new CloseableBufferedIterator(partials)
    lazy val helper = mergeHelper
    new Iterator[SpillableColumnarBatch] {
      override def hasNext: Boolean = bufferedPartials.hasNext

      private def tryMerge(
          left: SpillableColumnarBatch,
          right: SpillableColumnarBatch): Option[SpillableColumnarBatch] = {
        if (left.sizeInBytes + right.sizeInBytes > budget(headroom()) / 6 ||
            left.numRows().toLong + right.numRows() > MaxRows) {
          return None
        }
        try {
          val merger = helper
          val joined = withRetryNoSplit[ColumnarBatch] {
            withResource(new MetricRange(metrics.concatTime, metrics.opTime)) { _ =>
              withResource(Seq(left, right).safeMap(_.getColumnarBatch())) { batches =>
                withResource(batches.safeMap(GpuColumnVector.from)) { tables =>
                  withResource(cudf.Table.concatenate(tables: _*)) { table =>
                    GpuColumnVector.from(table, left.dataTypes)
                  }
                }
              }
            }
          }
          Some(GpuAggregateIterator.computeAggregateAndClose(metrics, joined, merger))
        } catch {
          case _: GpuSplitAndRetryOOM | _: CpuSplitAndRetryOOM => None
        }
      }

      override def next(): SpillableColumnarBatch = {
        closeOnExcept(bufferedPartials.next()) { left =>
          val result = if (bufferedPartials.hasNext && left.sizeInBytes <= budget(headroom()) / 6) {
            tryMerge(left, bufferedPartials.head)
          } else {
            None
          }
          result match {
            case Some(output) =>
              closeOnExcept(output) { _ =>
                left.close()
                bufferedPartials.next().close()
                merged += 1
                output
              }
            case None => left
          }
        }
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
    val layout = new Layout(keys, aggs, attrs, helper)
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
          val grouped = withRetryNoSplit[Result] {
            withResource(new MetricRange(metrics.computeAggTime, metrics.opTime)) { _ =>
              withResource(window.safeMap(_.getColumnarBatch())) { batches =>
                withResource(batches.safeMap(GpuColumnVector.from)) { tables =>
                  layout.aggregate(tables, mode)
                }
              }
            }
          }
          val processed = withResource(new MetricRange(metrics.computeAggTime, metrics.opTime)) {
            _ => helper.postProcess(grouped.batch, metrics)
          }
          Result(processed, grouped.metric)
        } catch {
          case _: GpuSplitAndRetryOOM | _: CpuSplitAndRetryOOM => return ordinary()
        }
        // Commit only a completed attempt. A retry must never reuse partially updated state.
        window.foreach(_ => pending.dequeue().close())
        record("NUM_WINDOW_BATCHES", window.size)
        record(result.metric)
        if (mode != "unfused") record("NUM_FUSED_WINDOWS")
        metrics.numAggOps += 1
        result.batch
      }

      override def close(): Unit = if (!closed) {
        closed = true
        pending.safeClose()
        pending.clear()
      }
    }
  }
}
