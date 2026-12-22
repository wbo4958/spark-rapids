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

package org.apache.spark.sql.rapids.execution

import ai.rapids.cudf.{ColumnVector, ColumnView, DType, GatherMap, OutOfBoundsPolicy, Scalar, Table}
import com.nvidia.spark.rapids._
import com.nvidia.spark.rapids.Arm.{closeOnExcept, withResource}
import com.nvidia.spark.rapids.lore.GpuLore.{LORE_DUMP_PATH_TAG, LORE_DUMP_RDD_TAG}

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.rapids.{CudfBinaryComparison, GpuAnd, GpuNot, GpuOr}
import org.apache.spark.sql.types.{DataType, IntegerType, LongType}

private[execution] object FilteredProbe {
  // Generating and composing indices costs more than a narrow filter. Count only fixed-width
  // integral columns so that a large estimated size for a variable-width column cannot qualify.
  private val MinIntegralBytes = 64

  private def canSkip(plan: SparkPlan): Boolean =
    plan.getTagValue(LORE_DUMP_PATH_TAG).isEmpty && plan.getTagValue(LORE_DUMP_RDD_TAG).isEmpty

  // Only stateless, replayable expressions. A split after a failed probe repeats the predicate.
  private def supported(expr: Expression): Boolean = expr match {
    case _: AttributeReference | _: GpuLiteral => true
    case _: GpuAnd | _: GpuOr | _: GpuNot | _: GpuIsNull | _: GpuIsNotNull |
         _: CudfBinaryComparison => expr.children.forall(supported)
    case _ => false
  }

  def bind(
      stream: SparkPlan,
      keys: Seq[Expression],
      batches: GpuMetric): Option[(SparkPlan, FilteredProbe)] = {
    val candidate = stream match {
      case f: GpuFilterExec => Some(f)
      // The advisory target can be skipped. Never bypass a required single batch.
      case GpuCoalesceBatches(f: GpuFilterExec, _: TargetSize) if canSkip(stream) => Some(f)
      case _ => None
    }
    candidate.flatMap { f =>
      val width = f.output.map(_.dataType).collect {
        case IntegerType => Integer.BYTES
        case LongType => java.lang.Long.BYTES
      }.sum
      // Keys are projected before applying the mask. A computed key could throw on dropped rows.
      val simpleKey = keys match {
        case Seq(a: AttributeReference) => a.dataType == IntegerType || a.dataType == LongType
        case _ => false
      }
      if (width >= MinIntegralBytes && simpleKey && canSkip(f) &&
          f.condition.deterministic && supported(f.condition) &&
          f.condition.exists(_.isInstanceOf[CudfBinaryComparison])) {
        val predicate = GpuBindReferences.bindGpuReferencesTiered(
          Seq(f.condition), f.child.output, f.conf, f.allMetrics)
        if (predicate.areAllRetryable && predicate.retryables.isEmpty) {
          Some(f.child -> new FilteredProbe(predicate, batches,
            f.gpuLongMetric(GpuMetric.NUM_OUTPUT_ROWS),
            f.gpuLongMetric(GpuMetric.NUM_OUTPUT_BATCHES),
            f.gpuLongMetric(GpuMetric.OP_TIME_LEGACY)))
        } else {
          None
        }
      } else {
        None
      }
    }
  }
}

/** Compact only the probe key and its original row position. The existing hash join owns
 * splitting and retry, so row positions always belong to the current (possibly split) input.
 */
private[execution] final class FilteredProbe(
    predicate: GpuTieredProject,
    batches: GpuMetric,
    filterRows: GpuMetric,
    filterBatches: GpuMetric,
    filterTime: GpuMetric) extends Serializable {

  private def select(keys: Table, data: LazySpillableColumnarBatch): Option[Table] = {
    withResource(GpuFilter.computeCheckedFilterMask(predicate, data.getBatch)) { maybeMask =>
      data.allowSpilling()
      maybeMask.map { keep =>
        withResource(Scalar.fromInt(0)) { zero =>
          withResource(ColumnVector.sequence(zero, data.numRows)) { ids =>
            withResource(new Table(keys.getColumn(0), ids))(_.filter(keep))
          }
        }
      }
    }
  }

  def gather(
      leftKeys: Table,
      left: LazySpillableColumnarBatch,
      rightKeys: Table,
      right: LazySpillableColumnarBatch,
      buildSide: GpuBuildSide)(
      probe: (Table, Table) => GatherMapsResult): Option[JoinGatherer] = {
    val buildLeft = buildSide == GpuBuildLeft
    val (keys, data, buildKeys) = if (buildLeft) {
      (rightKeys, right, leftKeys)
    } else {
      (leftKeys, left, rightKeys)
    }
    withResource(filterTime.ns(select(keys, data))) { selected =>
      val count = selected.map(_.getRowCount).getOrElse(keys.getRowCount)
      val result = if (count == 0 || buildKeys.getRowCount == 0) {
        // No gatherer takes ownership of the stream batch in this case.
        withResource(data)(_ => None)
      } else {
        val maps = withResource(selected.map(t => new Table(t.getColumn(0)))) { compact =>
          val probeKeys = compact.getOrElse(keys)
          if (buildLeft) probe(buildKeys, probeKeys) else probe(probeKeys, buildKeys)
        }
        withResource(maps) { m =>
          if (m.left.getRowCount == 0) {
            withResource(data)(_ => None)
          } else {
            def wrap(map: GatherMap, isProbe: Boolean): LazySpillableGatherMap =
              selected match {
                case Some(t) if isProbe => FilteredProbeMap(map, t.getColumn(1))
                case _ => LazySpillableGatherMap(map, "join_map")
              }
            closeOnExcept(wrap(m.left, !buildLeft)) { l =>
              closeOnExcept(wrap(m.right, buildLeft)) { r =>
                Some(JoinGatherer(l, left, r, right,
                  OutOfBoundsPolicy.DONT_CHECK, OutOfBoundsPolicy.DONT_CHECK))
              }
            }
          }
        }
      }
      // Only committed probes contribute row counts. Retries recompute the selection.
      batches += 1
      filterBatches += 1
      filterRows += count
      result
    }
  }
}

private[execution] object FilteredProbeMap {
  // One INT32 row ID per probe result. Bound the non-spillable slice retained during
  // the prefix sum even when an unusually large output batch was requested.
  private val MaxRetainedRows = (64 * 1024 * 1024) / Integer.BYTES

  def apply(map: GatherMap, ids: ColumnVector): LazySpillableGatherMap = {
    val selected = withResource(new Table(ids)) { t =>
      withResource(GpuColumnVector.from(t, Array[DataType](IntegerType))) { batch =>
        LazySpillableColumnarBatch(batch, "filter_indices")
      }
    }
    closeOnExcept(selected)(new FilteredProbeMap(map, _))
  }
}

/** Compose a slice at a time so even a many-to-many join needs only one output batch of
 * temporary indices. Both the sizing pass and the output gather use original row positions.
 */
private[execution] final class FilteredProbeMap(
    map: GatherMap,
    ids: LazySpillableColumnarBatch) extends LazySpillableGatherMapImpl(map, "probe_map") {
  private var sized: Option[(Long, ColumnVector)] = None

  override def toColumnView(startRow: Long, numRows: Int): ColumnVector = {
    withResource(super.toColumnView(startRow, numRows)) { matches =>
      withResource(GpuColumnVector.from(ids.getBatch)) { t =>
        withResource(t.gather(matches, OutOfBoundsPolicy.DONT_CHECK)) { composed =>
          composed.getColumn(0).incRefCount()
        }
      }
    }
  }

  private def releaseSized(): Unit = {
    val previous = sized
    sized = None
    previous.foreach(_._2.close())
  }

  override def withColumnView[T](startRow: Long, numRows: Int, forSizing: Boolean)
      (f: ColumnView => T): T = sized match {
    case Some((start, rows)) if !forSizing && start == startRow && numRows <= rows.getRowCount =>
      // The prefix is borrowed. Keep its owner alive until the payload gather completes,
      // including when the consumer throws. Do not hold the unused suffix across batches.
      sized = None
      withResource(rows) { owner =>
        if (numRows == owner.getRowCount) {
          f(owner)
        } else {
          // These are non-null sequence IDs from an inner join. Borrow exactly one INT32
          // prefix, just as LazySpillableGatherMapImpl does for a plain gather map.
          withResource(ColumnView.fromDeviceBuffer(owner.getData, 0L, DType.INT32, numRows))(f)
        }
      }
    case _ =>
      releaseSized()
      withResource(toColumnView(startRow, numRows)) { rows =>
        val result = f(rows)
        if (forSizing && numRows > 0 && numRows <= FilteredProbeMap.MaxRetainedRows) {
          sized = Some((startRow, rows.incRefCount()))
        }
        result
      }
  }

  // The parent invokes allowSpilling on both checkpoint and restore.
  override def allowSpilling(): Unit = {
    releaseSized()
    ids.allowSpilling()
    super.allowSpilling()
  }

  override def close(): Unit = {
    releaseSized()
    withResource(ids)(_ => super.close())
  }
}
