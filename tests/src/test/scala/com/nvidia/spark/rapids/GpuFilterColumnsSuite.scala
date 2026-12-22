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

import ai.rapids.cudf.Table
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.jni.RmmSpark

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, ExprId}
import org.apache.spark.sql.types.{BooleanType, DataType, IntegerType, LongType, StringType}

class GpuFilterColumnsSuite extends RmmSparkRetrySuiteBase {
  private val condition = GpuTieredProject(Seq(Seq(
    GpuBoundReference(1, BooleanType, nullable = true)(ExprId(1), "keep"))))

  test("direct references retain input order and leave aliases to the project") {
    val id = AttributeReference("id", LongType)()
    val alias = GpuAlias(id, "other")()
    val other = alias.toAttribute
    val range = GpuRangeExec(0L, 10L, 1L, 1, Seq(id), 1024L)
    val input = GpuProjectExec(List(id, alias), range)()
    val filter = GpuFilterExec(GpuIsNotNull(id), input)()
    val project = GpuProjectExec(List(other, GpuAlias(other, "again")()), filter)()
    val optimized = GpuFilterColumnsExec.prune(project)
    assertResult(project.output)(optimized.output)
    val pruned = optimized.children.head.asInstanceOf[GpuFilterColumnsExec]
    assertResult(Seq(other))(pruned.output)
    assertResult(filter.condition)(pruned.condition)
    assert(pruned.child eq input)
    assert(pruned.coalesceAfter)
    assert(pruned.outputOrdering.forall(_.references.subsetOf(pruned.outputSet)))
    val computed = GpuProjectExec(List(GpuAlias(GpuIsNotNull(other), "ok")()), filter)()
    assert(GpuFilterColumnsExec.prune(computed) eq computed)
    val full = GpuProjectExec(List(other, id), filter)()
    assert(GpuFilterColumnsExec.prune(full) eq full)
  }

  test("nullable predicate is evaluated against full input across split retries") {
    withResource(new Table.TestBuilder()
        .column("a", null, "c", "d", "e", "f")
        .column(Boolean.box(true), true, null, false, true, false)
        .column(Int.box(1), 2, 3, 4, 5, 6)
        .build()) { table =>
      val types = Array[DataType](StringType, BooleanType, IntegerType)
      val input = GpuColumnVector.from(table, types)
      RmmSpark.forceSplitAndRetryOOM(RmmSpark.getCurrentThreadId, 1,
        RmmSpark.OomInjectionType.GPU.ordinal, 0)
      val batches = GpuFilter.filterAndClose(input, condition, NoopMetric,
        NoopMetric, NoopMetric, Some(Array(false, true, false))).toList
      withResource(batches) { _ =>
        assert(batches.size > 1)
        val rows = batches.flatMap { cb =>
          assertResult(2)(cb.numCols())
          withResource(GpuColumnVector.extractBases(cb)(1).copyToHost()) { h =>
            (0 until cb.numRows()).map(i => h.getInt(i))
          }
        }
        assertResult(List(1, 2, 5))(rows)
      }
    }
  }

  test("dropping every column retains the filtered row count") {
    withResource(new Table.TestBuilder()
        .column("a", "b", "c", "d")
        .column(Boolean.box(true), false, null, true)
        .build()) { table =>
      val input = GpuColumnVector.from(table, Array[DataType](StringType, BooleanType))
      val batches = GpuFilter.filterAndClose(input, condition, NoopMetric,
        NoopMetric, NoopMetric, Some(Array(true, true))).toList
      withResource(batches) { _ =>
        assert(batches.forall(_.numCols() == 0))
        assertResult(2)(batches.map(_.numRows()).sum)
      }
    }
  }
}
