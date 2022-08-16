/*
 * Copyright (c) 2022, NVIDIA CORPORATION.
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

package org.apache.spark.sql.rapids.execution.python.shims

import com.nvidia.spark.rapids.{BaseExprMeta, DataFromReplacementRule, GpuExec, GpuOverrides, RapidsConf, RapidsMeta}

import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, PythonUDF}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.python.PythonMapInArrowExec
import org.apache.spark.sql.rapids.execution.python.{GpuBaseMapInBatchExecMeta, GpuMapInBatchExec}

class GpuPythonMapInArrowExecMeta(
    mapInArrow: PythonMapInArrowExec,
    conf: RapidsConf,
    parent: Option[RapidsMeta[_, _, _]],
    rule: DataFromReplacementRule)
  extends GpuBaseMapInBatchExecMeta[PythonMapInArrowExec](mapInArrow, conf, parent, rule) {

  override protected val udf: BaseExprMeta[PythonUDF] = GpuOverrides.wrapExpr(
    mapInArrow.func.asInstanceOf[PythonUDF], conf, Some(this))

  override def convertToGpu(): GpuExec = {
    GpuPythonMapInArrowExec(
      udf.convertToGpu(),
      resultAttrs.map(_.convertToGpu()).asInstanceOf[Seq[Attribute]],
      childPlans.head.convertIfNeeded()
    )
  }
}

case class GpuPythonMapInArrowExec(
  func: Expression,
  output: Seq[Attribute],
  child: SparkPlan) extends GpuMapInBatchExec {

  override protected val pythonEvalType: Int = PythonEvalType.SQL_MAP_ARROW_ITER_UDF
}
