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
{"spark":["402"],"carryForward":"none"}
spark-rapids-shim-json-lines ***/
package passlab

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule

/** The flag is opt-in and session-scoped. Toggle before creating a fresh DataFrame. */
class Extensions extends (SparkSessionExtensions => Unit) {
  override def apply(e: SparkSessionExtensions): Unit = {
    e.injectPostHocResolutionRule(_ => new Selected(SharedAggregate))
    e.injectPostHocResolutionRule(_ => new Selected(GroupMean))
    e.injectPostHocResolutionRule(_ => new Selected(QuarterPivot))
    e.injectPostHocResolutionRule(_ => new Selected(FactMean))
    e.injectOptimizerRule(_ => new Selected(MultiWarehouse))
    e.injectOptimizerRule(_ => new Selected(WitnessSet))
  }
}

private final class Selected(rule: Rule[LogicalPlan]) extends Rule[LogicalPlan] {
  override val ruleName: String = "passlab.Selected." + rule.ruleName
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (conf.getConfString("spark.passlab.enabled", "false") != "true" ||
        !plan.resolved || plan.isStreaming || conf.ansiEnabled) plan
    else {
      val next = rule(plan)
      if (!next.fastEquals(plan)) Audit.record(rule.ruleName)
      next
    }
  }
}

object Audit {
  private val hits = new ThreadLocal[Set[String]]
  def clear(): Unit = hits.remove()
  def names: Set[String] = Option(hits.get()).getOrElse(Set.empty[String])
  private[passlab] def record(name: String): Unit = hits.set(names + name)
}
