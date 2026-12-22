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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{Max, Min}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.types.{IntegerType, LongType}

/** Eliminate a correlated self-EXISTS on equal keys and unequal values. */
object MultiWarehouse extends Rule[LogicalPlan] with PredicateHelper {
  private def matchingColumns(
      outer: LogicalRelation,
      e: Exists): Option[(Attribute, Attribute)] = e.plan match {
    // Spark 4.1 prunes unused columns inside EXISTS. Match positions in the full scan.
    case Project(cols, scan: LogicalRelation) if cols.forall(_.isInstanceOf[AttributeReference]) =>
      matchingColumns(outer, e.withNewPlan(scan))
    case inner: LogicalRelation if !inner.isStreaming && e.hint.isEmpty &&
        (inner.relation eq outer.relation) && inner.output.size == outer.output.size &&
        e.joinCond.size == 2 =>
      // Both sides must refer to the same physical column, even for repeated types.
      def aligned(a: Attribute, b: Attribute): Option[Attribute] = {
        def matches(x: Attribute, y: Attribute): Boolean = {
          val i = outer.output.indexWhere(_.semanticEquals(x))
          i >= 0 && inner.output(i).semanticEquals(y) &&
            (x.dataType == IntegerType || x.dataType == LongType) && x.dataType == y.dataType
        }
        if (matches(a, b)) Some(a) else if (matches(b, a)) Some(b) else None
      }
      for {
        key <- e.joinCond.collectFirst {
          case EqualTo(a: Attribute, b: Attribute) => aligned(a, b)
        }.flatten
        value <- e.joinCond.collectFirst {
          case Not(EqualTo(a: Attribute, b: Attribute)) => aligned(a, b)
        }.flatten
        if !key.semanticEquals(value)
      } yield (key, value)
    case _ => None
  }

  private def rewrite(filter: Filter, outer: LogicalRelation): LogicalPlan = {
    val parts = splitConjunctivePredicates(filter.condition)
    val candidate = parts.zipWithIndex.iterator.collect {
      case (e: Exists, i) => matchingColumns(outer, e).map { case (k, v) => (i, k, v) }
    }.flatten
    if (!candidate.hasNext) return filter
    val (i, key, value) = candidate.next()
    // Ordinary equality and inequality both reject NULL. Every remaining row has
    // a witness iff the partition has two distinct values. Keep all duplicates.
    val input = Filter(And(IsNotNull(key), IsNotNull(value)), outer)
    val spec = WindowSpecDefinition(Seq(key), Nil,
      SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing))
    val low = Alias(WindowExpression(Min(value).toAggregateExpression(), spec), "_self_min")()
    val high = Alias(WindowExpression(Max(value).toAggregateExpression(), spec), "_self_max")()
    val window = Window(Seq(low, high), Seq(key), Nil, input)
    // Outer-only predicates must not hide witnesses from other rows.
    val condition = parts.updated(i, LessThan(low.toAttribute, high.toAttribute)).reduceLeft(And)
    Project(outer.output, Filter(condition, window))
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case f @ Filter(condition, outer: LogicalRelation) if !outer.isStreaming &&
        condition.deterministic && outer.relation.isInstanceOf[HadoopFsRelation] &&
        outer.relation.asInstanceOf[HadoopFsRelation].fileFormat.isInstanceOf[ParquetFileFormat] =>
      rewrite(f, outer)
  }
}
