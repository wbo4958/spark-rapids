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
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.types.{IntegerType, LongType}

/** Intersect two positive memberships when one already joins the other on its key. */
object WitnessSet extends Rule[LogicalPlan] with PredicateHelper {
  // Only accept bare columns and the NULL checks implied by the self-join.
  private def sourceColumn(
      side: LogicalPlan,
      key: Attribute,
      value: Attribute,
      outer: LogicalRelation,
      outerKey: Attribute): Option[Attribute] = side match {
    case Project(cols, Filter(checks, scan: LogicalRelation))
        if (scan.relation eq outer.relation) && !scan.isStreaming &&
          cols.forall(_.isInstanceOf[Attribute]) &&
          splitConjunctivePredicates(checks).forall {
            case IsNotNull(a: Attribute) => a.semanticEquals(key) || a.semanticEquals(value)
            case _ => false
          } =>
      val k = scan.output.indexWhere(_.semanticEquals(key))
      val v = scan.output.indexWhere(_.semanticEquals(value))
      for {
        a <- outer.output.lift(k) if a.semanticEquals(outerKey)
        b <- outer.output.lift(v) if k != v && b.dataType == value.dataType &&
          (b.dataType == IntegerType || b.dataType == LongType)
      } yield b
    case _ => None
  }

  // A projected key occurs in this self-join iff its non-NULL values have distinct extrema.
  private def witness(
      plan: LogicalPlan, outer: LogicalRelation, key: Attribute): Option[Attribute] = plan match {
    case Project(Seq(out: Attribute), Join(left, right, Inner, Some(And(
        EqualTo(k1: Attribute, k2: Attribute),
        Not(EqualTo(v1: Attribute, v2: Attribute)))), hint))
        if hint == JoinHint.NONE && out.semanticEquals(k1) =>
      for {
        a <- sourceColumn(left, k1, v1, outer, key)
        b <- sourceColumn(right, k2, v2, outer, key) if a.semanticEquals(b)
      } yield a
    case _ => None
  }

  private def rewrite(filter: Filter, outer: LogicalRelation): LogicalPlan = {
    val parts = splitConjunctivePredicates(filter.condition)
    val memberships = parts.zipWithIndex.collect {
      case (InSubquery(Seq(k: Attribute), q), i)
          if q.outerAttrs.isEmpty && q.joinCond.isEmpty && q.hint.isEmpty &&
            (k.dataType == IntegerType || k.dataType == LongType) => (i, k, q)
    }
    // In a filter, x IN W AND x IN (R JOIN W) is exactly x IN W AND x IN R.
    val matches = for {
      (i, key, first) <- memberships.iterator
      value <- witness(first.plan, outer, key).iterator
      (j, otherKey, second) <- memberships.iterator if i != j && key.semanticEquals(otherKey)
      Project(Seq(out: Attribute), Join(r, w, Inner,
        Some(EqualTo(a: Attribute, b: Attribute)), hint)) <- Iterator(second.plan)
      if hint == JoinHint.NONE && r.output.size == 1 && w.output.size == 1 &&
        r.output.head.semanticEquals(a) && w.output.head.semanticEquals(b) &&
        out.semanticEquals(a) && witness(w, outer, key).exists(_.semanticEquals(value))
    } yield (i, j, key, value, InSubquery(Seq(key), second.withNewPlan(r)))
    if (!matches.hasNext) return filter
    val (i, j, key, value, remaining) = matches.next()
    val spec = WindowSpecDefinition(Seq(key), Nil,
      SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing))
    val lo = Alias(WindowExpression(Min(value).toAggregateExpression(), spec), "_witness_min")()
    val hi = Alias(WindowExpression(Max(value).toAggregateExpression(), spec), "_witness_max")()
    // Membership tests the key alone. Keep NULL-valued rows when other rows witness the pair.
    val win = Window(Seq(lo, hi), Seq(key), Nil, Filter(IsNotNull(key), outer))
    val predicates = parts.updated(i, LessThan(lo.toAttribute, hi.toAttribute)).updated(j, remaining)
    Project(outer.output, Filter(predicates.reduceLeft(And), win))
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case f @ Filter(cond, outer: LogicalRelation) if !outer.isStreaming && cond.deterministic &&
        cond.exists(_.isInstanceOf[InSubquery]) =>
      outer.relation match {
        case fs: HadoopFsRelation if fs.fileFormat.isInstanceOf[ParquetFileFormat] => rewrite(f, outer)
        case _ => f
      }
  }
}
