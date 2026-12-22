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
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Complete, Sum}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.DecimalType

/**
 * Replace a correlated threshold over the same grouped CTE with a partition window.
 * Run after resolution, while the two references still share a CTE identity.
 */
object GroupMean extends Rule[LogicalPlan] with PredicateHelper {
  private def stripAliases(plan: LogicalPlan): LogicalPlan = plan match {
    case s: SubqueryAlias => stripAliases(s.child)
    case other => other
  }

  private def groupedSum(d: CTERelationDef, index: Int): Boolean = {
    stripAliases(d.child) match {
      case agg: Aggregate if agg.groupingExpressions.nonEmpty && agg.deterministic &&
          !agg.isStreaming && SharedAggregate.groupInput(agg.child) =>
        agg.aggregateExpressions.lift(index).exists {
          case Alias(a: AggregateExpression, _) =>
            a.mode == Complete && !a.isDistinct && a.filter.isEmpty &&
              a.aggregateFunction.isInstanceOf[Sum]
          case _ => false
        }
      case _ => false
    }
  }

  // Avoid crossing a join boundary that could add nulls or change the window population.
  private def findRef(p: LogicalPlan, key: Attribute): Option[CTERelationRef] = p match {
    case j: Join if j.joinType == Inner || j.joinType == Cross =>
      if (j.left.outputSet.contains(key)) findRef(j.left, key) else findRef(j.right, key)
    case s: SubqueryAlias => findRef(s.child, key)
    case r: CTERelationRef if r.outputSet.contains(key) => Some(r)
    case _ => None
  }

  private def threshold(f: Filter, sq: ScalarSubquery,
      definitions: Map[Long, CTERelationDef]): Option[LogicalPlan] = {
    sq.plan match {
      case Aggregate(Nil, Seq(alias: Alias), Filter(
            EqualTo(OuterReference(outer: Attribute), inner: Attribute), source), None) =>
        for {
          sub <- Option(stripAliases(source)).collect { case r: CTERelationRef => r }
          host <- findRef(f.child, outer)
          if host.cteId == sub.cteId && host.output.size == sub.output.size
          keyIndex = host.output.indexWhere(_.exprId == outer.exprId)
          if keyIndex >= 0 && sub.output(keyIndex).exprId == inner.exprId
          scale <- Option(alias.child).collect {
            case m: Multiply if m.right.isInstanceOf[Literal] => m
          }
          ae <- Option(scale.left).collect {
            case a: AggregateExpression if a.mode == Complete && !a.isDistinct &&
                a.filter.isEmpty && a.aggregateFunction.isInstanceOf[Average] => a
          }
          avg = ae.aggregateFunction.asInstanceOf[Average]
          value <- Option(avg.child).collect {
            case a: Attribute if a.dataType.isInstanceOf[DecimalType] => a
          }
          index = sub.output.indexWhere(_.exprId == value.exprId)
          if index >= 0 && host.output(index).dataType == value.dataType
          if definitions.get(host.cteId).exists(groupedSum(_, index))
        } yield {
          val frame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
          val spec = WindowSpecDefinition(Seq(outer), Nil, frame)
          val mean: AggregateExpression = ae.copy(aggregateFunction = avg.copy(child = host.output(index)))
          val computed = Alias(WindowExpression(mean, spec), "_group_mean")()
          // An ordinary correlated '=' has no matches for a null outer key.
          // AVG then gives NULL and the enclosing conjunct rejects the row.
          val window = Window(Seq(computed), Seq(outer), Nil, Filter(IsNotNull(outer), host))
          val child = f.child.transformUp {
            case r: CTERelationRef if r.eq(host) => window
          }
          val condition = f.condition.transformUp {
            case x: ScalarSubquery if x.eq(sq) => scale.copy(left = computed.toAttribute)
          }
          Project(f.output, Filter(condition, child))
        }
      case _ => None
    }
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan match {
    case w: WithCTE if w.resolved && !conf.ansiEnabled =>
      val defs = w.cteDefs.map(d => d.id -> d).toMap
      val result = w.plan.transformUp {
        case f: Filter if f.condition.deterministic =>
          val candidate = splitConjunctivePredicates(f.condition).collectFirst {
            case GreaterThan(_, sq: ScalarSubquery) if sq.joinCond.isEmpty &&
                sq.hint.isEmpty && sq.outerAttrs.size == 1 => sq
          }
          candidate.flatMap(threshold(f, _, defs)).getOrElse(f)
      }
      if (result eq w.plan) w else w.copy(plan = result)
    case _ => plan
  }
}
