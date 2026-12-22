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
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types._

/** Merge inner joins of a grouped CTE for different period values before CTE inlining. */
object QuarterPivot extends Rule[LogicalPlan] with PredicateHelper {
  private def strip(p: LogicalPlan): LogicalPlan = p match {
    case s: SubqueryAlias => strip(s.child)
    case other => other
  }

  private def refs(p: LogicalPlan): Option[List[CTERelationRef]] = strip(p) match {
    case r: CTERelationRef => Some(List(r))
    case Join(l, r, Inner, None, JoinHint.NONE) =>
      for (left <- refs(l); right <- refs(r)) yield left ++ right
    case _ => None
  }

  // Only integral literals and lossless widening casts. No expression evaluation.
  private def constant(a: Attribute, terms: Seq[Expression]): Option[Literal] = {
    def read(e: Expression): Option[Literal] = e match {
      case v: Literal if v.value != null && v.dataType == a.dataType => Some(v)
      case c: Cast if c.dataType == LongType && a.dataType == LongType =>
        c.child match {
          case Literal(i: Int, IntegerType) => Some(Literal(i.toLong))
          case _ => None
        }
      case _ => None
    }
    terms.collect {
      case EqualTo(k: Attribute, v) if k.exprId == a.exprId => read(v)
      case EqualTo(v, k: Attribute) if k.exprId == a.exprId => read(v)
    }.flatten.distinct match {
      case Seq(v) => Some(v)
      case _ => None
    }
  }

  private def connected(keys: Set[ExprId], terms: Seq[Expression]): Boolean = {
    val edges = terms.collect {
      case EqualTo(l: Attribute, r: Attribute)
          if keys(l.exprId) && keys(r.exprId) => Set(l.exprId, r.exprId)
    }
    val found = keys.foldLeft(Set(keys.head)) { (seen, _) =>
      seen ++ edges.filter(_.exists(seen)).flatten
    }
    found == keys
  }

  private def pivot(definition: LogicalPlan, branches: List[CTERelationRef],
      terms: Seq[Expression], projected: AttributeSet): Option[LogicalPlan] = {
    if (branches.size < 2 || branches.size > 8) return None
    val (agg, key, period, fixed, sum) = strip(definition) match {
      case a @ Aggregate(Seq(k: Attribute, p: Attribute, f: Attribute),
          Seq(x: Attribute, y: Attribute, z: Attribute,
            Alias(AggregateExpression(s: Sum, Complete, false, None, _), _)), _, None)
          if SharedAggregate.groupInput(a.child) && k.exprId == x.exprId && p.exprId == y.exprId && f.exprId == z.exprId &&
            Seq(k,p,f).map(_.exprId).distinct.size == 3 && k.dataType == StringType &&
            Seq(p,f).forall(v => v.dataType == LongType || v.dataType == IntegerType) &&
            s.child.isInstanceOf[Attribute] && s.child.dataType.isInstanceOf[DecimalType] =>
        (a, k, p, f, s)
      case _ => return None
    }
    if (branches.exists(b => b.output.size != 4 || projected.contains(b.output(1)))) return None
    val keys = branches.map(_.output.head.exprId).toSet
    val slots = branches.flatMap(r => constant(r.output(1), terms))
    val years = branches.flatMap(r => constant(r.output(2), terms))
    if (keys.size != branches.size || !connected(keys, terms) ||
        slots.distinct.size != branches.size || years.size != branches.size ||
        years.distinct.size != 1) return None

    val inScope = And(And(IsNotNull(key), EqualTo(fixed, years.head)), In(period, slots))
    val values = slots.map { v =>
      val x = If(EqualTo(period, v), sum.child, Literal.create(null, sum.child.dataType))
      Alias(sum.copy(child = x).toAggregateExpression(), "_slot_sum")()
    }
    // An inner join needs every slot to exist. A present slot may have an all-null sum.
    val present = slots.map { v =>
      val hit = If(EqualTo(period, v), Literal(1), Literal(0))
      Alias(Max(hit).toAggregateExpression(), "_slot_present")()
    }
    val grouped = Aggregate(Seq(key, fixed), Seq(key, fixed) ++ values ++ present,
      Filter(inScope, agg.child))
    val required = present.map(x => EqualTo(x.toAttribute, Literal(1)): Expression).reduce(And)
    val output = branches.indices.flatMap { i =>
      val attrs = branches(i).output
      val columns = Seq(key, slots(i), fixed, values(i).toAttribute)
      columns.zip(attrs).map { case (v, a) =>
        Alias(v, a.name)(exprId = a.exprId, qualifier = a.qualifier, explicitMetadata = Some(a.metadata))
      }
    }
    Some(Project(output, Filter(required, grouped)))
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan match {
    case w @ WithCTE(sort @ Sort(_, true, project @ Project(_, filter @ Filter(cond, j: Join)), None), defs)
        if w.resolved && !w.isStreaming && !conf.ansiEnabled && defs.size == 2 &&
          !w.exists(p => p.expressions.exists(e => !e.deterministic || SubqueryExpression.hasSubquery(e))) &&
          !defs.exists(_.exists(_.isInstanceOf[CTERelationRef])) =>
      val inputs = refs(j).getOrElse(Nil)
      val terms = splitConjunctivePredicates(cond)
      val groups = inputs.groupBy(_.cteId)
      if (groups.keySet != defs.map(_.id).toSet) return plan
      val merged = defs.flatMap(d => pivot(d.child, groups(d.id), terms, project.references))
      if (merged.size != defs.size) return plan
      // Keep all original conditions, including the cross-CTE join and ratio predicates.
      val pair = Join(merged.head, merged.last, Inner, None, JoinHint.NONE)
      val candidate = sort.copy(child = project.copy(child = filter.copy(child = pair)))
      if (candidate.resolved && candidate.output == w.output) candidate else plan
    case _ => plan
  }
}
