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
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Complete}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.DecimalType

/** Share an identical fact/dimension join between a row filter and a correlated mean. */
object FactMean extends Rule[LogicalPlan] with PredicateHelper {
  private def safe(e: Expression): Boolean = e match {
    case _: DateAdd | _: ExtractANSIIntervalDays => e.foldable && e.children.forall(safe)
    case _: LessThanOrEqual | _: GreaterThanOrEqual => e.children.forall(safe)
    case _ => SharedAggregate.safe(e)
  }

  private def rewrite(f: Filter, outer: Join, pair: Join,
      cmp: GreaterThan, sq: ScalarSubquery): Option[LogicalPlan] = sq.plan match {
    case Aggregate(Nil, Seq(Alias(scale: Multiply, _)), Filter(cond, sub: Join), None)
        if scale.left.isInstanceOf[Literal] && SharedAggregate.plain(sub) &&
            sub.joinType == Inner && pair.left.sameResult(sub.left) &&
            outer.right.sameResult(sub.right) =>
      val fact = pair.left
      val dim = pair.right
      val base = outer.copy(left = fact)
      val mapped = AttributeMap(sub.output.zip(base.output))
      val (correlation, common) = splitConjunctivePredicates(SharedAggregate.inlineBetween(cond)).partition(
        _.exists(_.isInstanceOf[OuterReference]))
      val other = splitConjunctivePredicates(SharedAggregate.inlineBetween(f.condition)).filterNot(_ eq cmp)
      for {
        ae <- Option(scale.right).collect {
          case a: AggregateExpression if a.mode == Complete && !a.isDistinct &&
              a.filter.isEmpty && a.aggregateFunction.isInstanceOf[Average] => a
        }
        avg = ae.aggregateFunction.asInstanceOf[Average]
        value <- Option(avg.child).collect {
          case a: Attribute if a.dataType.isInstanceOf[DecimalType] &&
              sub.left.outputSet.contains(a) => a
        }
        amount <- mapped.get(value)
        if SharedAggregate.safe(cmp.left) && cmp.left.references == AttributeSet(amount)
        if correlation.size == 1 && common.nonEmpty && common.forall(safe) && other.forall(safe)
        keys <- correlation.headOption.collect {
          case EqualTo(k: Attribute, OuterReference(d: Attribute)) if
              sub.left.outputSet.contains(k) && dim.outputSet.contains(d) => (k, d)
        }
        key <- mapped.get(keys._1)
        link = EqualTo(key, keys._2)
        if other.exists(_.semanticEquals(link))
        rest = other.filterNot(_.semanticEquals(link))
        (shared, extra) = rest.partition(_.references.subsetOf(base.outputSet))
        if extra.forall(_.references.subsetOf(dim.outputSet))
        if common.forall(_.references.subsetOf(sub.outputSet))
        remapped = common.map(_.transformUp { case a: Attribute => mapped(a) })
        if shared.map(_.canonicalized).toSet == remapped.map(_.canonicalized).toSet
        if shared.exists {
          case EqualTo(l: Attribute, r: Attribute) =>
            fact.outputSet.contains(l) != fact.outputSet.contains(r)
          case _ => false
        }
      } yield {
        val population = Filter(shared.reduceLeft(And), base)
        val dimension = extra.reduceLeftOption(And).map(Filter(_, dim)).getOrElse(dim)
        // Remove entire partitions only. A semi join cannot multiply the observations.
        val selected = Join(population, dimension, LeftSemi, Some(link), JoinHint.NONE)
        val frame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
        val spec = WindowSpecDefinition(Seq(key), Nil, frame)
        val mean = ae.copy(aggregateFunction = avg.copy(child = amount))
        val computed = Alias(WindowExpression(mean, spec), "_fact_mean")()
        val window = Window(Seq(computed), Seq(key), Nil, selected)
        val passing = Filter(cmp.copy(right = scale.copy(right = computed.toAttribute)), window)
        // The original inner join restores every matching dimension row, including duplicates.
        Project(f.output, Join(passing, dimension, Inner, Some(link), JoinHint.NONE))
      }
    case _ => None
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case f @ Filter(cond, outer @ Join(pair: Join, _, Inner, None, _))
        if pair.joinType == Inner && cond.deterministic && SharedAggregate.plain(outer) =>
      splitConjunctivePredicates(cond).collectFirst {
        case cmp @ GreaterThan(_, sq: ScalarSubquery) if sq.joinCond.isEmpty &&
            sq.hint.isEmpty && sq.outerAttrs.size == 1 => rewrite(f, outer, pair, cmp, sq)
      }.flatten.getOrElse(f)
  }
}
