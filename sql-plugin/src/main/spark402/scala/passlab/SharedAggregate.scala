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
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.types._

/** Recognize products of singleton aggregates on the same resolved Parquet input.
  * This runs before Spark moves the filters into independent join trees.
  */
object SharedAggregate extends Rule[LogicalPlan] with PredicateHelper {
  private case class Branch(input: LogicalPlan, where: Expression,
      functions: Seq[AggregateExpression], out: Seq[Attribute])

  private def product(j: Join): Boolean =
    (j.joinType == Inner || j.joinType == Cross) && j.condition.isEmpty && j.hint == JoinHint.NONE

  private def flatten(p: LogicalPlan): List[LogicalPlan] = p match {
    case j: Join if product(j) => flatten(j.left) ::: flatten(j.right)
    case other => List(other)
  }

  // Spark 4 wraps BETWEEN in a scoped common expression. Inline only a bare
  // input column, retaining the analyzed comparisons, casts and null semantics.
  private[passlab] def inlineBetween(e: Expression): Expression = e.transformUp {
    case Between(_, _, _, With(body, Seq(d))) if d.child.isInstanceOf[AttributeReference] =>
      body.transformUp { case ref: CommonExpressionRef if ref.id == d.id => d.child }
    case Between(_, _, _, body: And) => body
  }

  // No arbitrary projections, UDFs, subqueries, casts on user data, or volatile predicates.
  private[passlab] def safe(e: Expression): Boolean = e match {
    case _: AttributeReference | _: Literal => true
    case _: And | _: Or | _: EqualTo | _: LessThan | _: LessThanOrEqual |
         _: GreaterThan | _: GreaterThanOrEqual | _: IsNotNull | _: IsNull =>
      e.children.forall(safe)
    case c: Cast => (c.child.foldable || (c.child.dataType.isInstanceOf[DecimalType] &&
      c.dataType.isInstanceOf[DecimalType])) && safe(c.child)
    case _: Add if e.foldable => e.children.forall(safe)
    case _ => false
  }

  private[passlab] def plain(p: LogicalPlan): Boolean = p match {
    case s: SubqueryAlias => plain(s.child)
    case v: View if v.isTempView => plain(v.child)
    case j: Join if product(j) => plain(j.left) && plain(j.right)
    case r: LogicalRelation if !r.isStreaming => r.relation match {
      case h: HadoopFsRelation => h.fileFormat.isInstanceOf[ParquetFileFormat]
      case _ => false
    }
    case _ => false
  }

  private[passlab] def groupInput(p: LogicalPlan): Boolean = p match {
    case s: SubqueryAlias => groupInput(s.child)
    case _: LocalRelation => true
    case Filter(c, input) => safe(c) && plain(input)
    case _ => plain(p)
  }

  private def singleInput(p: LogicalPlan, attrs: AttributeSet): Boolean = p match {
    case s: SubqueryAlias => singleInput(s.child, attrs)
    case v: View => singleInput(v.child, attrs)
    case j: Join => singleInput(j.left, attrs) || singleInput(j.right, attrs)
    case _ => attrs.subsetOf(p.outputSet)
  }

  private def allowed(a: AggregateExpression): Boolean =
    a.mode == Complete && a.filter.isEmpty && (a.aggregateFunction match {
      case Count(Seq(_: AttributeReference)) => true
      case Count(Seq(l: Literal)) => l.value != null
      case avg: Average => !a.isDistinct && avg.child.isInstanceOf[AttributeReference] &&
        avg.child.dataType.isInstanceOf[DecimalType]
      case _ => false
    })

  private def branch(p: LogicalPlan): Option[Branch] = p match {
    case SubqueryAlias(_, Aggregate(Nil, outputs, Filter(predicate, base), None))
        if plain(base) && predicate.references.subsetOf(base.outputSet) =>
      val cond = inlineBetween(predicate)
      if (!safe(cond)) return None
      val aggs = outputs.collect {
        case Alias(a: AggregateExpression, _) if allowed(a) => a
      }
      if (aggs.nonEmpty && aggs.size == outputs.size)
        Some(Branch(base, cond, aggs, p.output))
      else None
    case _ => None
  }

  private def combine(j: Join): Option[LogicalPlan] = {
    val parts = flatten(j)
    if (parts.size > 16 || !parts.forall(_.isInstanceOf[SubqueryAlias])) return None
    val bs = parts.flatMap(branch)
    if (bs.size != parts.size) return None
    val base = bs.head.input
    if (!bs.forall(b => b.input.sameResult(base) &&
        b.input.output.map(_.dataType) == base.output.map(_.dataType))) return None
    val mapped = bs.map { b =>
      val attrs = AttributeMap(b.input.output.zip(base.output))
      def bind(e: Expression): Expression = e.transform {
        case a: Attribute if attrs.contains(a) => attrs(a)
      }
      (splitConjunctivePredicates(bind(b.where)),
        b.functions.map(a => bind(a).asInstanceOf[AggregateExpression]), b.out)
    }
    val common = mapped.head._1.filter(e => mapped.tail.forall(_._1.exists(_.semanticEquals(e))))
    val masks = mapped.map { case (where, _, _) =>
      where.filterNot(e => common.exists(_.semanticEquals(e)))
        .reduceOption(And).getOrElse(Literal.TrueLiteral)
    }
    // Never turn a join predicate into a residual mask, or widen both sides of a join.
    val varying = AttributeSet(masks.flatMap(_.references))
    if (varying.isEmpty || !singleInput(base, varying)) return None
    val outputs = mapped.zip(masks).flatMap { case ((_, aggs, out), mask) =>
      aggs.zip(out).map { case (a, original) =>
        val f = a.aggregateFunction
        val value = f.children.head
        val masked = If(mask, value, Literal.create(null, value.dataType))
        val updated = f.withNewChildren(Seq(masked)).asInstanceOf[AggregateFunction]
        Alias(a.copy(aggregateFunction = updated), original.name)(
          exprId = original.exprId, qualifier = original.qualifier,
          explicitMetadata = Some(original.metadata))
      }
    }
    val merged = Aggregate(Nil, outputs, Filter((common :+ masks.reduce(Or)).reduce(And), base))
    if (merged.resolved && merged.output.map(a => (a.exprId, a.dataType, a.nullable)) ==
        j.output.map(a => (a.exprId, a.dataType, a.nullable))) Some(merged) else None
  }

  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!plan.resolved || plan.isStreaming || conf.ansiEnabled) plan
    else plan.transformDown { case j: Join if product(j) => combine(j).getOrElse(j) }
}
