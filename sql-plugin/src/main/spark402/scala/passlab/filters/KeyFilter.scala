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
package passlab.filters

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.types.{DoubleType, FloatType, IntegerType, LongType}

/** Insert optional, multiplicity-preserving membership tests below expensive joins. */
class Extensions extends (SparkSessionExtensions => Unit) {
  override def apply(e: SparkSessionExtensions): Unit =
    e.injectPreCBORule(_ => KeyFilter)
}

object KeyFilter extends Rule[LogicalPlan] with PredicateHelper {
  private val prefix = "spark.passlab.filters."
  private case class Source(scan: LogicalRelation, predicate: Expression, key: Attribute, bytes: Long)
  private case class Bounds(maxBuild: Long, minTarget: Long, minRatio: Long)

  private def bytes(scan: LogicalRelation): Option[Long] = scan.relation match {
    case h: HadoopFsRelation if !scan.isStreaming &&
        h.fileFormat.getClass == classOf[ParquetFileFormat] => Some(h.sizeInBytes)
    case _ => None
  }

  // Keep the complete inferred predicate, including any is-not-null checks.
  // Only duplicate deterministic built-in expressions over stable Parquet input.
  private val filters = Set("And", "Or", "Not", "EqualTo", "IsNotNull", "IsNull", "In",
    "InSet", "Literal", "AttributeReference", "GreaterThanOrEqual", "LessThanOrEqual",
    "GreaterThan", "LessThan")
  private def valid(e: Expression): Boolean = e.deterministic && !e.exists { v =>
    !v.getClass.getName.startsWith("org.apache.spark.sql.catalyst.expressions.") ||
      !filters.contains(v.getClass.getSimpleName)
  }
  // A positive conjunct is required. An equality nested in an OR or NOT may
  // admit nearly the whole dimension and make an extra join more expensive.
  private def selective(e: Expression): Boolean = splitConjunctivePredicates(e).exists {
    case EqualTo(_: Attribute, _: Literal) | EqualTo(_: Literal, _: Attribute) => true
    case In(_: Attribute, values) => values.nonEmpty && values.forall(_.isInstanceOf[Literal])
    case InSet(_: Attribute, _) => true
    case _ => false
  }

  private def links(j: Join): Seq[(Attribute, Attribute)] = {
    if (j.hint != JoinHint.NONE || !j.condition.forall(valid)) return Nil
    j.condition.toSeq.flatMap(splitConjunctivePredicates).flatMap {
      case EqualTo(a: Attribute, b: Attribute) if a.dataType == b.dataType &&
          (a.dataType == IntegerType || a.dataType == LongType) =>
        if (j.left.outputSet.contains(a) && j.right.outputSet.contains(b)) Some((a,b))
        else if (j.left.outputSet.contains(b) && j.right.outputSet.contains(a)) Some((b,a))
        else None
      case _ => None
    }
  }

  private def simple(p: Project): Boolean = p.projectList.forall(_.isInstanceOf[Attribute])

  /** Find a dimension that is guaranteed to match this output key. Never cross an outer join. */
  private def source(plan: LogicalPlan, key: Attribute, bounds: Bounds): Option[Source] = plan match {
    case p: Project if simple(p) => source(p.child, key, bounds)
    case Filter(test, l: LogicalRelation) if valid(test) && selective(test) &&
        l.outputSet.contains(key) && test.references.subsetOf(l.outputSet) =>
      bytes(l).filter(n => n > 0 && n <= bounds.maxBuild).map(Source(l, test, key, _))
    case j: Join if j.joinType == Inner && j.hint == JoinHint.NONE && j.condition.forall(valid) =>
      val (same, other) = if (j.left.outputSet.contains(key)) (j.left, j.right) else (j.right, j.left)
      source(same, key, bounds).orElse {
        links(j).iterator.flatMap {
          case (a,b) if a.semanticEquals(key) => source(other, b, bounds)
          case (a,b) if b.semanticEquals(key) => source(other, a, bounds)
          case _ => None
        }.nextOption()
      }
    case _ => None
  }

  // A fresh relation isolates attribute identities while sharing the immutable file listing.
  private def reduce(target: LogicalPlan, key: Attribute, dim: Source): LogicalPlan = {
    val copy = dim.scan.newInstance()
    val mapping = AttributeMap(dim.scan.output.zip(copy.output))
    val predicate = dim.predicate.transform { case a: Attribute => mapping(a) }
    val k = mapping(dim.key)
    val build = Project(Seq(k), Filter(predicate, copy))
    Join(target, build, LeftSemi, Some(EqualTo(key, k)), JoinHint.NONE)
  }

  private def leaf(p: LogicalPlan): Option[LogicalRelation] = p match {
    case p: Project if simple(p) => leaf(p.child)
    case Filter(c, l: LogicalRelation) if valid(c) => Some(l)
    case l: LogicalRelation => Some(l)
    case _ => None
  }

  private val groupExprs = filters ++ Set("AggregateExpression", "Alias", "Count", "Sum",
    "Min", "Max", "Average", "Add", "Multiply", "Subtract", "Cast", "PromotePrecision",
    "CheckOverflow", "MakeDecimal", "UnscaledValue")
  private def safeGroup(e: Expression): Boolean = e.deterministic && !e.exists { v =>
    v.dataType == FloatType || v.dataType == DoubleType ||
      !v.getClass.getName.startsWith("org.apache.spark.sql.catalyst.expressions.") ||
      !groupExprs.contains(v.getClass.getSimpleName) || (v match {
        case c: Cast => c.ansiEnabled
        case _ => false
      })
  }

  /** The first equality already has a dimension join. Only filter a further input. */
  private def push(p: LogicalPlan, key: Attribute, dim: Source, indirect: Boolean,
                   bounds: Bounds): LogicalPlan = {
    if (!p.outputSet.contains(key)) return p
    leaf(p) match {
      case Some(l) =>
        val large = indirect && bytes(l).exists(n => n >= bounds.minTarget &&
          n / dim.bytes >= bounds.minRatio)
        if (large) reduce(p, key, dim) else p
      case None => p match {
        case proj: Project if simple(proj) =>
          proj.copy(child = push(proj.child, key, dim, indirect, bounds))
        case f: Filter if safeGroup(f.condition) =>
          f.copy(child = push(f.child, key, dim, indirect, bounds))
        // Discarding an entire group cannot alter the retained groups' aggregates.
        case a: Aggregate if a.groupingExpressions.exists(_.semanticEquals(key)) &&
            a.aggregateExpressions.exists { case x: Attribute => x.semanticEquals(key); case _ => false } &&
            a.expressions.forall(safeGroup) =>
          a.copy(child = push(a.child, key, dim, true, bounds))
        case j: Join if j.joinType == Inner && j.hint == JoinHint.NONE && j.condition.forall(valid) =>
          val edges = links(j)
          if (j.left.outputSet.contains(key)) {
            val next = edges.collectFirst { case (a,b) if a.semanticEquals(key) => b }
            j.copy(left = push(j.left, key, dim, indirect, bounds),
              right = next.map(k => push(j.right, k, dim, true, bounds)).getOrElse(j.right))
          } else {
            val next = edges.collectFirst { case (a,b) if b.semanticEquals(key) => a }
            j.copy(left = next.map(k => push(j.left, k, dim, true, bounds)).getOrElse(j.left),
              right = push(j.right, key, dim, indirect, bounds))
          }
        case _ => p
      }
    }
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (conf.getConfString(prefix+"enabled", "false") != "true" || conf.ansiEnabled ||
        !plan.resolved || plan.isStreaming || !plan.deterministic) return plan
    val bounds = Bounds(math.min(conf.autoBroadcastJoinThreshold,
      conf.getConfString(prefix+"maxBuildBytes", "8388608").toLong),
      conf.getConfString(prefix+"minTargetBytes", "536870912").toLong,
      conf.getConfString(prefix+"minSizeRatio", "64").toLong)
    if (bounds.maxBuild <= 0) return plan
    plan.transformUp {
      case j: Join if j.joinType == Inner || j.joinType == LeftOuter =>
        links(j).foldLeft(j) { case (join, (a,b)) =>
          val left = if (join.joinType == LeftOuter) join.left else
            source(join.right, b, bounds).map(d => push(join.left, a, d,
              leaf(join.right).isEmpty, bounds)).getOrElse(join.left)
          // The preserved side of a left outer join can restrict the optional side only.
          val right = source(join.left, a, bounds).map(d => push(join.right, b, d,
            join.joinType == LeftOuter || leaf(join.left).isEmpty, bounds)).getOrElse(join.right)
          if ((left eq join.left) && (right eq join.right)) join
          else join.copy(left = left, right = right)
        }
    }
  }
}
