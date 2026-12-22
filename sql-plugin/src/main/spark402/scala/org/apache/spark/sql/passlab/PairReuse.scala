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
package org.apache.spark.sql.passlab

import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.{Add, Attribute, Expression, InSubquery, Multiply}
import org.apache.spark.sql.types.{DecimalType, DoubleType, FloatType}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.classic.{Dataset, SparkSession}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.storage.StorageLevel

/** Pair-local common CTE reuse for two trusted read-only statements over immutable Parquet views.
 *  The caller must keep the snapshot, session settings and view definitions fixed during collect.
 *  No entry is registered in the shared CacheManager. Every call owns its cached RDDs.
 */
object PairReuse {
  case class State(loaded: Boolean, rows: Long, bytes: Long)
  case class Shared(name: String, mode: String, columns: Int, first: State, second: State,
                    producer: SparkPlan)
  case class Result(rows: Vector[Vector[Row]], schemas: Vector[String], shared: Vector[Shared],
                    plans: Vector[SparkPlan], prepareNs: Long, collectNs: Vector[Long],
                    releaseNs: Long, elapsedNs: Long)

  private case class Definition(id: Long, name: String, plan: LogicalPlan, key: Option[Int])
  private case class Entry(ids: Vector[Long], name: String, key: Option[Int], mem: InMemoryRelation) {
    def state: State = {
      val b = mem.cacheBuilder
      State(b.isCachedColumnBuffersLoaded, b.rowCountStats.value, b.sizeInBytesStats.value)
    }
  }

  // Fail closed on unstable operations, opaque functions, correlated inputs and other sources.
  private val operators = Set("SubqueryAlias", "Aggregate", "Filter", "Join", "View",
    "LogicalRelation", "Project", "Union", "Intersect", "Distinct")
  private val expressions = Set("AttributeReference", "Alias", "AggregateExpression", "Sum",
    "Count", "Max", "Min", "Average", "And", "Or", "EqualTo", "EqualNullSafe", "Not",
    "Upper", "Cast", "Literal", "Between", "With", "GreaterThanOrEqual", "CommonExpressionRef",
    "LessThanOrEqual", "Add", "CommonExpressionDef", "Multiply", "Divide", "ScalarSubquery",
    "GreaterThan", "LessThan", "Substring", "In", "IsNull", "IsNotNull", "Subtract")
  // Canonicalization can reassociate sums and products. Do not use sameResult as a
  // proof of exact evaluation order for floating point or nested decimal operations.
  private def stable(e: Expression): Boolean = e.dataType match {
    case DoubleType | FloatType => false
    case _: DecimalType if e.isInstanceOf[Add] || e.isInstanceOf[Multiply] =>
      !e.children.exists(_.exists(x => x.getClass == e.getClass))
    case _ => true
  }

  private def safe(p: LogicalPlan): Boolean = {
    p.resolved && !p.isStreaming && p.deterministic &&
      p.collectWithSubqueries { case n => n }.forall { node =>
        operators.contains(node.getClass.getSimpleName) &&
        node.getClass.getName.startsWith("org.apache.spark.sql.") &&
        node.expressions.forall(!_.exists { e =>
          !e.deterministic || !e.getClass.getName.startsWith("org.apache.spark.sql.catalyst.") ||
            !expressions.contains(e.getClass.getSimpleName) || !stable(e)
        }) &&
        (node match {
          case l: LogicalRelation => l.relation match {
            case f: HadoopFsRelation => f.fileFormat.getClass == classOf[ParquetFileFormat]
            case _ => false
          }
          case _ => true
        })
      } && p.exists(n => n.isInstanceOf[Aggregate] || n.isInstanceOf[Join])
  }

  private def sources(p: LogicalPlan) =
    p.collectWithSubqueries { case l: LogicalRelation => l.relation }
  private def same(a: LogicalPlan, b: LogicalPlan): Boolean = {
    val left = sources(a)
    val right = sources(b)
    left.nonEmpty && left.size == right.size && left.zip(right).forall { case (x,y) => x eq y } &&
      a.schema == b.schema && a.sameResult(b)
  }

  // A membership test can drop duplicate keys, but must retain the null key. Use only
  // a single attribute projected directly from the CTE. Any other use needs the full bag.
  private def projectedKey(p: LogicalPlan): Option[(Long,Int)] = p match {
    case Project(Seq(a: Attribute), alias: SubqueryAlias) => alias.child match {
      case r: CTERelationRef =>
        val indices = r.output.indices.filter(i => r.output(i).exprId == a.exprId)
        if (indices.size == 1) Some((r.cteId,indices.head)) else None
      case _ => None
    }
    case _ => None
  }

  private def candidates(p: LogicalPlan): Vector[Definition] = p match {
    case w: WithCTE if !w.isStreaming && w.cteDefs.forall(!_.hasSelfReferenceAsUnionLoopRef) =>
      val refs = w.plan.collectWithSubqueries { case r: CTERelationRef => r.cteId }
      val uses = w.plan.collectWithSubqueries { case n =>
        n.expressions.flatMap(_.collect {
          case in: InSubquery if in.values.size == 1 && in.query.outerAttrs.isEmpty =>
            projectedKey(in.query.plan)
        }.flatten)
      }.flatten
      w.cteDefs.zipWithIndex.flatMap { case (d,i) =>
        val count = refs.count(_ == d.id)
        if (count == 0) None
        else {
          val body = InlineCTE(alwaysInline = true)(WithCTE(d.child, w.cteDefs.take(i)))
          val keys = uses.collect { case (id,k) if id == d.id => k }
          val key = if (keys.size == count && keys.distinct.size == 1) Some(keys.head) else None
          val label = d.child match { case a: SubqueryAlias => a.alias; case _ => "cte" }
          Option.when(safe(body))(Definition(d.id,label,body,key))
        }
      }.toVector
    case _ => Vector.empty
  }

  private def prepare(s: SparkSession, plans: Vector[LogicalPlan], owned: ArrayBuffer[Entry]): Unit = {
    val right = candidates(plans(1))
    for (a <- candidates(plans.head)) {
      right.find(b => !owned.exists(_.ids(1) == b.id) && same(a.plan,b.plan)).foreach { b =>
        val key = a.key.filter(k => b.key.contains(k))
        val producer = key match {
          case Some(i) => Distinct(Project(Seq(a.plan.output(i)),a.plan))
          case None => a.plan
        }
        val qe = s.sessionState.executePlan(producer)
        val mem = InMemoryRelation(StorageLevel.MEMORY_AND_DISK, qe, None)
        owned += Entry(Vector(a.id,b.id),a.name,key,mem)
      }
    }
  }

  private def rewrite(plan: LogicalPlan, index: Int, entries: Vector[Entry]): LogicalPlan = {
    val byId = entries.map(e => e.ids(index) -> e).toMap
    val w = plan.asInstanceOf[WithCTE]
    val body = w.plan.transformDownWithSubqueries {
      case p: Project if projectedKey(p).exists { case (id,k) => byId.get(id).exists(_.key.contains(k)) } =>
        byId(projectedKey(p).get._1).mem.withOutput(p.output)
      case r: CTERelationRef if byId.get(r.cteId).exists(_.key.isEmpty) =>
        byId(r.cteId).mem.withOutput(r.output)
    }
    w.copy(plan=body)
  }

  def collect(s: SparkSession, sql: Vector[String], enabled: Boolean): Result = {
    require(sql.size == 2, "A pair must have two statements")
    val owned = ArrayBuffer.empty[Entry]
    val start = System.nanoTime()
    var release = 0L
    var failure: Throwable = null
    val (rows,schemas,shared,plans,prepared,times) = try {
      val inputs = sql.map(q => s.sql(q))
      val logical = inputs.map(_.queryExecution.analyzed)
      if (enabled && !s.sessionState.conf.ansiEnabled) prepare(s,logical,owned)
      val entries = owned.toVector
      val frames = if (entries.isEmpty) inputs else logical.zipWithIndex.map { case (p,i) =>
        val frame = Dataset.ofRows(s,rewrite(p,i,entries))
        require(frame.schema == inputs(i).schema, "Rebinding changed the output schema")
        frame
      }
      val ready = System.nanoTime()
      val outputs = frames.map { f =>
        val begin = System.nanoTime()
        val rows = f.collect().toVector
        (rows, System.nanoTime() - begin, entries.map(_.state))
      }
      val metrics = entries.zipWithIndex.map { case (e,i) =>
        Shared(e.name, if (e.key.isDefined) "membership" else "rows", e.mem.output.size,
          outputs.head._3(i), outputs.last._3(i), e.mem.cachedPlan)
      }
      (outputs.map(_._1),frames.map(_.schema.json),metrics,frames.map(_.queryExecution.executedPlan),
        ready-start,outputs.map(_._2))
    } catch {
      case t: Throwable =>
        failure = t
        throw t
    } finally {
      release = System.nanoTime()
      var error = failure
      owned.reverseIterator.foreach { e =>
        try e.mem.cacheBuilder.clearCache(blocking=true)
        catch {
          case NonFatal(t) =>
            if (error == null) error = t else error.addSuppressed(t)
        }
      }
      if (failure == null && error != null) throw error
    }
    val done = System.nanoTime()
    Result(rows,schemas,shared,plans,prepared,times,done-release,done-start)
  }
}
