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

package org.apache.spark.sql.rapids.execution

import scala.collection.mutable.ArrayBuffer

import ai.rapids.cudf.{Rmm, Table}
import com.nvidia.spark.rapids._
import com.nvidia.spark.rapids.Arm.{closeOnExcept, withResource}

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, ExprId}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.rapids.GpuLessThan
import org.apache.spark.sql.types.{DataType, IntegerType}
import org.apache.spark.sql.vectorized.ColumnarBatch

class ConditionalJoinSizingSuite extends RmmSparkRetrySuiteBase {
  private def ref(i: Int): GpuBoundReference =
    GpuBoundReference(i, IntegerType, nullable = false)(ExprId(i), s"c$i")

  private def batch(keys: Seq[Int], values: Seq[Int]): LazySpillableColumnarBatch = {
    withResource(new Table.TestBuilder()
        .column(keys.map(Int.box): _*)
        .column(values.map(Int.box): _*).build()) { table =>
      withResource(GpuColumnVector.from(table, Array[DataType](IntegerType, IntegerType))) { cb =>
        LazySpillableColumnarBatch(cb, "test")
      }
    }
  }

  private def payloadPairs(cb: ColumnarBatch): Seq[(Int, Int)] = {
    val columns = GpuColumnVector.extractBases(cb)
    withResource(columns(1).copyToHost()) { probe =>
      withResource(columns(3).copyToHost()) { build =>
        (0 until cb.numRows()).map(i => (probe.getInt(i), build.getInt(i)))
      }
    }
  }

  private def checkJoin(
      probeKeys: Seq[Int],
      maxPairs: Int,
      expectedSplits: Seq[Int],
      expectedCandidates: Seq[Option[Long]],
      cached: Boolean = true,
      headroom: Long = 0L,
      strategy: JoinStrategy.JoinStrategy = JoinStrategy.AUTO): Unit = {
    val before = Rmm.getTotalBytesAllocated
    // Six build rows with four distinct keys give a 1.5x estimate for every probe batch.
    val buildKeys = Seq(0, 0, 0, 1, 2, 3)
    val buildValues = Seq(1, 4, 6, 0, 0, 0)
    val expected = for {
      (pk, pv) <- probeKeys.zipWithIndex
      (bk, bv) <- buildKeys.zip(buildValues) if pk == bk && pv < bv
    } yield (pv, bv)
    val keys = Seq(ref(0))
    val condition = GpuLessThan(ref(1), ref(3))
    val attrs = Seq("key", "value").map(AttributeReference(_, IntegerType, nullable = false)())
    val options = JoinOptions(strategy, JoinBuildSideSelection.AUTO,
      targetSize = maxPairs * 2L * Integer.BYTES, logCardinalityEnabled = false,
      sizeEstimateThreshold = 0.75)
    val builds = new LocalGpuMetric
    val reuses = new LocalGpuMetric
    val splits = ArrayBuffer.empty[Int]
    val candidates = ArrayBuffer.empty[Option[Long]]

    withResource(batch(buildKeys, buildValues)) { build =>
      withResource(batch(probeKeys, probeKeys.indices)) { probe =>
        withResource(SpillableColumnarBatch(GpuColumnVector.incRefCounts(build.getBatch),
            SpillPriorities.ACTIVE_ON_DECK_PRIORITY)) { source =>
          withResource(new HashBuildCache) { cache =>
            val provider = if (cached) {
              new CachedHashBackendProvider(GpuBuildRight, true, HashBuildDemandId(1, 1, 0),
                cache, HashBuildKey.fromExpressions(Seq.empty, keys, false, false),
                filtered => HashBuildFactory.create(source, keys, false, false, None, filtered),
                HashBuildMetrics(builds = builds, reuses = reuses))
            } else {
              OnDemandHashBackendProvider
            }
            withResource(new ConditionalHashJoinIterator(
                build, keys, None, Iterator.single(probe), keys, attrs,
                LazyCompiledCondition(condition, 2, 2), options, Inner, GpuBuildRight, false,
                Some(condition), NoopMetric, NoopMetric, provider) {
              override protected def candidatePoolHeadroom: Long = headroom

              override def prepareJoinBatch(cb: LazySpillableColumnarBatch): HashJoinBatch = {
                val prepared = super.prepareJoinBatch(cb)
                closeOnExcept(prepared) { batch =>
                  assert(!batch.plan.exactCountIsFinal)
                  candidates += batch.operation.flatMap(_.exactOutputRows)
                  batch
                }
              }

              override protected def splitAndSave(
                  cb: ColumnarBatch,
                  numBatches: Int,
                  oom: Option[Throwable]): Unit = {
                assert(oom.isEmpty)
                splits += numBatches
                super.splitAndSave(cb, numBatches, oom)
              }
            }) { join =>
              val actual = join.flatMap(cb => withResource(cb)(payloadPairs)).toList
              assertResult(expected.sorted)(actual.sorted)
            }
          }
        }
      }
    }
    assertResult(expectedSplits)(splits.toList)
    assertResult(expectedCandidates)(candidates.toList)
    assertResult(if (cached) 1L else 0L)(builds.value)
    assertResult(if (cached) expectedCandidates.size - 1L else 0L)(reuses.value)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  test("AUTO splits skewed equality candidates before applying the residual predicate") {
    // The estimate (12) and final output (11) both fit, but the two gather maps need 24 pairs.
    checkJoin(Seq.fill(8)(0), maxPairs = 16, expectedSplits = Seq(2),
      expectedCandidates = Seq(Some(24L), Some(12L), Some(12L)))
  }

  test("a skewed child is counted again before allocating its maps") {
    // The first split yields four cold keys followed by five hot ones. Only the latter split.
    checkJoin(Seq.fill(4)(1) ++ Seq.fill(5)(0), maxPairs = 14, expectedSplits = Seq(2, 2),
      expectedCandidates = Seq(Some(19L), Some(4L), Some(15L), Some(6L), Some(9L)))
  }

  test("an exact fit does not split") {
    checkJoin(Seq.fill(8)(0), maxPairs = 24, expectedSplits = Seq.empty,
      expectedCandidates = Seq(Some(24L)))
  }

  test("candidate sizing respects the signed index range and bounds split fan-out") {
    import ConditionalHashJoinIterator.candidateSplits
    assert(candidateSplits(0, 1, fail("unexpected pool check")) == 1)
    assert(candidateSplits(Int.MaxValue, Long.MaxValue, fail("unexpected pool check")) == 1)
    assert(candidateSplits(Int.MaxValue.toLong + 1, Long.MaxValue, Long.MaxValue) == 2)
    assert(candidateSplits(Long.MaxValue, 1, 0) == 64)
    assert(candidateSplits(24, 16, 24 * 8 * 16 - 1) == 2)
    assert(candidateSplits(24, 16, 24 * 8 * 16) == 1)
  }

  test("ample pool headroom avoids an extra split while preserving estimated splits") {
    checkJoin(Seq.fill(8)(0), maxPairs = 16, expectedSplits = Seq.empty,
      expectedCandidates = Seq(Some(24L)), headroom = Long.MaxValue)
    checkJoin(Seq.fill(8)(0), maxPairs = 8, expectedSplits = Seq(2),
      expectedCandidates = Seq(Some(24L), Some(12L), Some(12L)), headroom = Long.MaxValue)
  }

  test("AUTO preserves the estimated split when few probe keys match") {
    checkJoin(0 +: Seq.fill(7)(9), maxPairs = 8, expectedSplits = Seq(2),
      expectedCandidates = Seq(Some(3L), Some(3L), Some(0L)))
  }

  test("AUTO retains the estimate when the backend cannot count candidates") {
    checkJoin(Seq.fill(8)(0), maxPairs = 16, expectedSplits = Seq.empty,
      expectedCandidates = Seq(None), cached = false)
  }

  test("forced inner hash with post-processing retains the estimate despite an exact count") {
    checkJoin(Seq.fill(8)(0), maxPairs = 16, expectedSplits = Seq.empty,
      expectedCandidates = Seq(Some(24L)), strategy = JoinStrategy.INNER_HASH_WITH_POST)
  }
}
