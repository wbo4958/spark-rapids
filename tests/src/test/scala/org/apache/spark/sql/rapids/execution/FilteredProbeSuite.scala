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

import ai.rapids.cudf.{ColumnVector, ColumnView, Rmm, Table}
import com.nvidia.spark.rapids._
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.jni.RmmSpark

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, ExprId}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.types.{BooleanType, DataType, IntegerType, StringType}
import org.apache.spark.sql.vectorized.ColumnarBatch

class FilteredProbeSuite extends RmmSparkRetrySuiteBase {
  private val key = GpuBoundReference(0, IntegerType, nullable = false)(ExprId(0), "k")
  private val predicate = GpuTieredProject(Seq(Seq(
    GpuBoundReference(1, BooleanType, nullable = true)(ExprId(1), "keep"))))
  private val streamTypes = Seq(IntegerType, BooleanType, IntegerType, StringType)
  private val streamAttrs = streamTypes.zipWithIndex.map { case (dt, i) =>
    AttributeReference(s"c$i", dt)()
  }
  private val mask = Seq[java.lang.Boolean](false, true, null, true, true, false)

  private def data(table: Table, types: Seq[DataType]): LazySpillableColumnarBatch =
    withResource(table) { t =>
      withResource(GpuColumnVector.from(t, types.toArray)) { batch =>
        LazySpillableColumnarBatch(batch, "test")
      }
    }

  private def withJoin(
      side: GpuBuildSide,
      keep: Seq[java.lang.Boolean] = mask,
      build: Seq[Int] = Seq(0, 1, 1),
      expectedBatches: Int = 1)(check: HashJoinIterator => Unit): Unit = {
    val before = Rmm.getTotalBytesAllocated
    val rows = new LocalGpuMetric
    val batches = new LocalGpuMetric
    val filtered = new FilteredProbe(predicate, batches, rows, NoopMetric, NoopMetric)
    val options = new RapidsConf(new SparkConf()).getJoinOptions(1024 * 1024)
    val ids = keep.indices
    val stream = new Table.TestBuilder()
      .column(ids.map(i => Int.box(i % 3)): _*)
      .column(keep: _*)
      .column(ids.map(Int.box): _*)
      .column(ids.map(i => s"payload-$i"): _*)
    val built = new Table.TestBuilder()
      .column(build.map(Int.box): _*)
      .column(build.indices.map(Int.box): _*)
    withResource(data(built.build(), Seq(IntegerType, IntegerType))) { b =>
      withResource(data(stream.build(), streamTypes)) { s =>
        withResource(new HashJoinIterator(b, Seq(key), Some(JoinBuildSideStats(1.0, false)),
            Iterator.single(s), Seq(key), streamAttrs, options, Inner, side, false, None,
            NoopMetric, NoopMetric) {
          override protected def probeFilter: Option[FilteredProbe] = Some(filtered)
        })(check)
      }
    }
    assertResult(expectedBatches.toLong)(batches.value)
    assertResult(keep.count(java.lang.Boolean.TRUE.equals(_)).toLong)(rows.value)
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  private def pairs(batch: ColumnarBatch, side: GpuBuildSide): Seq[(Int, Int)] = {
    val cols = GpuColumnVector.extractBases(batch)
    val (probe, build) = if (side == GpuBuildLeft) (4, 1) else (2, 5)
    withResource(cols(probe).copyToHost()) { ids =>
      withResource(cols(build).copyToHost()) { bids =>
        withResource(cols(probe + 1).copyToHost()) { payload =>
          (0 until batch.numRows()).map { i =>
            val id = ids.getInt(i)
            assertResult(s"payload-$id")(payload.getJavaString(i))
            (id, bids.getInt(i))
          }
        }
      }
    }
  }

  private def withProbeMap(check: LazySpillableGatherMap => Unit): Unit = {
    val before = Rmm.getTotalBytesAllocated
    def keys(rows: Int*): Table = new Table.TestBuilder().column(rows.map(Int.box): _*).build()
    withResource(keys(2, 0, 2, 1, 0)) { left =>
      withResource(keys(0, 1, 2)) { right =>
        withResource(left.leftDistinctJoinGatherMap(right, false)) { matches =>
          withResource(ColumnVector.fromInts(2, 5, 9)) { ids =>
            withResource(FilteredProbeMap(matches, ids))(check)
          }
        }
      }
    }
    assertResult(before)(Rmm.getTotalBytesAllocated)
  }

  private def values(view: ColumnView): Seq[Int] =
    withResource(view.copyToHost()) { host =>
      (0 until view.getRowCount.toInt).map(i => host.getInt(i))
    }

  test("output reads the sized mapping once, including a shorter prefix with duplicates") {
    withProbeMap { map =>
      Seq(3, 5).foreach { length =>
        val owner = map.withColumnView(0, 5, forSizing = true)(_.asInstanceOf[ColumnVector])
        assertResult(1)(owner.getRefCount)
        map.withColumnView(0, length, forSizing = false) { output =>
          assertResult(owner.getData.getAddress)(output.getData.getAddress)
          assertResult(Seq(9, 2, 9, 5, 2).take(length))(values(output))
        }
        assertResult(0)(owner.getRefCount)
      }
    }
  }

  test("a changed start, a longer request and repeated sizing discard the previous mapping") {
    withProbeMap { map =>
      def size(): ColumnVector =
        map.withColumnView(0, 2, forSizing = true)(_.asInstanceOf[ColumnVector])
      val first = size()
      val second = size()
      assertResult(0)(first.getRefCount)
      assertResult(Seq(2, 9))(map.withColumnView(1, 2, forSizing = false)(values))
      assertResult(0)(second.getRefCount)
      val third = size()
      assertResult(Seq(9, 2, 9))(map.withColumnView(0, 3, forSizing = false)(values))
      assertResult(0)(third.getRefCount)
    }
  }

  test("a retry, spill or failed gather cannot keep a sized mapping alive") {
    withProbeMap { map =>
      def size(): ColumnVector =
        map.withColumnView(0, 4, forSizing = true)(_.asInstanceOf[ColumnVector])
      val checkpointed = size()
      map.checkpoint()
      assertResult(0)(checkpointed.getRefCount)
      val restored = size()
      map.restore()
      assertResult(0)(restored.getRefCount)
      val spilled = size()
      map.allowSpilling()
      assertResult(0)(spilled.getRefCount)
      val failed = size()
      intercept[IllegalStateException] {
        map.withColumnView(0, 2, forSizing = false) { _ =>
          throw new IllegalStateException("injected gather failure")
        }
      }
      assertResult(0)(failed.getRefCount)
      assertResult(Seq(9, 2))(map.withColumnView(0, 2, forSizing = false)(values))
      // Simulate closing after the sizing stage without consuming the pending output.
      assertResult(1)(size().getRefCount)
    }
  }

  Seq(GpuBuildLeft, GpuBuildRight).foreach { side =>
    test(s"$side composes duplicate matches in slices and replays a checkpoint") {
      withJoin(side) { join =>
        withResource(join.setupNextGatherer().get) { gather =>
          assertResult(5L)(gather.numRowsLeft)
          val first = withResource(gather.gatherNext(2))(pairs(_, side))
          gather.checkpoint()
          withResource(gather.getBitSizeMap(2))(sizes => assertResult(2L)(sizes.getRowCount))
          val middle = withResource(gather.gatherNext(2))(pairs(_, side))
          gather.restore()
          assertResult(3L)(gather.numRowsLeft)
          assertResult(middle)(withResource(gather.gatherNext(2))(pairs(_, side)))
          gather.allowSpilling()
          val last = withResource(gather.gatherNext(1))(pairs(_, side))
          assert(gather.isDone)
          assertResult(Seq((1, 1), (1, 2), (3, 0), (4, 1), (4, 2)))(
            (first ++ middle ++ last).sorted)
        }
      }
    }
  }

  test("an empty stream, an empty build, a false mask and no matches release the probe") {
    withJoin(GpuBuildRight, keep = Seq.empty)(join => assert(!join.hasNext))
    withJoin(GpuBuildLeft, build = Seq.empty)(join => assert(!join.hasNext))
    withJoin(GpuBuildRight, keep = Seq(false, null))(join => assert(!join.hasNext))
    withJoin(GpuBuildLeft, build = Seq(42))(join => assert(!join.hasNext))
  }

  test("an all-true mask retains the original row positions") {
    withJoin(GpuBuildRight, keep = Seq(true, true, true)) { join =>
      val rows = withResource(join.next())(pairs(_, GpuBuildRight))
      assertResult(Seq((0, 0), (1, 1), (1, 2)))(rows.sorted)
      assert(!join.hasNext)
    }
  }

  test("closing a partially consumed gatherer releases both spillable maps") {
    withJoin(GpuBuildLeft) { join =>
      withResource(join.setupNextGatherer().get) { gather =>
        withResource(gather.gatherNext(1))(batch => assertResult(1)(batch.numRows()))
        gather.allowSpilling()
        assert(!gather.isDone)
      }
    }
  }

  test("a split retry recomputes row positions for each half and counts only committed rows") {
    // Each split must retain at least 100 rows for SplittableJoinIterator to retry.
    val keep = (0 until 512).map(i => Boolean.box(i % 5 == 1))
    withJoin(GpuBuildRight, keep, Seq(0, 1, 2), expectedBatches = 2) { join =>
      RmmSpark.getAndResetNumSplitRetryThrow(1)
      RmmSpark.forceSplitAndRetryOOM(RmmSpark.getCurrentThreadId, 1,
        RmmSpark.OomInjectionType.GPU.ordinal, 0)
      val result = join.flatMap(cb => withResource(cb)(pairs(_, GpuBuildRight))).toList
      assertResult(1)(RmmSpark.getAndResetNumSplitRetryThrow(1))
      assertResult(keep.indices.filter(keep(_)).map(i => (i, i % 3)))(result.sorted)
    }
  }
}
