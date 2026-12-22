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

import java.nio.file.Files
import java.util.UUID

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.Window

object WitnessSetTest {
  def run(s: SparkSession): Unit = {
    import s.implicits._
    val flag = "spark.passlab.enabled"
    val saved = s.conf.getOption(flag)
    val name = "witness_test_" + UUID.randomUUID().toString.replace("-", "")
    val eligible = name + "_eligible"
    val root = new Path(Files.createTempDirectory("witness-test-").toUri)
    val path = new Path(root, "facts").toString
    try {
      Seq(
        (Some(1), Some(4), 0), (Some(1), Some(5), 1),
        (Some(1), None, 1), (Some(1), None, 1),
        (Some(2), None, 1), (Some(2), Some(5), 1),
        (Some(3), Some(2), 1), (Some(3), Some(7), 1),
        (None, Some(4), 1), (None, Some(5), 1)
      ).toDF("k", "v", "visible").write.parquet(path)
      s.read.parquet(path).createTempView(name)
      Seq(Some(1), Some(1), Some(2), None).toDF("k").createTempView(eligible)

      val start = s"""WITH pairs AS (
        SELECT a.k, a.v AS low, b.v AS high FROM $name a, $name b
        WHERE a.k = b.k AND a.v <> b.v"""
      val main = s") SELECT t.* FROM $name t WHERE t.visible = 1 AND "
      val first = "t.k IN (SELECT k FROM pairs)"
      val second = s"t.k IN (SELECT x.k FROM $eligible x, pairs p WHERE x.k = p.k)"
      def compare(sql: String, expectWindow: Boolean): Seq[String] = {
        val results = Seq(false, true).map { enabled =>
          s.conf.set(flag, enabled.toString)
          val df = s.sql(sql)
          val plan = df.queryExecution.optimizedPlan
          assert(plan.exists(_.isInstanceOf[Window]) == (enabled && expectWindow), plan)
          df.collect().map(_.toString).sorted.toSeq
        }
        assert(results.head == results.last, sql)
        results.head
      }

      val expected = Seq("[1,5,1]", "[1,null,1]", "[1,null,1]")
      assert(compare(start + main + s"$first AND $second", true) == expected)
      compare(start + main + s"($first OR $second)", false)
      compare(start + " AND b.visible = 0" + main + s"$first AND $second", false)
      compare(start + main + s"$first AND NOT $second", false)
      compare(start + main + s"$first AND " +
        s"t.k IN (SELECT x.k FROM $eligible x, pairs p WHERE x.k = p.low)", false)
    } finally {
      saved.fold(s.conf.unset(flag))(v => s.conf.set(flag, v))
      s.catalog.dropTempView(eligible)
      s.catalog.dropTempView(name)
      root.getFileSystem(s.sparkContext.hadoopConfiguration).delete(root, true)
    }
  }
}
