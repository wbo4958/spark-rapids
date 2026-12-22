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

object MultiWarehouseTest {
  def run(s: SparkSession): Unit = {
    import s.implicits._
    val flag = "spark.passlab.enabled"
    val saved = s.conf.getOption(flag)
    val name = "self_test_" + UUID.randomUUID().toString.replace("-", "")
    val root = new Path(Files.createTempDirectory("self-test-").toUri)
    val path = new Path(root, "items").toString
    try {
      // The second value of key 1 is visible only to the inner scan.
      Seq(
        (Some(1), Some(4), 1), (Some(1), Some(4), 1), (Some(1), Some(5), 0),
        (Some(1), None, 1), (Some(2), Some(5), 1), (Some(2), None, 1),
        (Some(3), Some(6), 1), (Some(3), Some(6), 1),
        (None, Some(7), 1), (None, Some(8), 1)
      ).toDF("k", "v", "visible").write.parquet(path)
      s.read.parquet(path).createTempView(name)

      def compare(predicate: String, expectWindow: Boolean): Seq[String] = {
        val query = s"SELECT a.* FROM $name a WHERE $predicate"
        val results = Seq(false, true).map { enabled =>
          s.conf.set(flag, enabled.toString)
          val df = s.sql(query)
          val plan = df.queryExecution.optimizedPlan
          assert(plan.exists(_.isInstanceOf[Window]) == (enabled && expectWindow), plan)
          df.collect().map(_.toString).sorted.toSeq
        }
        assert(results.head == results.last, query)
        results.head
      }

      val exists = s"EXISTS (SELECT * FROM $name b WHERE b.v <> a.v AND a.k = b.k)"
      assert(compare(s"a.visible = 1 AND $exists", expectWindow = true) ==
        Seq("[1,4,1]", "[1,4,1]"))
      compare(s"NOT $exists", expectWindow = false)
      compare(s"$exists OR a.visible = 0", expectWindow = false)
      compare(s"EXISTS (SELECT * FROM $name b WHERE a.k = b.k AND a.v <> b.visible)", false)
      compare(s"EXISTS (SELECT * FROM $name b WHERE a.k = b.k AND a.v <> b.v AND b.visible = 1)", false)
      compare(s"EXISTS (SELECT * FROM $name b WHERE a.k <=> b.k AND a.v <> b.v)", false)
    } finally {
      saved.fold(s.conf.unset(flag))(v => s.conf.set(flag, v))
      s.catalog.dropTempView(name)
      root.getFileSystem(s.sparkContext.hadoopConfiguration).delete(root, true)
    }
  }
}
