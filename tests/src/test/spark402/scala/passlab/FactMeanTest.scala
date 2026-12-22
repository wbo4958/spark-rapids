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

object FactMeanTest {
  def run(s: SparkSession): Unit = {
    val flag = "spark.passlab.enabled"
    val saved = s.conf.getOption(flag)
    val root = new Path(Files.createTempDirectory("mean-test-").toUri)
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val fact = "facts_" + suffix
    val dim = "keys_" + suffix
    val calendar = "dates_" + suffix
    def register(name: String, rows: String): Unit = {
      val path = new Path(root, name).toString
      s.sql("SELECT * FROM VALUES " + rows).write.parquet(path)
      s.read.parquet(path).createTempView(name)
    }
    try {
      register(fact, """
        (1, 1, 10.00), (1, 2, 1.00), (1, 2, NULL), (1, 3, 100.00),
        (2, 1, 10.00), (2, 2, 5.00), (3, 1, 8.00), (3, 2, 0.00),
        (NULL, 1, 10.00), (NULL, 2, 1.00) AS rows(k, day_id, amount)""")
      register(dim, "(1, 1), (1, 1), (1, 0), (2, 1), (3, 0), (NULL, 1) AS rows(k, active)")
      register(calendar, "(1, 10), (1, 10), (2, 11), (3, 12) AS rows(day_id, n)")
      val sql = s"""
        SELECT f.k, f.amount FROM $fact f, $dim d, $calendar t
        WHERE d.active = 1 AND d.k = f.k AND t.n BETWEEN 10 AND 11 AND t.day_id = f.day_id
          AND f.amount > (
            SELECT 1.3 * avg(g.amount) FROM $fact g, $calendar u
            WHERE g.k = d.k AND u.n BETWEEN 10 AND 11 AND u.day_id = g.day_id)"""
      s.conf.set(flag, false)
      val baseline = s.sql(sql)
      assert(!baseline.queryExecution.analyzed.exists(_.isInstanceOf[Window]))
      val expected = baseline.collect().toList
      // Two calendar rows and two eligible keys produce four rows for k=1.
      // For k=2 the repeated calendar row raises the threshold above 10.
      assert(expected.map(_.getInt(0)) == List.fill(4)(1))
      s.conf.set(flag, true)
      val optimized = s.sql(sql)
      assert(optimized.queryExecution.optimizedPlan.exists(_.isInstanceOf[Window]))
      assert(optimized.schema == baseline.schema)
      assert(optimized.collect().toList == expected)
      Seq(sql.replace("u.n BETWEEN 10 AND 11", "u.n BETWEEN 10 AND 12"),
          sql.replace("u.day_id = g.day_id", "u.day_id = g.k"),
          sql.replace("g.k = d.k", "g.k <=> d.k"),
          sql.replace("d.k = f.k", "d.k = f.day_id")).foreach { query =>
        assert(!s.sql(query).queryExecution.analyzed.exists(_.isInstanceOf[Window]))
      }
    } finally {
      saved.fold(s.conf.unset(flag))(v => s.conf.set(flag, v))
      Seq(fact, dim, calendar).foreach(s.catalog.dropTempView)
      root.getFileSystem(s.sparkContext.hadoopConfiguration).delete(root, true)
    }
  }
}
