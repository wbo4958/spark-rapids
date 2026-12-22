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
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession

object SharedAggregateTest {
  def run(s: SparkSession): Unit = {
    val root = new Path(Files.createTempDirectory("aggregate-test-").toUri)
    val flag = "spark.passlab.enabled"
    val ansi = "spark.sql.ansi.enabled"
    val previous = Seq(flag, ansi).map(k => k -> s.conf.getOption(k))
    try {
      val data = s.sql("""
        SELECT * FROM VALUES
          (1, 1.25), (1, 1.25), (2, NULL), (2, 2.50), (3, NULL), (NULL, 3.00) AS t(k,v)
        """)
      Seq("parts_a", "parts_b").foreach { table =>
        val path = new Path(root, table).toString
        data.write.parquet(path)
        s.read.parquet(path).createTempView(table)
      }
      def compare(sql: String, expect: Boolean): Unit = {
        def runOne(on: Boolean) = {
          s.conf.set(flag, on)
          Audit.clear()
          val df = s.sql(sql)
          val rows = df.collect().toList
          assert(Audit.names.contains(SharedAggregate.ruleName) == (on && expect), sql)
          (df.schema.json, rows)
        }
        assert(runOne(false) == runOne(true), sql)
      }
      def product(whereA: String, whereB: String, table: String = "parts_a") = s"""
        SELECT a.*, b.* FROM
          (SELECT count(*) n, count(DISTINCT v) d, avg(v) m FROM parts_a WHERE $whereA) a,
          (SELECT count(v) n, count(DISTINCT v) d, avg(v) m FROM $table WHERE $whereB) b"""
      compare(product("k <= 2", "k >= 2"), true)
      compare(product("k BETWEEN 0 AND 1+1", "k BETWEEN 2 AND 5"), true)
      compare(product("v BETWEEN 1 AND 1+2", "v BETWEEN 2 AND 5"), true)
      compare(product("k BETWEEN 1 AND 1", "k BETWEEN 1 AND 1"), false)
      compare(product("rand() BETWEEN 0 AND 1", "k BETWEEN 1 AND 2"), false)
      compare(product("k BETWEEN 1 AND NULL", "k BETWEEN NULL AND 2"), true)
      compare(product("k > 42", "k < 0"), true)
      compare(product("k IS NULL", "k = 3"), true)
      compare(product("k = 1", "k = 2", "parts_b"), false)
      compare(product("k = 1", "k = 1"), false)
      compare(product("k = 1", "rand() < 1"), false)
      compare(product("k = 1", "k = 2").replace("avg(v)", "sum(v)"), false)
      s.conf.set(ansi, true)
      compare(product("k = 1", "k = 2"), false)
    } finally {
      previous.foreach { case (k, v) => v.fold(s.conf.unset(k))(s.conf.set(k, _)) }
      Seq("parts_a", "parts_b").foreach(s.catalog.dropTempView)
      root.getFileSystem(s.sparkContext.hadoopConfiguration).delete(root, true)
    }
  }
}
