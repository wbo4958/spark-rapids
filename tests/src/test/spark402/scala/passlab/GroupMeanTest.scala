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

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.Window

object GroupMeanTest {
  def run(s: SparkSession): Unit = {
    val flag = "spark.passlab.enabled"
    val previous = s.conf.getOption(flag)
    val prefix = """
      WITH grouped AS (
        SELECT k, id, sum(v) AS total FROM VALUES
          ('a', 1, 1.00), ('a', 2, 6.00), ('a', 2, 4.00), ('a', 3, NULL),
          ('b', 4, NULL), ('c', 5, 8.00), (NULL, 6, 1.00), (NULL, 7, 9.00)
          AS data(k, id, v)
        GROUP BY k, id)
      SELECT g.* FROM grouped g WHERE g.total > (
        SELECT avg(p.total) * 1.2 FROM grouped p WHERE """
    val sql = prefix + "g.k = p.k)"
    try {
      s.conf.set(flag, false)
      val baseline = s.sql(sql)
      assert(!baseline.queryExecution.analyzed.exists(_.isInstanceOf[Window]))
      val expected = baseline.collect().toList
      assert(expected.map(_.getInt(1)) == List(2))
      s.conf.set(flag, true)
      val optimized = s.sql(sql)
      assert(optimized.queryExecution.analyzed.exists(_.isInstanceOf[Window]))
      assert(optimized.schema == baseline.schema)
      assert(optimized.collect().toList == expected)
      for (query <- Seq(prefix + "g.k = p.k AND p.id > 1)", prefix + "g.k <=> p.k)", sql + " OR g.id = 6")) {
        val untouched = s.sql(query)
        assert(!untouched.queryExecution.analyzed.exists(_.isInstanceOf[Window]))
      }
    } finally {
      previous.fold(s.conf.unset(flag))(s.conf.set(flag, _))
    }
  }
}
