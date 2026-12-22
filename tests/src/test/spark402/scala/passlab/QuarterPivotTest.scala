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
import org.apache.spark.sql.catalyst.plans.logical.WithCTE

object QuarterPivotTest {
  def run(s: SparkSession): Unit = {
    val flag = "spark.passlab.enabled"
    val previous = s.conf.getOption(flag)
    val sql = """
      WITH a AS (
        SELECT k, p, y, sum(v) AS amt FROM VALUES
          ('x', 1, 7, 1.25), ('x', 1, 7, 3.25), ('x', 2, 7, NULL),
          ('x', 2, 8, 6.00), ('z', 1, 7, 1.00),
          (NULL, 1, 7, 2.00), (NULL, 2, 7, 3.00) AS t(k, p, y, v)
        GROUP BY k, p, y),
      b AS (
        SELECT k, p, y, sum(v) AS amt FROM VALUES
          ('x', 1, 7, 1.00), ('x', 2, 7, 2.00),
          ('z', 1, 7, 1.00), ('z', 2, 7, 3.00),
          (NULL, 1, 7, 2.00), (NULL, 2, 7, 3.00) AS t(k, p, y, v)
        GROUP BY k, p, y)
      SELECT u.k, u.amt, v.amt, w.amt, z.amt
      FROM a u, a v, b w, b z
      WHERE u.k = v.k AND w.k = z.k AND u.k = w.k
        AND u.p = 1 AND v.p = 2 AND w.p = 1 AND z.p = 2
        AND u.y = 7 AND v.y = 7 AND w.y = 7 AND z.y = 7
      ORDER BY u.k"""
    try {
      s.conf.set(flag, false)
      val baseline = s.sql(sql)
      assert(baseline.queryExecution.analyzed.isInstanceOf[WithCTE])
      val expected = baseline.collect().toList
      assert(expected.size == 1 && expected.head.isNullAt(2))
      s.conf.set(flag, true)
      val optimized = s.sql(sql)
      assert(!optimized.queryExecution.analyzed.isInstanceOf[WithCTE])
      assert(optimized.schema == baseline.schema)
      assert(optimized.collect().toList == expected)
      for (unsafe <- Seq(sql.replace("v.y = 7", "v.y = 8"),
          sql.replace("v.p = 2", "v.p = 1"), sql.replace("u.k = v.k", "u.k <=> v.k"))) {
        assert(s.sql(unsafe).queryExecution.analyzed.isInstanceOf[WithCTE])
      }
    } finally {
      previous.fold(s.conf.unset(flag))(s.conf.set(flag, _))
    }
  }
}
