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

import java.nio.file.Files
import scala.util.control.NonFatal

import org.apache.spark.sql.Row
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.util.Utils

/** CPU checks for batch-local reuse over immutable Parquet inputs. */
object PairTests {
  def main(args: Array[String]): Unit = {
    val s = SparkSession.builder().appName("Paired CTE regression checks")
      .config("spark.sql.ansi.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    val root = Files.createTempDirectory("pair-reuse-test")
    try {
      def view(name: String, size: Long, columns: String*): Unit = {
        val path = root.resolve(name).toString
        s.range(size).selectExpr(columns: _*).write.parquet(path)
        s.read.parquet(path).createOrReplaceTempView(name)
      }
      view("facts", 12, "id % 4 AS k", "CASE WHEN id % 4 <> 3 THEN id END AS v")
      view("other_facts", 12, "id % 4 AS k", "CASE WHEN id % 4 <> 3 THEN id + 100 END AS v")
      // Two dimension rows per key make join multiplicity observable.
      view("labels", 8, "id % 4 AS k", "id % 4 AS label")
      val initialRdds = s.sparkContext.getPersistentRDDs.keySet.toSet
      def cleaned(): Unit = {
        require(s.sharedState.cacheManager.isEmpty, "A cache entry escaped the pair")
        require(s.sparkContext.getPersistentRDDs.keySet == initialRdds, "A persisted RDD escaped")
      }

      def grouped(source: String = "facts", predicate: String = "f.k >= 0"): String =
        s"""SELECT d.label AS grp, sum(f.v) AS total, count(*) AS n
           |FROM $source f JOIN labels d ON f.k = d.k
           |WHERE $predicate GROUP BY d.label""".stripMargin
      def first(body: String): String =
        s"WITH grouped AS ($body) SELECT grp, total, n FROM grouped ORDER BY grp"
      def second(body: String): String =
        s"""WITH renamed AS ($body)
           |SELECT total AS amount FROM renamed WHERE grp >= 1
           |UNION ALL SELECT total AS amount FROM renamed WHERE grp >= 2
           |ORDER BY amount NULLS FIRST""".stripMargin

      val pair = Vector(first(grouped()), second(grouped()))
      val expected = Vector(
        Vector(Row(0L, 24L, 6L), Row(1L, 30L, 6L), Row(2L, 36L, 6L), Row(3L, null, 6L)),
        Vector(Row(null), Row(null), Row(30L), Row(36L), Row(36L)))
      val schemas = pair.map(sql => s.sql(sql).schema.json)
      for (enabled <- Vector(false, true)) {
        val result = PairReuse.collect(s, pair, enabled)
        require(result.shared.nonEmpty == enabled, "Unexpected reuse decision for renamed CTEs")
        require(result.schemas == schemas && result.rows == expected, "Schema or row mismatch")
        cleaned()
      }

      def fallback(name: String, sql: Vector[String], rows: Vector[Vector[Row]]): Unit = {
        val result = PairReuse.collect(s, sql, enabled = true)
        require(result.shared.isEmpty, s"Unsafe reuse for $name")
        require(result.rows == rows, s"Wrong output for $name")
        require(result.schemas == sql.map(q => s.sql(q).schema.json), s"Wrong schema for $name")
        cleaned()
      }
      fallback("different literal", Vector(pair.head, second(grouped(predicate = "f.k >= 2"))),
        expected.updated(1, Vector(Row(null), Row(null), Row(36L), Row(36L))))
      fallback("different input", Vector(pair.head, second(grouped(source = "other_facts"))),
        expected.updated(1, Vector(Row(null), Row(null), Row(630L), Row(636L), Row(636L))))
      // Both guards preserve all rows here while exercising the unsafe operator checks.
      for ((name, body) <- Seq(
          "volatile predicate" -> grouped(predicate = "rand(17) < 1.0"),
          "limit" -> grouped(source = "(SELECT * FROM facts LIMIT 32)"))) {
        fallback(name, Vector(first(body), second(body)), expected)
      }
      fallback("no CTE", Vector("SELECT 1 AS a", "SELECT 2 AS b"),
        Vector(Vector(Row(1)), Vector(Row(2))))
      s.conf.set("spark.sql.ansi.enabled",true)
      try fallback("ANSI", pair, expected) finally s.conf.set("spark.sql.ansi.enabled",false)

      // The two groups with key 0 must collapse in a membership test but remain separate
      // for a regular projection. A null key makes NOT IN unknown for non-matches.
      view("keys_input", 4, "id AS g", "CASE WHEN id = 3 THEN NULL ELSE id % 2 END AS k")
      val keys = "WITH t AS (SELECT g, min(k) AS x FROM keys_input GROUP BY g) "
      val membership = keys + "SELECT k FROM facts WHERE k IN (SELECT x FROM t) ORDER BY k"
      val anti = keys + "SELECT k FROM facts WHERE k NOT IN (SELECT x FROM t) ORDER BY k"
      val bag = keys + "SELECT x FROM t ORDER BY x NULLS FIRST"
      val exists = Vector.fill(3)(Row(0L)) ++ Vector.fill(3)(Row(1L))
      val compact = PairReuse.collect(s, Vector(membership,anti), enabled=true)
      require(compact.rows == Vector(exists,Vector.empty[Row]))
      require(compact.shared.map(_.mode) == Vector("membership"))
      require(compact.shared.head.first.rows == 3 && compact.shared.head.second.rows == 3)
      cleaned()
      val mixed = PairReuse.collect(s, Vector(membership,bag), enabled=true)
      require(mixed.rows == Vector(exists, Vector(Row(null),Row(0L),Row(0L),Row(1L))))
      require(mixed.shared.map(_.mode) == Vector("rows"))
      cleaned()

      // An identically named nested CTE can carry a different threshold.
      def nested(n: Int): String =
        s"""WITH bound AS (SELECT max(k) AS m FROM labels WHERE k <= $n),
           |t AS (SELECT k, count(*) AS n FROM facts GROUP BY k HAVING k <= (SELECT m FROM bound))
           |SELECT k FROM t ORDER BY k""".stripMargin
      val small = Vector(Row(0L),Row(1L))
      val sameNested = PairReuse.collect(s, Vector(nested(1),nested(1)), enabled=true)
      require(sameNested.rows == Vector(small,small) && sameNested.shared.size == 1)
      cleaned()
      fallback("nested literal", Vector(nested(1),nested(2)), Vector(small,small :+ Row(2L)))

      def floating(expr: String): String =
        s"WITH t AS (SELECT max($expr) AS x FROM facts WHERE k = 1) SELECT x FROM t"
      val rounded = Vector(floating("(CAST(k AS DOUBLE) + 1D) + 1E16D"),
        floating("CAST(k AS DOUBLE) + (1D + 1E16D)"))
      fallback("floating reassociation", rounded, rounded.map(q => s.sql(q).collect().toVector))
      val decimal = "WITH t AS (SELECT max((CAST(k AS DECIMAL(10,2))+1.0)+2.0) AS x FROM facts) SELECT x FROM t"
      fallback("nested decimal arithmetic", Vector(decimal,decimal),
        Vector.fill(2)(s.sql(decimal).collect().toVector))

      // Trigger a consumer failure after the first statement has read the shared input.
      val failing = s"""WITH grouped AS (${grouped()})
         |SELECT CASE WHEN grp = 3 THEN CAST(raise_error('pair_consumer_failed') AS BIGINT)
         |ELSE total END FROM grouped""".stripMargin
      s.sparkContext.setLogLevel("OFF")
      val failed = try {
        PairReuse.collect(s, Vector(pair.head, failing), enabled = true)
        false
      } catch {
        case NonFatal(e) =>
          Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
            .exists(t => Option(t.getMessage).exists(_.contains("pair_consumer_failed")))
      } finally s.sparkContext.setLogLevel("ERROR")
      require(failed, "Expected the second consumer to raise its original error")
      cleaned()
      s.read.parquet(root.resolve("other_facts").toString).createOrReplaceTempView("facts")
      val rebound = PairReuse.collect(s, pair, enabled = true)
      require(rebound.shared.nonEmpty && rebound.rows.head.head == Row(0L, 624L, 6L),
        "A later pair saw stale data after a view changed")
      cleaned()
      println("Paired CTE regression checks passed.")
    } finally {
      try s.stop() finally Utils.deleteRecursively(root.toFile)
    }
  }
}
