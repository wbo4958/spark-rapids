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
package passlab.filters

import java.nio.file.Files

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join}

/** Compare full output bags on small Parquet tables, including matches with duplicate keys. */
object FilterTests {
  def main(args: Array[String]): Unit = {
    val flag = "spark.passlab.filters.enabled"
    val spark = SparkSession.builder().appName("Filter propagation checks")
      .config("spark.sql.extensions", "passlab.filters.Extensions")
      .config("spark.sql.ansi.enabled", "false")
      .config("spark.sql.adaptive.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.passlab.filters.minTargetBytes", "0")
      .config("spark.passlab.filters.minSizeRatio", "0")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    val root = new Path(Files.createTempDirectory("filter-tests-").toUri)
    try {
      def view(name: String, columns: String, values: String): Unit = {
        val path = new Path(root, name).toString
        spark.sql(s"SELECT * FROM VALUES $values AS input($columns)").write.parquet(path)
        spark.read.parquet(path).createOrReplaceTempView(name)
      }
      // Duplicate selected dimension keys must multiply rows at the original join only.
      view("products", "product_key, tag",
        "(1,'yes'),(1,'yes'),(1,'no'),(2,'yes'),(3,'no'),(NULL,'yes')")
      view("purchases", "sale_key, ticket, price",
        "(1,10,50),(1,11,18),(2,12,90),(2,NULL,15),(3,13,8),(NULL,14,30)")
      view("credits", "refund_key, refund_ticket, amount",
        "(1,10,5),(1,10,5),(1,10,NULL),(3,11,22),(2,NULL,7),(3,13,1),(NULL,14,4)")
      view("orders", "order_key, units", "(1,8),(1,9),(2,4),(3,2),(NULL,1)")

      def bag(rows: Seq[Row]): Map[Row,Int] = rows.groupMapReduce(identity)(_ => 1)(_ + _)
      var checks = 0
      def compare(name: String, sql: String, targets: Set[String] = Set.empty,
                  forbidden: Set[String] = Set.empty): Map[Row,Int] = {
        spark.conf.set(flag, false)
        val original = spark.sql(sql)
        val expected = bag(original.collect().toVector)
        spark.conf.set(flag, true)
        val changed = spark.sql(sql)
        val plan = changed.queryExecution.optimizedPlan
        val repeated = KeyFilter(plan)
        require(repeated.fastEquals(plan), s"$name changed on second application\n$plan\n$repeated")
        // Check the input being reduced. A semi join above the grouped result is insufficient.
        val filtered = plan.collect {
          case j: Join if j.joinType == LeftSemi && !j.left.exists(_.isInstanceOf[Aggregate]) =>
            j.left.output.map(_.name)
        }.flatten.toSet
        require(targets.subsetOf(filtered), s"$name missing ${targets -- filtered}\n$plan")
        require((forbidden intersect filtered).isEmpty, s"$name unsafe filter $filtered\n$plan")
        require(original.schema.json == changed.schema.json, s"$name schema changed")
        val actual = bag(changed.collect().toVector)
        require(actual == expected, s"$name expected $expected, got $actual\n$plan")
        println(s"PASS $name rows=${actual.values.sum} filtered=${filtered.toList.sorted.mkString(",")}")
        checks += 1
        actual
      }

      val grouped = """
        WITH totals AS (
          SELECT s.sale_key, sum(s.price) gross, sum(r.amount) refunds, count(*) nrows
          FROM purchases s JOIN credits r
            ON s.sale_key = r.refund_key AND s.ticket = r.refund_ticket
          GROUP BY s.sale_key
          HAVING sum(s.price) > 2 * sum(r.amount)
        )
        SELECT o.units, t.gross, t.refunds, t.nrows FROM orders o
          JOIN totals t ON o.order_key = t.sale_key
          JOIN products p ON p.product_key = o.order_key
        WHERE p.tag = 'yes'"""
      val joined = compare("grouped totals", grouped, Set("sale_key", "refund_key"))
      require(joined == Map(Row(8,150L,10L,3L) -> 2, Row(9,150L,10L,3L) -> 2))
      // Changing the input partitioning may change the order of floating-point addition.
      compare("floating grouped sum", grouped.replace("sum(s.price)", "sum(CAST(s.price AS DOUBLE))"),
        forbidden = Set("sale_key", "refund_key"))

      val outer = """
        SELECT s.sale_key, s.ticket, r.amount
        FROM purchases s JOIN products p ON s.sale_key = p.product_key
          LEFT JOIN credits r ON s.sale_key = r.refund_key AND s.ticket = r.refund_ticket
        WHERE p.tag = 'yes'"""
      val rows = compare("optional side", outer, Set("refund_key"))
      require(rows == Map(Row(1,10,5) -> 4, Row(1,10,null) -> 2, Row(1,11,null) -> 2,
                          Row(2,12,null) -> 1, Row(2,null,null) -> 1))
      require(compare("empty key set", outer.replace("'yes'", "'absent'")).isEmpty)
      // A literal equality nested in NOT or OR doesn't establish a selective restriction.
      compare("broad negation", outer.replace("p.tag = 'yes'", "NOT (p.tag = 'absent')"),
        forbidden = Set("refund_key"))
      compare("broad disjunction", outer.replace("p.tag = 'yes'", "p.tag = 'yes' OR p.product_key >= 2"),
        forbidden = Set("refund_key"))

      // A null-safe match can contribute, including a null key in the dimension.
      val nullSafe = compare("null-safe join keys", outer.replace(" = p.", " <=> p.")
        .replace(" = r.", " <=> r."), forbidden = Set("refund_key"))
      require(nullSafe.contains(Row(null,14,4)) && nullSafe.contains(Row(2,null,7)))
      val unrelated = compare("different join key",
        outer.replace("s.sale_key = r.refund_key AND ", ""), forbidden = Set("refund_key"))
      require(unrelated(Row(1,11,22)) == 2)

      // Dropping rows from the preserved input based on the optional dimension is illegal.
      val preserved = compare("optional dimension", """
        SELECT s.sale_key, s.ticket, p.tag
        FROM purchases s LEFT JOIN (SELECT * FROM products WHERE tag = 'yes') p
          ON s.sale_key = p.product_key""", forbidden = Set("sale_key"))
      require(preserved.contains(Row(3,13,null)) && preserved.contains(Row(null,14,null)))
      val threshold = "spark.sql.autoBroadcastJoinThreshold"
      val previous = spark.conf.get(threshold)
      spark.conf.set(threshold, "-1")
      try compare("broadcast disabled", outer, forbidden = Set("refund_key"))
      finally spark.conf.set(threshold, previous)
      spark.conf.set("spark.passlab.filters.minTargetBytes", Long.MaxValue.toString)
      compare("size guard", outer, forbidden = Set("refund_key"))
      println(s"VERIFIED $checks filter propagation checks")
    } finally {
      try root.getFileSystem(spark.sparkContext.hadoopConfiguration).delete(root, true)
      finally spark.stop()
    }
  }
}
