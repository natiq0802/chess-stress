// Profile: characterize every column of a games table (parsed or clean).
// Writes one CSV per section to the report directory and prints the same tables.
//
// usage: spark-shell --deploy-mode client \
//          --conf spark.lichess.input=lichess/parsed --conf spark.lichess.report=lichess/reports/parsed \
//          -i Profile.scala

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

spark.conf.set("spark.sql.session.timeZone", "UTC")

val inputPath  = spark.conf.get("spark.lichess.input", "lichess/parsed")
val reportPath = spark.conf.get("spark.lichess.report", "lichess/reports/parsed")
val topK = 10

val df = spark.read.parquet(inputPath)
val total = df.count

def save(name: String, out: DataFrame): Unit = {
  println(s"\n== $name")
  out.show(100, false)
  // CSV can't hold arrays, so write them as comma-separated text
  val flat = out.schema.fields.map { f =>
    if (f.dataType.isInstanceOf[ArrayType]) concat_ws(", ", col(f.name).cast("array<string>")).as(f.name)
    else col(f.name)
  }
  out.select(flat: _*).coalesce(1).write.mode("overwrite").option("header", "true").csv(s"$reportPath/$name")
}

val fields = df.schema.fields.toSeq
val scalarFields = fields.filterNot(_.dataType.isInstanceOf[ArrayType])

// one row per column: missing values and distinct counts (1% error)
val missing = fields.map { f =>
  val c = col(f.name)
  val blank = f.dataType match {
    case StringType => c.isNull || trim(c) === "" || c === "?"
    case _: ArrayType => c.isNull || size(c) === 0
    case _ => c.isNull
  }
  sum(when(blank, 1).otherwise(0)).as(f.name + "__missing")
} ++ scalarFields.map(f => approx_count_distinct(col(f.name), 0.01).as(f.name + "__distinct"))

val missingRow = df.agg(missing.head, missing.tail: _*).head
save("columns", fields.map { f =>
  val miss = missingRow.getAs[Long](f.name + "__missing")
  val distinct = if (scalarFields.contains(f)) missingRow.getAs[Long](f.name + "__distinct").toString else "n/a"
  (f.name, f.dataType.simpleString, total, miss, f"${100.0 * miss / total}%.3f", distinct)
}.toDF("column", "type", "rows", "missing", "missingPct", "approxDistinct"))

// numeric columns (and array lengths): min, max, mean, stddev, quartiles
val numeric = fields.collect {
  case f if f.dataType.isInstanceOf[NumericType] => (f.name, col(f.name))
  case f if f.dataType.isInstanceOf[ArrayType] => (f.name + " (length)", size(col(f.name)))
}
if (numeric.nonEmpty) {
  save("numeric", numeric.map { case (name, c) =>
    df.select(c.cast("double").as("v")).agg(
      lit(name).as("column"), min("v").as("min"), max("v").as("max"),
      round(avg("v"), 2).as("mean"), round(stddev("v"), 2).as("stddev"),
      expr("percentile_approx(v, array(0.25, 0.5, 0.75))").as("p25_p50_p75"))
  }.reduce(_ unionByName _))
}

// timestamps: range covered
fields.filter(_.dataType == TimestampType).foreach { f =>
  save(s"range_${f.name}", df.agg(min(f.name).as("min"), max(f.name).as("max")))
}

// categorical columns: most common values
val categorical = fields.filter(f => f.dataType == StringType || f.dataType == BooleanType)
  .map(_.name).filterNot(Set("gameId", "white", "black", "whiteId", "blackId"))
categorical.foreach { name =>
  save(s"top_$name", df.groupBy(col(name).as("value")).count()
    .withColumn("pct", round(col("count") * 100.0 / total, 3))
    .orderBy(desc("count")).limit(topK))
}

// players: how many distinct players, and how many games each plays
val players = df.columns.find(_ == "whiteId").map(_ => ("whiteId", "blackId")).getOrElse(("white", "black"))
val perPlayer = df.select(col(players._1).as("player")).union(df.select(col(players._2).as("player")))
  .groupBy("player").count()
save("games_per_player", perPlayer.agg(
  count("*").as("players"), round(avg("count"), 2).as("meanGames"),
  expr("percentile_approx(count, array(0.25, 0.5, 0.75, 0.9, 0.99))").as("p25_p50_p75_p90_p99"),
  max("count").as("maxGames")))

// usernames that differ only by letter case
if (players._1 == "white") {
  val names = df.select(col("white").as("n")).union(df.select(col("black").as("n"))).distinct()
  save("username_case", names.agg(count("*").as("distinctNames"),
    countDistinct(lower(col("n"))).as("distinctLowercase")))
}

System.exit(0)
