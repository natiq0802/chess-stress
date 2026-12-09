// Matchmaking: how well do ratings predict results, and how fair are the pairings?
// Works on the clean games table (one row per game, from white's side).
//
// usage: spark-shell --deploy-mode client \
//          --conf spark.lichess.clean=lichess/clean --conf spark.lichess.results=lichess/results \
//          -i Matchmaking.scala

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

val cleanPath = spark.conf.get("spark.lichess.clean", "lichess/clean")
val results   = spark.conf.get("spark.lichess.results", "lichess/results")

def save(name: String, df: DataFrame): Unit = {
  println(s"\n== $name"); df.show(60, false)
  df.coalesce(1).write.mode("overwrite").option("header", "true").csv(s"$results/$name")
}

// only the columns used here are cached (the clock arrays would not fit in memory)
val games = spark.read.parquet(cleanPath)
  .select("speed", "isTournament", "whiteElo", "blackElo", "whiteScore")
  .withColumn("diff", col("whiteElo") - col("blackElo"))
  .withColumn("expected", lit(1.0) / (lit(1.0) + pow(lit(10.0), -col("diff") / 400.0)))
  .withColumn("avgElo", (col("whiteElo") + col("blackElo")) / 2)
  .withColumn("band", when(col("avgElo") < 1200, "<1200").when(col("avgElo") < 1600, "1200-1599")
                      .when(col("avgElo") < 2000, "1600-1999").otherwise("2000+"))
  .withColumn("isDraw", (col("whiteScore") === 0.5).cast("int"))
  .cache()

// 1. calibration: games grouped by the Elo-expected score, actual score in each group
save("mm_calibration", games
  .withColumn("expBin", round(floor(col("expected") * 20) / 20 + 0.025, 3))
  .groupBy("speed", "expBin")
  .agg(count("*").as("games"), round(avg("expected"), 4).as("meanExpected"),
       round(avg("whiteScore"), 4).as("meanActual"))
  .orderBy("speed", "expBin"))

// 2. overall accuracy by speed and rating band: Brier score of the Elo prediction,
//    white's edge (actual - expected), and draw rate
def accuracy(keys: String*) = games.groupBy(keys.map(col): _*).agg(
  count("*").as("games"),
  round(avg(pow(col("whiteScore") - col("expected"), 2)), 4).as("brier"),
  round(avg(col("whiteScore") - col("expected")), 4).as("whiteEdge"),
  round(avg("isDraw"), 4).as("drawRate"),
  round(avg(abs(col("diff"))), 1).as("meanAbsDiff")).orderBy(keys.map(col): _*)
save("mm_accuracy_speed", accuracy("speed"))
save("mm_accuracy_band", accuracy("band"))
save("mm_accuracy_speed_band", accuracy("speed", "band"))

// 3. pairing fairness: how far apart are the two ratings, pool games vs tournaments
save("mm_rating_gap", games.groupBy("speed", "isTournament").agg(
  count("*").as("games"),
  expr("percentile_approx(abs(diff), array(0.5, 0.9, 0.99))").cast("array<string>").as("absDiff_p50_p90_p99"),
  round(avg((abs(col("diff")) > 200).cast("int")), 4).as("shareOver200"))
  .withColumn("absDiff_p50_p90_p99", concat_ws(" ", col("absDiff_p50_p90_p99")))
  .orderBy("speed", "isTournament"))

// 4. upsets: when the rating gap is at least 100, how often does the lower-rated player win?
save("mm_upsets", games.where(abs(col("diff")) >= 100)
  .withColumn("gapBin", when(abs(col("diff")) < 200, "100-199").when(abs(col("diff")) < 300, "200-299")
                        .when(abs(col("diff")) < 400, "300-399").otherwise("400+"))
  .withColumn("underdogScore", when(col("diff") > 0, lit(1.0) - col("whiteScore")).otherwise(col("whiteScore")))
  .withColumn("underdogExpected", when(col("diff") > 0, lit(1.0) - col("expected")).otherwise(col("expected")))
  .groupBy("gapBin").agg(count("*").as("games"),
    round(avg((col("underdogScore") === 1.0).cast("int")), 4).as("underdogWinRate"),
    round(avg("underdogScore"), 4).as("underdogScore"),
    round(avg("underdogExpected"), 4).as("underdogExpected"))
  .orderBy("gapBin"))

System.exit(0)
