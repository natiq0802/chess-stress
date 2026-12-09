// Tilt: do players do worse than their rating predicts after losing several games in a row,
// do they jump straight into the next game, and do losses make them stop?
// Works on the player-game table from PlayerGames.scala.
//
// The key measure is the residual: actual score (1 / 0.5 / 0) minus the expected score, where
// the expected score is what players with the same rating gap, color, and speed actually score
// (see PlayerGames.scala). A player performing exactly at their rating has a mean residual of 0.
//
// usage: spark-shell --deploy-mode client \
//          --conf spark.lichess.playerGames=lichess/analytics/player_games --conf spark.lichess.results=lichess/results \
//          -i Tilt.scala

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

val pgPath  = spark.conf.get("spark.lichess.playerGames", "lichess/analytics/player_games")
val results = spark.conf.get("spark.lichess.results", "lichess/results")

def save(name: String, df: DataFrame): Unit = {
  println(s"\n== $name"); df.show(80, false)
  df.coalesce(1).write.mode("overwrite").option("header", "true").csv(s"$results/$name")
}

// mean residual with its standard error, plus the actual and expected scores
def perf(extra: Column*) = Seq(
  count("*").as("games"),
  round(avg("residual"), 4).as("meanResidual"),
  round(stddev("residual") / sqrt(count("*")), 5).as("stdErr"),
  round(avg("score"), 4).as("meanScore"),
  round(avg("expected"), 4).as("meanExpected"),
  // the same residual against the uncalibrated Elo formula, for comparison
  round(avg(col("score") - col("expectedElo")), 4).as("eloResidual")) ++ extra

def capped(c: String, max: Int) = when(col(c) >= max, lit(s"$max+")).otherwise(col(c).cast("string"))

// Only "established" games: the player's 21st game or later in that speed within the three
// months, so new accounts with provisional ratings do not dominate.
val pg = spark.read.parquet(pgPath).where(col("gameIdx") > 20)
  .select("player", "speed", "elo", "score", "expected", "expectedElo", "residual", "priorLossStreak", "priorWinStreak",
          "lossStreak", "winStreak", "sessionEnd", "sessionGameNo", "idleMinutesBefore", "isLoss", "isWin")
  .withColumn("band", when(col("elo") < 1200, "<1200").when(col("elo") < 1600, "1200-1599")
                      .when(col("elo") < 2000, "1600-1999").otherwise("2000+"))
  .withColumn("prevResult", when(col("sessionGameNo") === 1, "session start")
                            .when(col("priorLossStreak") > 0, "after loss")
                            .when(col("priorWinStreak") > 0, "after win").otherwise("after draw"))
  .cache()

println(s"established player-games: ${pg.count}")

// 1. performance vs the losing (and winning) streak the player brings into the game
save("tilt_loss_streak", pg.withColumn("streak", capped("priorLossStreak", 6))
  .groupBy("streak").agg(perf().head, perf().tail: _*).orderBy(length(col("streak")), col("streak")))
save("tilt_win_streak", pg.withColumn("streak", capped("priorWinStreak", 6))
  .groupBy("streak").agg(perf().head, perf().tail: _*).orderBy(length(col("streak")), col("streak")))

// 2. the same by speed and by rating band (streak 0, 1, 2, 3, 4+)
save("tilt_loss_streak_speed", pg.withColumn("streak", capped("priorLossStreak", 4))
  .groupBy("speed", "streak").agg(perf().head, perf().tail: _*).orderBy("speed", "streak"))
save("tilt_loss_streak_band", pg.withColumn("streak", capped("priorLossStreak", 4))
  .groupBy("band", "streak").agg(perf().head, perf().tail: _*).orderBy("band", "streak"))

// 3. rage-queue: idle time before the next game in the same session, after a loss vs a win,
//    and how the player does depending on how quickly they started again
val inSession = pg.where(col("sessionGameNo") > 1 && col("idleMinutesBefore").isNotNull && col("idleMinutesBefore") >= 0)
  .withColumn("idleBin", when(col("idleMinutesBefore") < 0.25, "a <15s").when(col("idleMinutesBefore") < 1, "b 15-60s")
                        .when(col("idleMinutesBefore") < 5, "c 1-5 min").otherwise("d 5-30 min"))
save("tilt_idle_summary", inSession.groupBy("prevResult").agg(
  count("*").as("games"),
  expr("percentile_approx(idleMinutesBefore * 60, array(0.25, 0.5, 0.75))").cast("array<string>").as("idleSec_p25_p50_p75"))
  .withColumn("idleSec_p25_p50_p75", concat_ws(" ", col("idleSec_p25_p50_p75"))).orderBy("prevResult"))
save("tilt_idle_perf", inSession.where(col("prevResult").isin("after loss", "after win"))
  .groupBy("prevResult", "idleBin").agg(perf().head, perf().tail: _*).orderBy("prevResult", "idleBin"))

// 4. stopping: share of games after which the player ends the session, by the streak that
//    this game completes (e.g. "loss 3" = third loss in a row)
val stop = pg.withColumn("streakType", when(col("isLoss") === 1, "loss").when(col("isWin") === 1, "win").otherwise("draw"))
  .withColumn("streakLen", when(col("isLoss") === 1, col("lossStreak")).when(col("isWin") === 1, col("winStreak")).otherwise(lit(1)))
  .withColumn("streak", when(col("streakLen") >= 6, lit("6+")).otherwise(col("streakLen").cast("string")))
save("tilt_stop", stop.groupBy("streakType", "streak").agg(count("*").as("games"),
  round(avg(col("sessionEnd").cast("int")), 4).as("stopRate")).orderBy(col("streakType"), length(col("streak")), col("streak")))

System.exit(0)
