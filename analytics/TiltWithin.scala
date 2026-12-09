// TiltWithin: robustness check for the tilt result in Tilt.scala.
//
// Concern: a player whose rating is too high for their current strength both loses more
// often (so has more losing streaks) and scores below expectation in every game. That alone
// would make "after a losing streak" look worse, with no tilt at all.
//
// Check: compare each game with the SAME player's other games. The within-player residual is
// the game's residual minus the player's mean residual over all their other established games
// in that speed (leave-one-out mean). Player-level mis-rating cancels out. The leave-one-out
// mean also contains the earlier losses of the streak, which lowers it, so this check if
// anything understates a tilt effect.
//
// usage: spark-shell --deploy-mode client \
//          --conf spark.lichess.playerGames=lichess/analytics/player_games --conf spark.lichess.results=lichess/results \
//          -i TiltWithin.scala

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

val pgPath  = spark.conf.get("spark.lichess.playerGames", "lichess/analytics/player_games")
val results = spark.conf.get("spark.lichess.results", "lichess/results")

def save(name: String, df: DataFrame): Unit = {
  println(s"\n== $name"); df.show(80, false)
  df.coalesce(1).write.mode("overwrite").option("header", "true").csv(s"$results/$name")
}

// same established-games filter as Tilt.scala
val pg = spark.read.parquet(pgPath).where(col("gameIdx") > 20)
  .select("player", "speed", "residual", "priorLossStreak", "priorWinStreak")

val totals = pg.groupBy("player", "speed").agg(count("*").as("n"), sum("residual").as("sumRes"))

val within = pg.join(totals, Seq("player", "speed")).where(col("n") >= 2)
  .withColumn("within", col("residual") - (col("sumRes") - col("residual")) / (col("n") - 1))
  .cache()

println(s"games with a within-player baseline: ${within.count}")

def capped(c: String, max: Int) = when(col(c) >= max, lit(s"$max+")).otherwise(col(c).cast("string"))
val stats = Seq(
  count("*").as("games"),
  round(avg("residual"), 4).as("meanResidual"),
  round(avg("within"), 4).as("meanWithin"),
  round(stddev("within") / sqrt(count("*")), 5).as("stdErrWithin"))

save("tilt_within_loss_streak", within.withColumn("streak", capped("priorLossStreak", 6))
  .groupBy("streak").agg(stats.head, stats.tail: _*).orderBy(length(col("streak")), col("streak")))
save("tilt_within_win_streak", within.withColumn("streak", capped("priorWinStreak", 6))
  .groupBy("streak").agg(stats.head, stats.tail: _*).orderBy(length(col("streak")), col("streak")))
save("tilt_within_loss_speed", within.withColumn("streak", capped("priorLossStreak", 4))
  .groupBy("speed", "streak").agg(stats.head, stats.tail: _*).orderBy("speed", "streak"))

System.exit(0)
