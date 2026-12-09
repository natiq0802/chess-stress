// PlayerGames: turn the clean games table (one row per game) into one row per player per
// game, ordered in time, with the features the tilt and churn analyses need.
//
// Ratings on Lichess are separate for each speed (bullet, blitz, ...), so a player's
// history is ordered within (player, speed). A session is a run of games in the same
// speed with less than 30 minutes between consecutive games.
//
// usage: spark-shell --deploy-mode client \
//          --conf spark.lichess.clean=lichess/clean --conf spark.lichess.playerGames=lichess/analytics/player_games \
//          -i PlayerGames.scala

import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

spark.conf.set("spark.sql.session.timeZone", "UTC")

val cleanPath = spark.conf.get("spark.lichess.clean", "lichess/clean")
val outPath   = spark.conf.get("spark.lichess.playerGames", "lichess/analytics/player_games")
val sessionGapMinutes = 30

val games = spark.read.parquet(cleanPath)

// Game length from the clocks: each side used (base + increment * its moves - its last
// clock reading) seconds. A side that never moved used no time.
def used(clock: String) = when(size(col(clock)) > 0,
  col("baseSeconds") + col("incrementSeconds") * size(col(clock)) - element_at(col(clock), -1)).otherwise(0)
val duration = used("whiteClock") + used("blackClock")

// each game appears twice: once from white's side and once from black's
def side(isWhite: Boolean) = {
  val (me, opp) = if (isWhite) ("white", "black") else ("black", "white")
  games.select(
    col("gameId"), col("startTime"), col("month"), col("speed"), col("isTournament"),
    col(s"${me}Id").as("player"), col(s"${opp}Id").as("opponent"),
    col(s"${me}Elo").as("elo"), col(s"${opp}Elo").as("oppElo"),
    col(s"${me}RatingDiff").as("ratingDiff"),
    (if (isWhite) col("whiteScore") else lit(1.0) - col("whiteScore")).as("score"),
    lit(isWhite).as("isWhite"), col("termination"), duration.as("durationSec"))
}

// Expected score. The Elo formula 1 / (1 + 10^((opponent - me) / 400)) is not calibrated for
// Lichess (it rates with Glicko-2): underdogs score more than it predicts, and white has an
// edge. Underdog-heavy situations such as losing streaks would then look like
// over-performance. So the expected score is measured from the data instead: the mean score
// of all players with the same speed, color, and rating gap (25-point bins, capped at 600).
val sides = side(true).unionByName(side(false))
  .withColumn("expectedElo", lit(1.0) / (lit(1.0) + pow(lit(10.0), (col("oppElo") - col("elo")) / 400.0)))
  .withColumn("gapBin", greatest(lit(-24), least(lit(24), round((col("elo") - col("oppElo")) / 25.0))).cast("int"))
val calibration = sides.groupBy("speed", "isWhite", "gapBin").agg(avg("score").as("expected"))

val pg = sides.join(broadcast(calibration), Seq("speed", "isWhite", "gapBin"))
  .withColumn("residual", col("score") - col("expected"))
  .withColumn("isLoss", (col("score") === 0.0).cast("int"))
  .withColumn("isWin", (col("score") === 1.0).cast("int"))

// a player's games in one speed, in time order
val byPlayer = Window.partitionBy("player", "speed").orderBy("startTime", "gameId")
val ts = unix_timestamp(col("startTime"))

val withSessions = pg
  .withColumn("gameIdx", row_number().over(byPlayer))
  .withColumn("minutesSincePrev", (ts - lag(ts, 1).over(byPlayer)) / 60.0)
  .withColumn("minutesToNext", (lead(ts, 1).over(byPlayer) - ts) / 60.0)
  // idle time between the end of the previous game and the start of this one
  .withColumn("idleMinutesBefore", (ts - lag(ts + col("durationSec"), 1).over(byPlayer)) / 60.0)
  .withColumn("newSession", (col("minutesSincePrev").isNull || col("minutesSincePrev") > sessionGapMinutes).cast("int"))
  .withColumn("sessionId", sum("newSession").over(byPlayer.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
  // the player stops after this game: no next game in this speed within 30 minutes
  .withColumn("sessionEnd", col("minutesToNext").isNull || col("minutesToNext") > sessionGapMinutes)

// Streaks (gaps-and-islands): a new group starts at every game that is not a loss and at
// every new session, so inside a group the running count of losses is the length of the
// losing streak that ends at this game. The same is done for wins.
val upToHere = Window.unboundedPreceding
def streak(flag: String, name: String) = { df: org.apache.spark.sql.DataFrame =>
  val grp = s"${name}Grp"
  df.withColumn(grp, sum(when(col(flag) === 0 || col("newSession") === 1, 1).otherwise(0))
                       .over(byPlayer.rowsBetween(upToHere, Window.currentRow)))
    .withColumn(name, sum(flag).over(Window.partitionBy("player", "speed", grp)
                       .orderBy("startTime", "gameId").rowsBetween(upToHere, Window.currentRow)))
    .drop(grp)
}

val withStreaks = withSessions
  .transform(streak("isLoss", "lossStreak"))  // losses in a row ending with this game (same session)
  .transform(streak("isWin", "winStreak"))
  // the streak a player brings INTO this game (0 at the start of a session)
  .withColumn("priorLossStreak", when(col("newSession") === 1, 0)
                                   .otherwise(lag("lossStreak", 1).over(byPlayer)))
  .withColumn("priorWinStreak", when(col("newSession") === 1, 0)
                                   .otherwise(lag("winStreak", 1).over(byPlayer)))
  .withColumn("sessionGameNo", row_number().over(Window.partitionBy("player", "speed", "sessionId").orderBy("startTime", "gameId")))

withStreaks.drop("newSession")
  .write.mode("overwrite").partitionBy("month").parquet(outPath)

val written = spark.read.parquet(outPath)
println(s"player-game rows: ${written.count}")
written.groupBy("speed").agg(count("*").as("rows"), countDistinct("player").as("players"),
  round(avg(col("sessionEnd").cast("int")), 4).as("sessionEndRate")).orderBy(desc("rows")).show(false)

System.exit(0)
