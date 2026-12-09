// Clean: drop invalid games, normalize values, and convert to typed columns.
//
// usage: spark-shell --deploy-mode client \
//          --conf spark.lichess.parsed=lichess/parsed --conf spark.lichess.clean=lichess/clean \
//          -i Clean.scala

import org.apache.spark.sql.functions._

spark.conf.set("spark.sql.session.timeZone", "UTC")

val parsedPath = spark.conf.get("spark.lichess.parsed", "lichess/parsed")
val cleanPath  = spark.conf.get("spark.lichess.clean", "lichess/clean")
val reportPath = spark.conf.get("spark.lichess.cleanReport", "lichess/reports/clean")

val parsed = spark.read.parquet(parsedPath)

val validResults = Seq("1-0", "0-1", "1/2-1/2")
val intRe = "^[+-]?[0-9]+$"
val startTime = to_timestamp(concat_ws(" ", col("utcDate"), col("utcTime")), "yyyy.MM.dd HH:mm:ss")

// each game is attributed to the first rule it fails
val dropReason =
  when(!col("result").isin(validResults: _*) || col("termination") === "Unterminated", "unfinished game")
    .when(col("termination") === "Abandoned", "abandoned")
    .when(col("termination") === "Rules infraction", "rules infraction")
    .when(col("timeControl") === "-" || col("event").contains("Correspondence"), "correspondence (no clock)")
    .when(col("whiteTitle") === "BOT" || col("blackTitle") === "BOT", "bot player")
    .when(!col("whiteElo").rlike(intRe) || !col("blackElo").rlike(intRe), "missing rating")
    .when(col("whiteRatingDiff").isNull || col("blackRatingDiff").isNull ||
          !col("whiteRatingDiff").rlike(intRe) || !col("blackRatingDiff").rlike(intRe), "missing rating change")
    .when(col("numPlies") === 0, "no moves")
    .when(startTime.isNull, "bad timestamp")

val flagged = parsed.withColumn("dropReason", dropReason)

val dropCounts = flagged.groupBy(coalesce(col("dropReason"), lit("kept")).as("reason")).count()
  .orderBy(desc("count"))
dropCounts.show(false)
dropCounts.coalesce(1).write.mode("overwrite").option("header", "true").csv(reportPath + "/drop_counts")

val valid = flagged.filter(col("dropReason").isNull).drop("dropReason")
val deduped = valid.dropDuplicates("gameId")

val clean = deduped.select(
  col("gameId"),
  startTime.as("startTime"),
  col("month"),
  // speed comes from the event name, e.g. "Rated Blitz tournament https://..."
  lower(regexp_extract(col("event"), "^Rated (\\w+) ", 1)).as("speed"),
  col("event").contains("tournament").as("isTournament"),
  // Lichess usernames are case-insensitive, so use lowercase as the player id
  lower(col("white")).as("whiteId"),
  lower(col("black")).as("blackId"),
  col("whiteElo").cast("int").as("whiteElo"),
  col("blackElo").cast("int").as("blackElo"),
  regexp_replace(col("whiteRatingDiff"), "\\+", "").cast("int").as("whiteRatingDiff"),
  regexp_replace(col("blackRatingDiff"), "\\+", "").cast("int").as("blackRatingDiff"),
  col("whiteTitle"),
  col("blackTitle"),
  when(col("result") === "1-0", 1.0).when(col("result") === "0-1", 0.0).otherwise(0.5).as("whiteScore"),
  lower(col("termination")).as("termination"),
  split(col("timeControl"), "\\+").getItem(0).cast("int").as("baseSeconds"),
  split(col("timeControl"), "\\+").getItem(1).cast("int").as("incrementSeconds"),
  when(col("eco") =!= "?", col("eco")).as("eco"),
  when(col("opening") =!= "?", col("opening")).as("opening"),
  when(col("opening") =!= "?", trim(split(col("opening"), ":").getItem(0))).as("openingFamily"),
  col("numPlies"),
  col("whiteClock"),
  col("blackClock"),
  col("hasEval"))

clean.write.mode("overwrite").partitionBy("month").parquet(cleanPath)

val parsedCount = parsed.count
val validCount  = valid.count
val cleanCount  = spark.read.parquet(cleanPath).count
println(s"parsed games:        $parsedCount")
println(s"after drop rules:    $validCount")
println(s"after dedup:         $cleanCount  (duplicates removed: ${validCount - cleanCount})")

Seq(("parsed", parsedCount), ("after drop rules", validCount), ("clean", cleanCount)).toDF("stage", "games")
  .coalesce(1).write.mode("overwrite").option("header", "true").csv(reportPath + "/stage_counts")

System.exit(0)
