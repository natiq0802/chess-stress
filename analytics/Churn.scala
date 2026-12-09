// Churn: can July-August behavior predict which players stop playing in September?
// Builds one row of features per player from the player-game table and trains MLlib models.
//
// Label: a player with at least 10 games in July-August who plays no game in September.
// The question for tilt: do loss-related features add anything beyond plain activity?
//
// usage: spark-shell --deploy-mode client \
//          --conf spark.lichess.playerGames=lichess/analytics/player_games --conf spark.lichess.results=lichess/results \
//          -i Churn.scala

import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.classification.{GBTClassifier, GBTClassificationModel, LogisticRegression, LogisticRegressionModel}
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.feature.{StandardScaler, VectorAssembler}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

spark.conf.set("spark.sql.session.timeZone", "UTC")

val pgPath  = spark.conf.get("spark.lichess.playerGames", "lichess/analytics/player_games")
val results = spark.conf.get("spark.lichess.results", "lichess/results")
val cutoff  = spark.conf.get("spark.lichess.cutoff", "2019-09-01 00:00:00")

def save(name: String, df: DataFrame): Unit = {
  println(s"\n== $name"); df.show(80, false)
  df.coalesce(1).write.mode("overwrite").option("header", "true").csv(s"$results/$name")
}

val pg = spark.read.parquet(pgPath)
val before = pg.where(col("startTime") < to_timestamp(lit(cutoff)))
val septPlayers = pg.where(col("startTime") >= to_timestamp(lit(cutoff))).select("player").distinct()
  .withColumn("activeInSept", lit(1))

val days = (unix_timestamp(to_timestamp(lit(cutoff))) - unix_timestamp(max("startTime"))) / 86400.0

val features = before.groupBy("player").agg(
    count("*").as("games"),
    countDistinct(to_date(col("startTime"))).as("activeDays"),
    days.as("daysSinceLast"),
    // share of the games played in the last 31 days before the cutoff (August): slowing down?
    (sum(when(col("startTime") >= to_timestamp(lit(cutoff)) - expr("INTERVAL 31 DAYS"), 1).otherwise(0)) / count("*")).as("lastMonthShare"),
    sum(when(col("sessionGameNo") === 1, 1).otherwise(0)).as("sessions"),
    avg("score").as("meanScore"),
    avg("residual").as("meanResidual"),
    avg("elo").as("meanElo"),
    sum("ratingDiff").as("ratingChange"),
    max("lossStreak").as("maxLossStreak"),
    (sum(when(col("sessionEnd") && col("isLoss") === 1, 1).otherwise(0)) /
       sum(when(col("sessionEnd"), 1).otherwise(0))).as("shareSessionsEndOnLoss"),
    avg(when(col("priorLossStreak") >= 3, col("residual"))).as("residualAfter3Losses"),
    avg((col("speed") === "bullet").cast("int")).as("bulletShare"),
    avg((col("speed") === "blitz").cast("int")).as("blitzShare"))
  .where(col("games") >= 10)
  .withColumn("gamesPerSession", col("games") / col("sessions"))
  .withColumn("residualAfter3Losses", coalesce(col("residualAfter3Losses"), lit(0.0)))
  .join(septPlayers, Seq("player"), "left")
  .withColumn("label", when(col("activeInSept").isNull, 1.0).otherwise(0.0))
  .drop("activeInSept")
  // a ratio is undefined for a player with no finished session before the cutoff: use 0
  .na.fill(0.0)
  .cache()

save("churn_overview", features.agg(count("*").as("players"), round(avg("label"), 4).as("churnRate")))

// churn rate by how players' sessions end and by their worst losing streak
save("churn_by_end_on_loss", features
  .withColumn("bin", round(floor(col("shareSessionsEndOnLoss") * 10) / 10, 1))
  .groupBy("bin").agg(count("*").as("players"), round(avg("label"), 4).as("churnRate")).orderBy("bin"))
save("churn_by_activity", features
  .withColumn("bin", when(col("games") < 30, "a 10-29").when(col("games") < 100, "b 30-99")
                     .when(col("games") < 300, "c 100-299").otherwise("d 300+"))
  .groupBy("bin").agg(count("*").as("players"), round(avg("label"), 4).as("churnRate")).orderBy("bin"))

val activity = Array("games", "activeDays", "daysSinceLast", "lastMonthShare", "sessions", "gamesPerSession",
                     "meanElo", "bulletShare", "blitzShare")
val performance = Array("meanScore", "meanResidual", "ratingChange", "maxLossStreak",
                     "shareSessionsEndOnLoss", "residualAfter3Losses")

val Array(train, test) = features.randomSplit(Array(0.8, 0.2), seed = 42)
val auc = new BinaryClassificationEvaluator().setLabelCol("label").setMetricName("areaUnderROC")

def fit(name: String, cols: Array[String], gbt: Boolean) = {
  val assembler = new VectorAssembler().setInputCols(cols).setOutputCol("raw")
  val scaler = new StandardScaler().setInputCol("raw").setOutputCol("features").setWithMean(true)
  val model = if (gbt) new GBTClassifier().setLabelCol("label").setMaxIter(40).setMaxDepth(5).setSeed(42)
              else new LogisticRegression().setLabelCol("label").setMaxIter(50)
  val fitted = new Pipeline().setStages(Array(assembler, scaler, model)).fit(train)
  val score = auc.evaluate(fitted.transform(test))
  println(f"$name%-45s AUC = $score%.4f")
  (name, cols.length, score, fitted)
}

val runs = Seq(
  fit("logistic: activity only", activity, gbt = false),
  fit("logistic: activity + results/streaks", activity ++ performance, gbt = false),
  fit("GBT: activity only", activity, gbt = true),
  fit("GBT: activity + results/streaks", activity ++ performance, gbt = true))
save("churn_models", runs.map(r => (r._1, r._2, BigDecimal(r._3).setScale(4, BigDecimal.RoundingMode.HALF_UP).toDouble))
  .toDF("model", "features", "testAUC"))

// what the full models rely on
val allCols = activity ++ performance
val gbtModel = runs(3)._4.stages.last.asInstanceOf[GBTClassificationModel]
val lrModel  = runs(1)._4.stages.last.asInstanceOf[LogisticRegressionModel]
save("churn_features", allCols.indices.map(i =>
    (allCols(i), math.round(gbtModel.featureImportances(i) * 10000) / 10000.0,
     math.round(lrModel.coefficients(i) * 10000) / 10000.0))
  .toDF("feature", "gbtImportance", "logisticCoefStandardized").orderBy(desc("gbtImportance")))

System.exit(0)
