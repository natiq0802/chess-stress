// Snippet: export a small sample of the parsed and clean tables as CSV for the submission.
// (The raw sample is taken with: hdfs dfs -cat lichess/pgn/2019-07.pgn | head -n 100)
//
// usage: spark-shell --deploy-mode client -i Snippet.scala

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.ArrayType

spark.conf.set("spark.sql.session.timeZone", "UTC")

// CSV can't hold arrays, so write them as space-separated text
def flat(df: DataFrame): DataFrame = df.select(df.schema.fields.map { f =>
  if (f.dataType.isInstanceOf[ArrayType]) concat_ws(" ", col(f.name).cast("array<string>")).as(f.name)
  else col(f.name)
}: _*)

for (name <- Seq("parsed", "clean")) {
  val sample = spark.read.parquet(s"lichess/$name").where(col("month") === "2019-07").limit(20)
  flat(sample).coalesce(1).write.mode("overwrite").option("header", "true").csv(s"lichess/snippet/$name")
}

System.exit(0)
