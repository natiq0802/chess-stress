// Ingest: parse raw Lichess PGN dumps into one row per game and save as Parquet.
// No rows are dropped here; cleaning happens in Clean.scala.
//
// usage: spark-shell --deploy-mode client \
//          --conf spark.lichess.raw=lichess/pgn --conf spark.lichess.parsed=lichess/parsed \
//          -i Ingest.scala

import org.apache.hadoop.io.{LongWritable, Text}
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat
import org.apache.spark.sql.functions._

val rawPath    = spark.conf.get("spark.lichess.raw", "lichess/pgn")
val parsedPath = spark.conf.get("spark.lichess.parsed", "lichess/parsed")
val numParts   = spark.conf.get("spark.lichess.partitions", "96").toInt

case class Game(
  gameId: String, event: String, white: String, black: String, result: String,
  utcDate: String, utcTime: String, whiteElo: String, blackElo: String,
  whiteRatingDiff: String, blackRatingDiff: String, whiteTitle: String, blackTitle: String,
  eco: String, opening: String, timeControl: String, termination: String,
  numPlies: Int, whiteClock: Seq[Int], blackClock: Seq[Int], hasEval: Boolean)

object Pgn extends Serializable {
  val headerRe  = """\[(\w+) "(.*)"\]""".r
  val clockRe   = """\[%clk (\d+):(\d+):(\d+)\]""".r
  val commentRe = """\{[^}]*\}""".r
  val moveNumRe = """\d+\.(\.\.)?""".r
  val results   = Set("1-0", "0-1", "1/2-1/2", "*")

  // a record is the header block, a blank line, then the move text
  def parse(record: String): Option[Game] = {
    val text = if (record.startsWith("[Event ")) record else "[Event " + record
    val split = text.indexOf("\n\n")
    val (headerText, moveText) =
      if (split < 0) (text, "") else (text.substring(0, split), text.substring(split + 2))

    val h = headerText.split("\n").flatMap { line =>
      headerRe.findFirstMatchIn(line.trim).map(m => m.group(1) -> m.group(2))
    }.toMap
    if (!h.contains("Site")) return None

    // clock comments alternate white, black, white, ...
    val clocks = clockRe.findAllMatchIn(moveText)
      .map(m => m.group(1).toInt * 3600 + m.group(2).toInt * 60 + m.group(3).toInt).toVector
    val moves = moveNumRe.replaceAllIn(commentRe.replaceAllIn(moveText, " "), " ")
      .split("\\s+").filter(t => t.nonEmpty && !results.contains(t))

    Some(Game(
      gameId = h("Site").split("/").last,
      event = h.getOrElse("Event", null), white = h.getOrElse("White", null),
      black = h.getOrElse("Black", null), result = h.getOrElse("Result", null),
      utcDate = h.getOrElse("UTCDate", null), utcTime = h.getOrElse("UTCTime", null),
      whiteElo = h.getOrElse("WhiteElo", null), blackElo = h.getOrElse("BlackElo", null),
      whiteRatingDiff = h.getOrElse("WhiteRatingDiff", null),
      blackRatingDiff = h.getOrElse("BlackRatingDiff", null),
      whiteTitle = h.getOrElse("WhiteTitle", null), blackTitle = h.getOrElse("BlackTitle", null),
      eco = h.getOrElse("ECO", null), opening = h.getOrElse("Opening", null),
      timeControl = h.getOrElse("TimeControl", null), termination = h.getOrElse("Termination", null),
      numPlies = moves.length,
      whiteClock = clocks.indices.filter(_ % 2 == 0).map(clocks),
      blackClock = clocks.indices.filter(_ % 2 == 1).map(clocks),
      hasEval = moveText.contains("[%eval")))
  }
}

// split the files on game boundaries instead of lines.
// Input is plain PGN (decompress.sh), so Hadoop splits each file into 128 MB blocks
// and the record reader finishes the game that crosses a block boundary.
val conf = new org.apache.hadoop.conf.Configuration(sc.hadoopConfiguration)
conf.set("textinputformat.record.delimiter", "\n\n[Event ")
val records = sc.newAPIHadoopFile(rawPath, classOf[TextInputFormat], classOf[LongWritable], classOf[Text], conf)
  .map(_._2.toString.trim)
  .filter(_.nonEmpty)

val badRecords = sc.longAccumulator("badRecords")
val games = records.flatMap { r =>
  val g = Pgn.parse(r)
  if (g.isEmpty) badRecords.add(1)
  g
}

// spread the rows evenly and keep the number of output files small
games.toDF()
  .withColumn("month", regexp_replace(substring(col("utcDate"), 1, 7), "\\.", "-"))
  .repartition(numParts)
  .write.mode("overwrite").partitionBy("month").parquet(parsedPath)

val written = spark.read.parquet(parsedPath)
println(s"parsed games written: ${written.count}")
println(s"unparseable records:  ${badRecords.value}")
written.groupBy("month").count().orderBy("month").show()

System.exit(0)
