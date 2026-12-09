# Chess Stress

### Tilt, churn, and matchmaking in 109 million Lichess games

**Do online chess players play worse after a losing streak, and does losing make them quit?**
A Spark analysis of 109 million rated games from the Lichess open database (July–September 2019),
run on a Hadoop/Spark cluster (NYU Dataproc).

Course project for *Big Data Application Development* (NYU CSCI-GA.2437, Fall 2026).
Full write-up: [`analytics/report/report.pdf`](analytics/report/report.pdf);
ingestion and cleaning details: [`ingestion/report/report.pdf`](ingestion/report/report.pdf).

**Stack:** Scala 2.12 · Spark 3.5 (RDD, DataFrames / Spark SQL, window functions, MLlib) · HDFS · Parquet · Bash · Python (matplotlib, charts only)

## Key findings

1. **The Elo formula overrates favorites.** At a rating gap of 400+ points it gives the underdog an
   expected score of 5.0%; underdogs actually score 10.8%. White also scores 1.2–2.1 points above
   expectation in every speed. So the analysis measures expected score from the data instead.
2. **Performance falls with each consecutive loss**, from +0.27 points above expectation with no
   losing streak to −2.9 points after six or more losses in a session. Against the naive Elo
   baseline, this decline is hidden.
3. **Part of that is *who* is on a losing streak, not tilt.** Compared with each player's own other
   games, the effect is concentrated in slow games (−3.9 points after 4+ losses in classical,
   −1.3 in rapid) and in very long streaks. In bullet it disappears.
4. **A loss ends sessions:** 31.2% of players stop after a loss vs 25.5% after a win.
5. **But results don't predict leaving the site.** MLlib churn models reach a test AUC of 0.92 from
   activity alone; adding loss and streak features improves it by only 0.002.
   *Tilt costs a session, not a player.*

<p>
  <img src="analytics/charts/calibration.png" width="49%" alt="Calibration of the Elo formula">
  <img src="analytics/charts/tilt.png" width="49%" alt="Performance vs losing and winning streak length">
</p>
<p>
  <img src="analytics/charts/tilt_within.png" width="49%" alt="Within-player check by speed">
  <img src="analytics/charts/stopping.png" width="49%" alt="Share of players who end the session by streak length">
</p>

## Pipeline

| Stage | Tool | Output | Size |
|---|---|---|---|
| Download monthly dumps | Bash, `curl` → HDFS | `.pgn.zst` | 32 GB |
| Decompress (zstd is not splittable) | `zstd` → HDFS | plain PGN text | 231 GB |
| Parse multi-line game records | Spark RDD, custom record delimiter | Parquet, 109.5M games | 15.9 GB |
| Profile and clean | Spark DataFrames | Parquet, 108.9M games (99.5% kept) | 16.2 GB |
| Per-player histories: sessions, streaks, expected score | Window functions, broadcast join | Parquet, 217.8M rows | |
| Matchmaking, tilt, churn | Spark SQL aggregations, MLlib | CSV result tables | KB |
| Charts | Python, matplotlib | PNG | |

Notable Spark techniques:

- **Custom Hadoop record delimiter** (`"\n\n[Event "`) so each RDD record is one whole multi-line
  game while HDFS blocks are still read in parallel.
- **Window functions and gaps-and-islands** over `(player, speed)` to compute sessions and
  win/loss streaks without self-joins or per-player loops.
- **Broadcast join** of a small calibration table onto 218M rows, so the large side is never shuffled.
- **MLlib pipelines** (VectorAssembler → StandardScaler → logistic regression / gradient-boosted trees).
- **Running on a shared cluster:** 8 executors × 4 cores, a small driver to fit a 3 GB per-user
  memory cap, and tuned shuffle partitions (400 on the full data, 8 on a one-day test sample).

## Repository layout

```
ingestion/                 download, decompress, parse, profile, clean
  download.sh, decompress.sh   fetch monthly .zst files into HDFS, decompress to text
  Ingest.scala                 parse raw PGN into Parquet
  Profile.scala                column profiling (run before and after cleaning)
  Clean.scala                  drop rules, deduplication, normalization
  Snippet.scala                exports the sample rows in snippet/
  run_all.sh                   runs the ingestion pipeline
  profiles/, snippet/          profiling outputs and a small data sample
  report/                      ingestion, profiling, and cleaning report
analytics/                 analysis
  PlayerGames.scala            per-player histories: sessions, streaks, calibrated expected score
  Matchmaking.scala            rating calibration, prediction accuracy, rating gaps, upsets
  Tilt.scala                   performance after streaks; idle time; stopping
  TiltWithin.scala             within-player robustness check
  Churn.scala                  churn features and MLlib models
  run_analytics.sh             runs all of the above in order
  charts.py                    draws the figures from results/
  results/                     every result table as CSV
  charts/                      figures
  report/                      final report (LaTeX source and PDF)
```

## Running it

The scripts run on the master node of a Hadoop/Spark cluster with `spark-shell` in client mode.
Paths are passed as Spark conf values, so the same scripts run on a test sample or the full data.

```bash
cd ingestion && ./run_all.sh 2019-07 2019-08 2019-09   # download, decompress, ingest, profile, clean
cd ../analytics && ./run_analytics.sh                   # player histories, matchmaking, tilt, churn
python3 charts.py results charts                        # figures from the result CSVs (locally)
```

## Data

[Lichess open database](https://database.lichess.org/), released under CC0. The raw data is not
included in this repository; `ingestion/snippet/` has a small sample of raw, parsed, and clean rows.
