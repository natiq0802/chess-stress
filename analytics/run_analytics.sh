#!/bin/bash
# Run the analytics on the Dataproc master node:
# player-game table -> matchmaking -> tilt -> churn. Results are CSV files in lichess/results.
# usage: nohup ./run_analytics.sh > run_analytics.log 2>&1 &
#        (for a quick test: CLEAN=lichess/dev/clean OUT=lichess/dev CUTOFF="2013-01-20 00:00:00" SHUFFLE=8 ./run_analytics.sh)
set -euo pipefail
cd "$(dirname "$0")"

CLEAN=${CLEAN:-lichess/clean}
OUT=${OUT:-lichess}
CUTOFF=${CUTOFF:-2019-09-01 00:00:00}
SHUFFLE=${SHUFFLE:-400}   # shuffle partitions (use a small number for the test sample)
PG=$OUT/analytics/player_games
RESULTS=$OUT/results

# same settings as the ingestion pipeline: the master node allows 3 GB per user, so the
# driver is small; the executors do the work (8 x 4 cores)
SPARK="spark-shell --deploy-mode client --driver-memory 1200m
  --conf spark.ui.retainedJobs=20 --conf spark.ui.retainedStages=20
  --conf spark.sql.ui.retainedExecutions=10
  --driver-java-options -XX:ReservedCodeCacheSize=128m
  --num-executors 8 --executor-cores 4 --executor-memory 8g
  --conf spark.sql.shuffle.partitions=$SHUFFLE"

if hdfs dfs -test -e "$PG/_SUCCESS"; then
  echo "== player games skipped ($PG is complete)"
else
  echo "== player games $(date)"
  $SPARK --conf spark.lichess.clean=$CLEAN --conf spark.lichess.playerGames=$PG -i PlayerGames.scala
fi

echo "== matchmaking $(date)"
$SPARK --conf spark.lichess.clean=$CLEAN --conf spark.lichess.results=$RESULTS -i Matchmaking.scala

echo "== tilt $(date)"
$SPARK --conf spark.lichess.playerGames=$PG --conf spark.lichess.results=$RESULTS -i Tilt.scala

echo "== tilt within-player check $(date)"
$SPARK --conf spark.lichess.playerGames=$PG --conf spark.lichess.results=$RESULTS -i TiltWithin.scala

echo "== churn $(date)"
$SPARK --conf spark.lichess.playerGames=$PG --conf spark.lichess.results=$RESULTS \
  --conf "spark.lichess.cutoff=$CUTOFF" -i Churn.scala

echo "== done $(date)"
