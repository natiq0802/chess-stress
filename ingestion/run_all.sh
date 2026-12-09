#!/bin/bash
# Run the full pipeline on the Dataproc master node:
# download -> decompress -> ingest -> profile (parsed) -> clean -> profile (clean).
# usage: nohup ./run_all.sh 2019-07 2019-08 2019-09 > run_all.log 2>&1 &
set -euo pipefail
cd "$(dirname "$0")"

# The cluster default is 2 executors x 1 core; ask for 8 x 4 cores (32 parallel tasks).
# The master node caps each user at 3 GB of memory (systemd MemoryMax=3G), so the
# driver gets a small heap and keeps little UI history (it grows with every job).
SPARK="spark-shell --deploy-mode client --driver-memory 1200m
  --conf spark.ui.retainedJobs=20 --conf spark.ui.retainedStages=20
  --conf spark.sql.ui.retainedExecutions=10
  --driver-java-options -XX:ReservedCodeCacheSize=128m
  --num-executors 8 --executor-cores 4 --executor-memory 8g"

./download.sh "$@"

echo "== decompress $(date)"
./decompress.sh "$@"

# only the requested months, so other files in lichess/raw are ignored
RAW="lichess/pgn/{$(IFS=,; echo "$*")}.pgn"
[ $# -eq 1 ] && RAW="lichess/pgn/$1.pgn"

# Spark writes _SUCCESS only when the whole output is committed, so a finished ingest is skipped on reruns
if hdfs dfs -test -e lichess/parsed/_SUCCESS; then
  echo "== ingest skipped (lichess/parsed is complete)"
else
  echo "== ingest $(date)"
  $SPARK --conf "spark.lichess.raw=$RAW" --conf spark.lichess.parsed=lichess/parsed -i Ingest.scala
fi

echo "== profile parsed $(date)"
$SPARK --conf spark.lichess.input=lichess/parsed --conf spark.lichess.report=lichess/reports/parsed -i Profile.scala

echo "== clean $(date)"
$SPARK --conf spark.lichess.parsed=lichess/parsed --conf spark.lichess.clean=lichess/clean \
  --conf spark.lichess.cleanReport=lichess/reports/clean -i Clean.scala

echo "== profile clean $(date)"
$SPARK --conf spark.lichess.input=lichess/clean --conf spark.lichess.report=lichess/reports/cleaned -i Profile.scala

echo "== done $(date)"
hdfs dfs -du -h lichess
