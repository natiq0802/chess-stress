#!/bin/bash
# Download Lichess monthly dumps straight into HDFS (run on the Dataproc master node).
# usage: ./download.sh 2019-07 2019-08 2019-09
set -euo pipefail

RAW_DIR=lichess/raw
hdfs dfs -mkdir -p "$RAW_DIR"

for month in "$@"; do
  file="lichess_db_standard_rated_${month}.pgn.zst"
  if hdfs dfs -test -e "$RAW_DIR/$month.pgn.zst"; then
    echo "skipping $month (already in HDFS)"
    continue
  fi
  echo "downloading $month"
  # stream into HDFS so nothing lands on the local disk
  curl -sfL "https://database.lichess.org/standard/$file" | hdfs dfs -put - "$RAW_DIR/$month.pgn.zst.tmp"
  hdfs dfs -mv "$RAW_DIR/$month.pgn.zst.tmp" "$RAW_DIR/$month.pgn.zst"
done

hdfs dfs -ls -h "$RAW_DIR"
