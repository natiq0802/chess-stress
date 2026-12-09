#!/bin/bash
# Decompress each month's .pgn.zst into plain PGN in HDFS (lichess/pgn/<month>.pgn).
# A .zst file is not splittable, so Spark reads it with a single task. Plain text is
# split into 128 MB HDFS blocks, so the parse in Ingest.scala runs in parallel.
# Months are decompressed one at a time (three parallel HDFS clients ran the master
# node out of memory); existing outputs are skipped and any failure stops the script.
# usage: ./decompress.sh 2019-07 2019-08 2019-09
set -euo pipefail

RAW_DIR=lichess/raw
PGN_DIR=lichess/pgn
hdfs dfs -mkdir -p "$PGN_DIR"

for month in "$@"; do
  if hdfs dfs -test -e "$PGN_DIR/$month.pgn"; then
    echo "skip $month (already decompressed)"
    continue
  fi
  echo "decompressing $month"
  hdfs dfs -rm -f "$PGN_DIR/$month.pgn.tmp" "$PGN_DIR/$month.pgn.tmp._COPYING_" > /dev/null
  hdfs dfs -cat "$RAW_DIR/$month.pgn.zst" | zstd -dc \
    | hdfs dfs -put - "$PGN_DIR/$month.pgn.tmp"
  hdfs dfs -mv "$PGN_DIR/$month.pgn.tmp" "$PGN_DIR/$month.pgn"
  echo "done $month"
done
hdfs dfs -du -h "$PGN_DIR"
