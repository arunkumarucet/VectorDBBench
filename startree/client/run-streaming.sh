#!/usr/bin/env bash
# Runs VectorDBBench's streaming case against StarTree Pinot with the settings of the published standard_2025
# leaderboard: Cohere 10M, search stages 10%..90%, concurrencies 5/10/20. The leaderboard reports QPS and serial
# p99 at the 90% stage (vectordb_bench/results/getLeaderboardDataV2.py).
#
# Usage: startree/client/run-streaming.sh <work dir> <pinot host> <insert rate> [k] [extra vectordbbench args...]
set -euo pipefail

WORK=${1:?usage: run-streaming.sh <work dir> <pinot host> <insert rate> [k] [extra args...]}
PINOT_HOST=${2:?pinot host required}
RATE=${3:?insert rate required}
K=${4:-100}
shift $(($# < 4 ? $# : 4))
PRIVATE_IP=$(hostname -I | awk '{print $1}')
LABEL=startree-k$K-$RATE
LOG=$WORK/run-$LABEL.log

export DATASET_LOCAL_DIR=$WORK/dataset RESULTS_LOCAL_DIR=$WORK/results
mkdir -p "$DATASET_LOCAL_DIR" "$RESULTS_LOCAL_DIR"

"$WORK/venv/bin/vectordbbench" pinot hnsw \
  --controller-host "$PINOT_HOST" --controller-port 9000 --broker-host "$PINOT_HOST" --broker-port 8000 \
  --kafka-bootstrap "$PRIVATE_IP:19092" \
  --vector-encoding base64 --approximate-distance \
  --pauseless-consumption --index-param buildThreads=8 --index-param concurrentMerge=true \
  --m 16 --ef-construction 100 --ef-runtime "$K" --k 100 \
  --case-type StreamingPerformanceCase --dataset-with-size-type "Large Cohere (768dim, 10M)" \
  --streaming-insert-rate "$RATE" \
  --streaming-search-stages '[0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9]' \
  --streaming-concurrencies '[5, 10, 20]' \
  --db-label "$LABEL" "$@" 2>&1 | tee "$LOG"

grep -o "st_search_stage_list=[^]]*\]\|st_max_qps_list_list=[^]]*\]\|st_recall_list=[^]]*\]\|st_serial_latency_p99_list=[^]]*\]" "$LOG" | tail -4
