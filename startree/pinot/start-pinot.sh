#!/usr/bin/env bash
# Starts a single-node StarTree Pinot cluster for VectorDBBench on the database node.
#
# Usage: start-pinot.sh <startree-distribution-pkg dir> <data dir>
#
# Boots the StarTree starters through StarTreePinotAdministrator (not the OSS pinot-admin.sh), turns on the Java
# Vector API (as the StarTree Docker images do), and caps the broker's per-query logging at ~1 KB so log volume is
# comparable to the other databases on the leaderboard. Sized for a 16 vCPU / 64 GB host.
set -euo pipefail

PKG=${1:?usage: start-pinot.sh <startree-distribution-pkg dir> <data dir>}
DATA=${2:?usage: start-pinot.sh <startree-distribution-pkg dir> <data dir>}
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
JAVA_HOME=${JAVA_HOME:-/opt/jdk-25}
CONTROLLER=http://localhost:9000
BROKER=http://localhost:8000

# Writes the quickstart config: StarTree starters (same overrides as StarTreeQuickStartConfigOverride),
# query log capped at 1000 chars, and a local segment store.
write_config() {
  sed "s|@SEGMENT_STORE@|file:$DATA/segment-store|" "$SCRIPT_DIR/st-bench.properties" > "$DATA/st-bench.properties"
}

# Launches the quickstart in the background. The EMPTY quickstart forks 2 server JVMs; with one Kafka partition
# only one hosts the table, so servers start small (-Xms2g) and the active one grows to 16 GB, leaving ~40 GB of
# page cache for the ~30 GB of Cohere 10M vectors.
launch() {
  export JAVA_HOME
  export JAVA_OPTS="-Xms6g -Xmx6g -XX:+UseG1GC --add-modules=jdk.incubator.vector \
    -Dpinot.quickstart.server.xms=2g -Dpinot.quickstart.server.xmx=16g"
  cd "$PKG"
  nohup bin/startree-pinot-admin.sh StarTreeQuickStart -type EMPTY -dataDir "$DATA/cluster" \
    -configFile "$DATA/st-bench.properties" > "$DATA/quickstart.log" 2>&1 &
  echo $! > "$DATA/quickstart.pid"
}

wait_ready() {
  for _ in $(seq 1 180); do
    if curl -sf "$CONTROLLER/health" > /dev/null && curl -sf "$BROKER/health" > /dev/null; then
      sleep 15
      return 0
    fi
    sleep 2
  done
  tail -n 50 "$DATA/quickstart.log" >&2
  echo "Pinot not ready after 6 minutes" >&2
  return 1
}

# Cluster configs:
# - StarTree's controller defaults broker audit logging to the full request body (up to 64 KB per query). Cap it
#   at 1000 bytes like the query log; a longer body is replaced by a truncation marker.
# - A 586K-row Cohere segment takes ~7 minutes to build and upload. The controller rejects any commit slower than
#   max.segment.completion.time.millis (default 5 minutes), and the server then rebuilds the whole segment.
set_cluster_configs() {
  curl -sf -X POST "$CONTROLLER/cluster/configs" -H 'Content-Type: application/json' \
    -d '{"pinot.audit.broker.request.payload.size.max.bytes":"1000","max.segment.completion.time.millis":"1800000"}' \
    > /dev/null
}

# Fails unless every component booted its StarTree starter.
verify_starters() {
  local role
  for role in Controller Broker; do
    grep -q "StarTreePinot${role}Starter" "$DATA/quickstart.log" || { echo "missing StarTree $role starter" >&2; return 1; }
  done
  grep -q "StarTreePinotServerStarter" "$DATA"/cluster/quickstart/server-process-0/server.log \
    || { echo "missing StarTree server starter" >&2; return 1; }
}

main() {
  mkdir -p "$DATA"
  write_config
  launch
  wait_ready
  set_cluster_configs
  verify_starters
  echo "StarTree Pinot ready: controller $CONTROLLER, broker $BROKER (log: $DATA/quickstart.log)"
}

main
