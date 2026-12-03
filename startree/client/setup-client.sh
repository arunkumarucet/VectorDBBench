#!/usr/bin/env bash
# Prepares the client node: JDK + Kafka (KRaft, single broker) for Pinot's stream ingestion, and a Python venv
# with this VectorDBBench checkout installed. Run from the repository root on the client host.
#
# Usage: startree/client/setup-client.sh <work dir>
#
# Kafka runs on the client node, not the database node, and listens on this host's private IP so the Pinot node
# can consume from it.
set -euo pipefail

WORK=${1:?usage: setup-client.sh <work dir>}
REPO=$(pwd)
JDK_URL=https://corretto.aws/downloads/latest/amazon-corretto-25-x64-linux-jdk.tar.gz
KAFKA_VERSION=4.4.0
KAFKA_TGZ=kafka_2.13-$KAFKA_VERSION.tgz
KAFKA_URL=https://archive.apache.org/dist/kafka/$KAFKA_VERSION/$KAFKA_TGZ
KAFKA_SHA512=f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb
PRIVATE_IP=$(hostname -I | awk '{print $1}')

install_jdk() {
  [ -x "$WORK/jdk/bin/java" ] && return 0
  mkdir -p "$WORK/jdk"
  curl -sfL "$JDK_URL" | tar -xz -C "$WORK/jdk" --strip-components=1
}

install_kafka() {
  [ -d "$WORK/kafka" ] && return 0
  curl -sfLo "$WORK/$KAFKA_TGZ" "$KAFKA_URL"
  echo "$KAFKA_SHA512  $WORK/$KAFKA_TGZ" | sha512sum -c -
  mkdir -p "$WORK/kafka"
  tar -xzf "$WORK/$KAFKA_TGZ" -C "$WORK/kafka" --strip-components=1
}

# Single-node KRaft broker. One hour of retention keeps disk bounded: Cohere rows are ~15 KB of JSON, so
# 1000 rows/s writes ~54 GB/hour, and Pinot consumes within seconds.
write_kafka_config() {
  cat > "$WORK/kafka-server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:19093
listeners=PLAINTEXT://0.0.0.0:19092,CONTROLLER://localhost:19093
advertised.listeners=PLAINTEXT://$PRIVATE_IP:19092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$WORK/kafka-logs
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
message.max.bytes=10485760
delete.topic.enable=true
log.retention.hours=1
log.segment.bytes=1073741824
EOF
}

start_kafka() {
  export JAVA_HOME=$WORK/jdk
  if ! [ -d "$WORK/kafka-logs" ]; then
    "$WORK/kafka/bin/kafka-storage.sh" format -t "$("$WORK/kafka/bin/kafka-storage.sh" random-uuid)" \
      -c "$WORK/kafka-server.properties"
  fi
  KAFKA_HEAP_OPTS="-Xms2g -Xmx2g" nohup "$WORK/kafka/bin/kafka-server-start.sh" "$WORK/kafka-server.properties" \
    > "$WORK/kafka.log" 2>&1 &
  for _ in $(seq 1 60); do
    "$WORK/kafka/bin/kafka-topics.sh" --bootstrap-server "$PRIVATE_IP:19092" --list > /dev/null 2>&1 && return 0
    sleep 2
  done
  echo "Kafka did not start; see $WORK/kafka.log" >&2
  return 1
}

install_vectordbbench() {
  [ -x "$WORK/venv/bin/vectordbbench" ] && return 0
  python3.12 -m venv "$WORK/venv"
  "$WORK/venv/bin/pip" install -q --upgrade pip
  "$WORK/venv/bin/pip" install -q -e "$REPO[pinot]"
}

main() {
  mkdir -p "$WORK"
  install_jdk
  install_kafka
  write_kafka_config
  start_kafka
  install_vectordbbench
  echo "Kafka bootstrap: $PRIVATE_IP:19092"
  echo "VectorDBBench:   $WORK/venv/bin/vectordbbench"
}

main
