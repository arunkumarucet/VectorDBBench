# StarTree Pinot on VectorDBBench

Runs the streaming case (`StreamingPerformanceCase`, Cohere 10M) against StarTree Pinot with the settings of the
published `standard_2025` leaderboard, so results compare with `vectordb_bench/results/leaderboard_v2_streaming.json`.

| Node | Shape | Runs |
|---|---|---|
| Database | 16 vCPU / 64 GB (e.g. m6i.4xlarge) | StarTree Pinot quickstart (`StarTreeQuickStart -type EMPTY`) |
| Client | 8 vCPU / 32 GB (e.g. m6i.2xlarge, Xeon 8375C like the leaderboard client) | Kafka + VectorDBBench |

Ingestion is Kafka pull: the client produces rows at the target rate, and Pinot consumes them into a REALTIME table.
`run-streaming.sh` seals a segment every 80K rows (`--stream-flush-rows`), ~480 MB each since every 768-dim vector
is stored in the column and in the HNSW files (~6 KB/row). Cohere 10M ends up with ~125 segments. HNSW builds on
8 threads (`buildThreads`, `concurrentMerge`), and consumption continues while a segment seals
(`--pauseless-consumption`).
Kafka runs on the client node, so the database node only runs Pinot.

Security group: client → database on 8000 (broker) and 9000 (controller); database → client on 19092 (Kafka).
Disk: client ≥ 250 GB (dataset ~35 GB, Kafka keeps 1 hour, ~54 GB/hour at 1000 rows/s); database ≥ 200 GB.

## Database node

```bash
# JDK 25
sudo mkdir -p /opt/jdk-25
curl -sfL https://corretto.aws/downloads/latest/amazon-corretto-25-x64-linux-jdk.tar.gz \
  | sudo tar -xz -C /opt/jdk-25 --strip-components=1

# StarTree distribution, built from startree-pinot (copy the startree-distribution-pkg directory here)
#   ./mvnw -pl startree-distribution -am package -DskipTests
#   tar -czf startree-pinot.tgz -C startree-distribution/target startree-distribution-pkg
tar -xzf startree-pinot.tgz -C ~

git clone -b <branch> https://github.com/<fork>/VectorDBBench.git && cd VectorDBBench
startree/pinot/start-pinot.sh ~/startree-distribution-pkg /data/pinot
```

The build must include apache/pinot#20448. Without it, sealed segments silently stop reusing HNSW scores.

## Client node

```bash
sudo dnf install -y git python3.12
git clone -b <branch> https://github.com/<fork>/VectorDBBench.git && cd VectorDBBench
startree/client/setup-client.sh /data/vdbb

# One run per insert rate (k = per-segment HNSW search width; 15 by default, ~125 segments at 10M)
startree/client/run-streaming.sh /data/vdbb <database private IP> 500
startree/client/run-streaming.sh /data/vdbb <database private IP> 1000
```

Watch client CPU during the search stages (`mpstat 5`). If the client saturates, QPS measures the client, not Pinot.

## Pinot client options

| Option | Purpose |
|---|---|
| `--kafka-bootstrap` | Ingest through Kafka into a REALTIME table (otherwise OFFLINE batch upload) |
| `--kafka-partitions` | Topic partitions; each is consumed and indexed by its own consuming segment |
| `--vector-encoding base64` | Send query vectors as `decodeFloat32Array(fromBase64(...))` (StarTree Pinot) instead of `ARRAY[...]` text |
| `--approximate-distance` | `SET vectorApproximateDistance=true`: reuse HNSW scores for the cosine `ORDER BY` |
| `--relative-distance/--no-relative-distance` | `SET vectorUseRelativeDistance` |
| `--query-option K=V`, `--index-param K=V` | Extra query options and HNSW index properties |
| `--stream-flush-rows`, `--consumption-rate-limit` | Realtime segment size and Pinot-side consumption cap (both unset by default) |
| `--pauseless-consumption` | Keep consuming while the previous segment seals (`pauselessConsumptionEnabled`) |
| `--streaming-search-stages`, `--streaming-concurrencies` | Streaming case stages and concurrencies (any database) |
