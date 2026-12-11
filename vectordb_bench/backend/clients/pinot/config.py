from pydantic import BaseModel, SecretStr

from ..api import DBCaseConfig, DBConfig, MetricType


class PinotConfig(DBConfig):
    controller_host: str = "localhost"
    controller_port: int = 9000
    broker_host: str = "localhost"
    broker_port: int = 8099
    username: str | None = None
    password: SecretStr | None = None
    # Rows buffered before flushing one Pinot segment (one ingestFromFile call).
    # Larger values → fewer segments → better IVF training & query perf.
    # 100_000 rows x 768-dim float32 ~= 300 MB in-memory.
    ingest_batch_size: int = 100_000
    # When set, rows are produced to this Kafka cluster and consumed by a REALTIME table,
    # so they become searchable as they arrive (needed for streaming cases).
    kafka_bootstrap: str | None = None
    # Partitions of the Kafka topic; Pinot consumes and indexes each partition in its own consuming segment.
    kafka_partitions: int = 1
    # Rows per realtime segment (`realtime.segment.flush.threshold.rows`); None keeps Pinot's default.
    stream_flush_rows: int | None = None
    # Pinot-side cap on Kafka consumption, rows/s for the topic (`topic.consumption.rate.limit`); None = unlimited.
    consumption_rate_limit: int | None = None
    # Keep consuming into the next segment while the previous one seals (`pauselessConsumptionEnabled`).
    pauseless_consumption: bool = False
    # How the query vector travels in the SQL request:
    #   array  - `ARRAY[0.1, ...]` decimal literal (works on every Pinot version)
    #   base64 - `decodeFloat32Array(fromBase64('...'))`, little-endian float32 (StarTree Pinot)
    #   params - binary `?` query parameters (prototype broker only)
    vector_encoding: str = "array"
    # `SET vectorApproximateDistance=true`: reuse HNSW scores for the ORDER BY distance (cosine only).
    approximate_distance: bool = False
    # `SET vectorUseRelativeDistance=<value>`; None leaves the server default.
    relative_distance: bool | None = None
    # Extra `SET key=value;` query options, e.g. ("vectorUseBoundedQueue=false",).
    query_options: tuple[str, ...] = ()

    def to_dict(self) -> dict:
        return {
            "controller_host": self.controller_host,
            "controller_port": self.controller_port,
            "broker_host": self.broker_host,
            "broker_port": self.broker_port,
            "username": self.username,
            "password": self.password.get_secret_value() if self.password else None,
            "ingest_batch_size": self.ingest_batch_size,
            "kafka_bootstrap": self.kafka_bootstrap,
            "kafka_partitions": self.kafka_partitions,
            "stream_flush_rows": self.stream_flush_rows,
            "consumption_rate_limit": self.consumption_rate_limit,
            "pauseless_consumption": self.pauseless_consumption,
            "vector_encoding": self.vector_encoding,
            "approximate_distance": self.approximate_distance,
            "relative_distance": self.relative_distance,
            "query_options": self.query_options,
        }


class PinotHNSWConfig(BaseModel, DBCaseConfig):
    """HNSW vector index config for Apache Pinot (Lucene-based)."""

    metric_type: MetricType | None = None
    m: int = 16  # maxCon: max connections per node
    ef_construction: int = 100  # beamWidth: construction beam width
    ef: int | None = None  # ef_search: HNSW candidate list size at query time (default=k)
    # Extra vector index properties, e.g. {"commitDocs": "10000"} for the realtime (mutable) index.
    extra_index_params: dict[str, str] = {}

    def index_param(self) -> dict:
        return {
            "vectorIndexType": "HNSW",
            "maxCon": str(self.m),
            "beamWidth": str(self.ef_construction),
            **self.extra_index_params,
        }

    def search_param(self) -> dict:
        # ef controls the HNSW candidate list during search via vectorSimilarity(col, q, ef).
        # Larger ef → better recall, slightly higher latency. Defaults to k if not set.
        return {"ef": self.ef} if self.ef is not None else {}


class PinotIVFFlatConfig(BaseModel, DBCaseConfig):
    """IVF_FLAT vector index config for Apache Pinot."""

    metric_type: MetricType | None = None
    nlist: int = 128  # number of Voronoi cells (centroids)
    quantizer: str = "FLAT"  # FLAT, SQ8, or SQ4
    train_sample_size: int | None = None  # defaults to max(nlist*50, 1000) if None
    nprobe: int = 8  # number of cells to probe at query time

    def index_param(self) -> dict:
        params: dict = {
            "vectorIndexType": "IVF_FLAT",
            "nlist": str(self.nlist),
            "quantizer": self.quantizer,
        }
        if self.train_sample_size is not None:
            params["trainSampleSize"] = str(self.train_sample_size)
        return params

    def search_param(self) -> dict:
        return {"nprobe": self.nprobe}


class PinotIVFPQConfig(BaseModel, DBCaseConfig):
    """IVF_PQ vector index config for Apache Pinot (residual product quantization)."""

    metric_type: MetricType | None = None
    nlist: int = 128  # number of Voronoi cells (centroids)
    pq_m: int = 8  # number of sub-quantizers (must divide vectorDimension)
    pq_nbits: int = 8  # bits per sub-quantizer code: 4, 6, or 8
    train_sample_size: int = 6400  # training sample size (must be >= nlist)
    nprobe: int = 8  # number of cells to probe at query time

    def index_param(self) -> dict:
        return {
            "vectorIndexType": "IVF_PQ",
            "nlist": str(self.nlist),
            "pqM": str(self.pq_m),
            "pqNbits": str(self.pq_nbits),
            "trainSampleSize": str(self.train_sample_size),
        }

    def search_param(self) -> dict:
        return {"nprobe": self.nprobe}
