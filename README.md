# GreptimeDB Ingestion Protocol Benchmark

A CLI benchmark tool that compares GreptimeDB's ingestion performance across different protocols under identical conditions.

## Protocols

| Protocol | Go Client | Port | Transport |
|----------|-----------|------|-----------|
| gRPC SDK | `greptimedb-ingester-go` v0.7.1 | 4001 | gRPC |
| gRPC Stream | `greptimedb-ingester-go` v0.7.1 | 4001 | gRPC (bidirectional streaming) |
| gRPC Bulk (Arrow) | `greptimedb-ingester-go` v0.7.1 | 4001 | Arrow Flight (DoPut) |
| InfluxDB Line Protocol | `influxdb-client-go` v2.14.0 | 4000 | HTTP |
| OpenTelemetry (OTLP) | `go.opentelemetry.io/otel` v1.42.0 | 4000 | HTTP+Protobuf (Logs) |
| MySQL INSERT | `go-sql-driver/mysql` v1.9.3 | 4002 | MySQL wire |
| PostgreSQL INSERT | `jackc/pgx` v5.8.0 | 4003 | PostgreSQL wire |
| PostgreSQL COPY (six formats below) | `jackc/pgx` v5.8.0 | 4003 | PostgreSQL COPY FROM STDIN |

All writers use the same input, batch sizes, and concurrency. Clients use default SDK settings except where the adapters configure connections or transports (for example, SQL connection pools match worker concurrency). The runner supplies a 30-second deadline per batch; streaming writers manage their streams separately.

### PostgreSQL COPY formats

Each worker sends **one COPY statement per batch** on a dedicated connection. Timing includes encoding the batch, transferring it, and waiting for the COPY row-count acknowledgement. Use a GreptimeDB build that implements the selected formats; older releases may support CSV only or reject COPY entirely.

| `-protocols` key | Payload and destination |
|---|---|
| `postgres_copy` | CSV, no header, into the pre-created benchmark table (original CSV benchmark) |
| `postgres_copy_influxdb` | InfluxDB line protocol with millisecond timestamps; the measurement names the table, not the COPY statement |
| `postgres_copy_arrow` | An uncompressed Apache Arrow IPC **stream** containing one record batch; not an IPC file or Flight envelope |
| `postgres_copy_otlp` | One binary OTLP `ExportLogsServiceRequest`, `signal 'logs'`, targeting the benchmark table with `greptime_identity`, like OTLP/HTTP |
| `postgres_copy_jsonl` | One JSON object per line, with named fields and an RFC 3339 timestamp |
| `postgres_copy_promwrite` | One Snappy block containing a v1 Prometheus `WriteRequest`; `__name__` selects the table and the `field` label identifies each of the five measurements |

The comparison uses **input points per second** (the CLI's `Rows/sec`). All formats retain the four tags, five numeric values, and timestamp. OTLP stores one log per input point, not an identical SQL schema. Remote write stores five scalar samples per point in the metric-engine logical table auto-created by remote write; both its COPY acknowledgement and final table count are checked in samples. Before each run the benchmark drops only its named metric table, not the shared physical table, because logical tables do not support `TRUNCATE`. OTLP metrics/traces, compression options, and format aliases are not separate benchmarks.

## Quick Start

The one-liner script installs GreptimeDB (if needed), starts it, runs the benchmark, and cleans up on exit:

```bash
bin/run.sh
```

Pass any flags through to the benchmark:

```bash
bin/run.sh -protocols grpc,influxdb -total-rows 50000 -concurrency 8
bin/run.sh -protocols grpc,otel -batch-size 50,100,500,1000
bin/run.sh -protocols postgres_copy,postgres   # compare COPY vs INSERT
bin/run.sh --help
```

When `-host` is specified (via flag or `GREPTIME_HOST` env var), the script skips installing and starting a local GreptimeDB — you manage the instance yourself:

```bash
bin/run.sh -host 10.0.0.1 -protocols grpc_bulk
```

## Manual Usage

If you already have a GreptimeDB instance running:

```bash
go build -o bin/ingestion-benchmark .
bin/ingestion-benchmark -host 127.0.0.1 -total-rows 100000
```

## Configuration

Connection settings can be configured via environment variables or CLI flags. CLI flags take precedence.

| Environment Variable | CLI Flag | Default | Description |
|---------------------|----------|---------|-------------|
| `GREPTIME_HOST` | `-host` | `127.0.0.1` | GreptimeDB host |
| `GREPTIME_DATABASE` | `-database` | `public` | Database name |
| `GREPTIME_USER` | `-user` | (empty) | Username |
| `GREPTIME_PASSWORD` | `-password` | (empty) | Password |

You can also put these in a `.env` file at the project root — `bin/run.sh` will pick them up.

```bash
# .env
GREPTIME_HOST=10.0.0.1
GREPTIME_DATABASE=benchmark
GREPTIME_USER=admin
GREPTIME_PASSWORD=secret
```

### Benchmark Flags

```
-protocols         Comma-separated protocol keys (see -help for full list; default: all)
-total-rows        Total rows to write per protocol (default: 10000000)
-batch-size        Rows per batch, comma-separated for multiple (default: 1000)
-concurrency       Number of concurrent workers (default: 5)
-warmup-batches    Warm-up batches before measurement (default: 10)
-num-hosts         Number of unique hosts; series = num-hosts × 1000 (default: 100 → 100K series)
-seed              Random seed for data generation (default: 42)
-output            Output format: table, json (default: table)
```

## Data Model

Each protocol writes to its own isolated table to ensure fair comparison:

| Protocol | Table |
|----------|-------|
| gRPC SDK | `benchmark_grpc` |
| gRPC Stream | `benchmark_grpc_stream` |
| gRPC Bulk (Arrow) | `benchmark_grpc_bulk` |
| InfluxDB LP | `benchmark_influxdb` |
| OpenTelemetry | `benchmark_otel` |
| MySQL INSERT | `benchmark_mysql` |
| PostgreSQL INSERT | `benchmark_postgres` |
| PostgreSQL COPY (CSV) | `benchmark_postgres_copy` |
| Other COPY formats | `benchmark_<protocol key>` (e.g. `benchmark_postgres_copy_arrow`) |

Schema:

- **Tags**: `host` (configurable via `-num-hosts`), `region` (5), `datacenter` (10), `service` (20) — series = num-hosts × 1,000 (default 100,000)
- **Fields**: `cpu`, `memory`, `disk_util`, `net_in`, `net_out` (all float64)
- **Timestamp**: millisecond precision

Data is pre-generated with a fixed random seed before measurement begins, ensuring deterministic and reproducible results across runs.

## How It Works

1. **Generate** — All data points are pre-generated in memory (not timed). Warmup data and measurement data use separate, non-overlapping batches.
2. **Setup** — Initialize the writer (connect, create per-protocol tables)
3. **Warm-up** — Write warmup-only batches, results discarded
4. **Measure** — N concurrent workers pull measurement batches from a shared channel; each `WriteBatch` call is timed. Streaming protocols (gRPC Stream, gRPC Bulk) use per-worker streams for maximum throughput, and so does PostgreSQL COPY (one dedicated connection per worker, since a COPY stream owns its connection while active).
5. **Verify** — Query actual row count via HTTP SQL API and compare against expected; log warning on mismatch.
6. **Report** — Compute throughput (rows/sec = total rows / wall clock time) and latency percentiles (p50/p95/p99)

Each protocol is benchmarked sequentially. Within a protocol run, batches are distributed across workers via a channel-based work queue.

## Verification

After a run, the tool automatically verifies row counts. You can also check manually:

```bash
mysql -h 127.0.0.1 -P 4002 -e "SHOW TABLES" public
mysql -h 127.0.0.1 -P 4002 -e "SELECT COUNT(*) FROM benchmark_grpc" public
```

## Requirements

- Go 1.26+
- `curl` and `nc` (for `bin/run.sh`)
