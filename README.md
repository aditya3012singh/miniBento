# MiniBento

A focused, systems-heavy **normalized market data ingestion, Parquet storage, replay & usage-metering engine** written in TypeScript/Node.js — inspired by [Databento](https://databento.com/).

MiniBento ingests heterogeneous real-time crypto trade streams (**Coinbase Advanced Trade** and **Binance Spot**), normalizes them into a single DBN-inspired fixed-point schema (`1e9` scaling, epoch nanoseconds, aggressor/taker side), persists batched **Snappy-compressed Hive-partitioned Parquet** files, queries slices directly with **DuckDB** (`@duckdb/node-api`), streams live or replayed ticks over WebSockets with backpressure protection, and tracks **byte- and message-level usage metering**.

---

## Architecture

```text
  Coinbase Advanced Trade WS          Binance Spot WS
  (BTC-USD, maker side, RFC3339)      (BTCUSDT, isBuyerMaker, ms epoch)
               │                                 │
               ▼                                 ▼
  ┌──────────────────────────────────────────────────────────┐
  │  Resilient BaseWsAdapter (backoff+jitter, ping, dedup,   │
  │  out-of-order tracking, HTTP status capture)             │
  └──────────────────────────┬───────────────────────────────┘
                             ▼
  ┌──────────────────────────────────────────────────────────┐
  │  Lossless Normalization Layer (minibento.trades.v1)      │
  │   • String → BigInt fixed-point (1e9 DBN scale)          │
  │   • Sub-ms RFC3339 / ms → epoch ns (BigInt)              │
  │   • Maker flags normalized to aggressor (taker) side     │
  │   • Monotonic-anchored ts_recv (process.hrtime.bigint)   │
  │   • Honest quote assets: BTC-USD vs BTC-USDT             │
  │   • Live cross-venue basis tracker (exact BigInt bps)    │
  └────────────────┬─────────────────────────┬───────────────┘
                   │                         │
                   ▼                         ▼
     ┌─────────────────────────┐   ┌─────────────────────────┐
     │  Live WS Fan-Out Hub    │   │  In-Memory Batch Buffer │
     │  • Venue/symbol filters │   │  • Flush by rows/timer  │
     │  • Backpressure guard   │   │  • worker_threads pool  │
     │  • Byte/msg metering    │   │  • Atomic .tmp → rename │
     └─────────────────────────┘   └────────────┬────────────┘
                                                ▼
                              data/venue=.../symbol=.../date=.../part-*.parquet
                                          (Snappy)
                                                │
                                                ▼
                               ┌────────────────────────────────┐
                               │  DuckDB (@duckdb/node-api)     │
                               │  • /v1/estimate (bytes & cost) │
                               │  • /v1/candles  (OHLCV SQL)    │
                               │  • /v1/export (parquet|csv|jl) │
                               │  • /ws/replay (1x/10x/100x/max)│
                               └────────────────────────────────┘
```

---

## Unified Schema (`minibento.trades.v1`)

| Field | Type | Description |
| :--- | :--- | :--- |
| `ts_event` | `INT64` | Exchange trade timestamp in UTC epoch nanoseconds |
| `ts_recv` | `INT64` | Ingest receive timestamp in UTC epoch ns (monotonic-anchored) |
| `venue` | `STRING` | `COINBASE` \| `BINANCE` |
| `symbol` | `STRING` | Canonical pair (`BTC-USD` vs `BTC-USDT` kept distinct) |
| `raw_symbol` | `STRING` | Exchange-native symbol (`BTC-USD`, `BTCUSDT`) |
| `base_asset` | `STRING` | `BTC` |
| `quote_asset` | `STRING` | `USD` \| `USDT` |
| `trade_id` | `STRING` | Exchange trade ID (used for bounded deduplication) |
| `price_fixed` | `INT64` | Fixed-point price scaled by `1_000_000_000` ($10^9$, DBN style) |
| `size_fixed` | `INT64` | Fixed-point quantity scaled by `1_000_000_000` ($10^9$) |
| `side` | `STRING` | **Aggressor / taker** side (`BUY` \| `SELL`) |
| `sequence` | `INT64` | Engine-assigned monotonic sequence number |

JSON/WebSocket payloads serialize all `BigInt` fields as strings (plus lossless formatted `price` and `size` decimal strings) so IEEE-754 floating-point precision loss never occurs end-to-end.

---

## Key Market-Data Edge Cases Handled

1. **Coinbase Maker vs Taker Side Inversion:** Coinbase Advanced Trade `market_trades` reports `side` from the **maker's** perspective (`SELL` means a resting ask was lifted by an aggressive buyer → normalized `BUY`). Binance reports `m` (`isBuyerMaker`: `true` → normalized `SELL`). Both venues are aligned onto **aggressor (taker) side**.
2. **Honest Quote Assets (`BTC-USDT` ≠ `BTC-USD`):** Binance Spot trades Tether (`USDT`), not fiat `USD`. Silently aliasing `BTCUSDT` → `BTC-USD` hides basis spread. MiniBento preserves `BTC-USDT` and `BTC-USD` distinctly while supporting `?base=BTC` filtering across both.
3. **Zero-Float Parsing:** Decimal strings are parsed character-by-character directly into `BigInt` scaled by `1e9` (`parseDecimalToFixed`). RFC3339 timestamps preserve full microsecond/nanosecond digits instead of using `Date.parse()` (which truncates to ms).
4. **Monotonic Clock & Out-of-Order Detection:** `ts_recv` is anchored to `process.hrtime.bigint()` at startup to avoid NTP jumps corrupting in-process latency histograms. Out-of-order `ts_event` ticks are counted per venue in `/metrics`.
5. **Deduplication & Reconnect Resilience:** Bounded FIFO `TradeDeduplicator` keyed by `venue:trade_id` prevents duplicate emissions on reconnect; exponential backoff with jitter + ping/pong stale-stream watchdog + initial Coinbase snapshot skipping keep the live feed clean.
6. **Slow-Consumer Backpressure:** On `/ws/live`, clients whose `ws.bufferedAmount` exceeds `WS_MAX_BUFFERED_BYTES` (default 1 MiB) receive a `SLOW_CONSUMER` error frame and are disconnected before unbounded buffering can OOM the server.
7. **Atomic Parquet Writes (No Small-Files Trap):** Ticks accumulate in memory (`FLUSH_MAX_ROWS=5000` or `FLUSH_INTERVAL_MS=30000`), flush to `.tmp` files, and atomically `rename` into Hive partitions (`venue=.../symbol=.../date=YYYY-MM-DD/`). `SIGINT`/`SIGTERM` triggers a final flush before exit.
8. **Binance Cloud Geo-Block Awareness:** Both `stream.binance.com` and `data-stream.binance.vision` return HTTP `451` from US IP ranges. `BaseWsAdapter` captures and surfaces `lastHttpStatus` and `lastError` cleanly in `/health` and `/metrics`. You can disable Binance via `VENUES=COINBASE` or deploy in an EU/Asia region.

---

## Real Live Capture Findings (Phase 1 vs. Phase 2)

Both snapshots were captured directly against live public **Coinbase Advanced Trade** (`BTC-USD`) and **Binance Spot** (`BTC-USDT`) feeds on Node `v24.22.1` (`win32/x64`). Full JSON artifacts live in [`benchmarks/baseline-metrics.json`](./benchmarks/baseline-metrics.json) and [`benchmarks/phase2-metrics.json`](./benchmarks/phase2-metrics.json).

| Metric | Phase 1 (Main-Thread Writer) | Phase 2 (`worker_threads` + Timing Fix) |
| :--- | :---: | :---: |
| Sample duration / ticks | `749s` / `31,850` ticks (`24` flushes) | `90s` / `2,632` ticks (`3` flushes) |
| Throughput (avg / peak) | `42.5/s` / `249.3/s` | `29.2/s` avg |
| `normalize` latency (`p50` / `p95` / `p99`) | `31.2` / `780.4` / **`1,847.2 µs`** | `29.8` / `103.5` / **`164.1 µs`** |
| `recv→emit` latency (`p50` / `p95` / `p99`) | `124.1` / `860.5` / **`1,955.8 µs`** | `99.2` / `247.8` / **`420.7 µs`** |
| Event-loop lag (`p99` / `max`) | `25.69 ms` / **`120.65 ms`** | `27.66 ms` / **`48.50 ms`** |
| Live Snappy Parquet size | **`22.6 B/row`** (`713.8 KB` / `31,564` rows) | **`24.4 B/row`** (`64.1 KB` / `2,631` rows) |
| Live WS JSON payload size | `361.5 B/row` (**~16.0× larger**) | `358.5 B/row` (**~14.7× larger**) |
| Coinbase out-of-order (`ooo`) | `2,483 / 5,449` (**`45.6%`**) | `238 / 577` (**`41.2%`**) |
| Binance out-of-order (`ooo`) | `0 / 26,401` (`0.0%`) | `0 / 2,055` (`0.0%`) |
| Live basis (`BTC-USDT − BTC-USD`) | `+$53.71` (`+11.04 bps`) *(manual check)* | **`+$50.97` (`+10.45 bps`)** *(live tracked)* |
| Auto-reconnect recovery | `7` reconnects/venue, `0` dups, `0` errors | `0` reconnects, `0` restarts |

**Engineering notes (honest attribution):**
- The `normalize p99` drop (`1,847 µs → 164 µs`) came primarily from **fixing a per-batch measurement bug**: Phase 1 captured `hrStartNs` once per WebSocket frame, so later ticks inside a 10–30 trade Coinbase batch accidentally included earlier ticks' `ws.send()` time.
- Offloading Snappy Parquet encoding to **`worker_threads`** removed synchronous compression pauses from the hot loop; event-loop `max` lag dropped from `120.65 ms` to `48.50 ms` (note: Windows OS timer resolution keeps idle `p50`/`p99` around `16–27 ms`).
- Phase 2 sample window (`90s`) is shorter than Phase 1 (`749s`); re-run over a longer window to stress peak volatility equally.

---

## Benchmarks (Synthetic vs Live)

Live public crypto feeds typically average **5–50 trades/sec** (bursting into hundreds during spikes), which doesn't stress a normalization engine. To measure true pipeline throughput reproducibly, `npm run bench` replays 50,000 raw Binance & Coinbase JSON payloads through the **exact same production parsers and Snappy Parquet writer**.

Measured on **Node `v24.22.1` (`win32/x64`)**:

| Metric | Value |
| :--- | :--- |
| Messages processed | `50,000` (50% Binance, 50% Coinbase) |
| Parse wall time | `245.23 ms` |
| **Synthetic throughput** | **`203,892` normalized ticks/sec** |
| Normalization latency (mean) | `4.7 µs` |
| Normalization latency (p50) | `4.2 µs` |
| Normalization latency (p95) | `7.8 µs` |
| Normalization latency (p99) | `10.6 µs` |
| Normalization latency (max) | `3,848.3 µs` *(V8 GC / runtime tail spike)* |
| Snappy Parquet write (2 partitions) | `244.13 ms` (`531,067 bytes`) |
| Parquet bytes/row (synthetic) | `10.6 B/row` vs `~290 B/row` JSONL (`27.3×` smaller)* |

*\*Note: Synthetic payloads have higher value repetition than real-world market ticks; expect ~6×–12× compression in live capture.*

Reproduce locally:

```bash
npm run bench
```

---

## Quick Start

```bash
npm install
npm run build
npm start
```

Open **`http://localhost:3000`** for the minimal live tape, DuckDB slice estimator, flat-file exporter, and historical replay UI.

### API & WebSocket Endpoints

- `GET /health` — Engine status + per-venue connection state
- `GET /metrics` — `p50`/`p95`/`p99`/`max` normalization & emit latency (µs), V8 event-loop lag (ms), throughput, buffer/storage stats, and per-key usage
- `GET /v1/schema` — Canonical schema metadata
- `GET /v1/storage` — Partition & file summary on disk
- `GET /v1/usage?apiKey=demo` — Byte, message, request, and simulated USD cost metering
- `POST /v1/flush` — Force flush in-memory batch buffer to Parquet
- `GET /v1/estimate?venue=COINBASE&symbol=BTC-USD&start=...&end=...` — Row count, byte size estimates (`parquet`/`csv`/`jsonl`), and estimated cost (`$2.50/GB`)
- `GET /v1/candles?symbol=BTC-USDT&interval=1m&limit=200` — Vectorized DuckDB OHLCV aggregation (`1s` | `5s` | `15s` | `1m` | `5m` | `15m` | `1h`) with `arg_min`/`arg_max` struct tie-breaking
- `GET /v1/export?format=parquet&venue=COINBASE&apiKey=demo` — Download sliced flat file (returns `X-Minibento-Bytes`, `X-Minibento-Rows`, `X-Minibento-Cost-Usd` headers)
- `WS /ws/live?venue=ALL&symbol=ALL&base=BTC&apiKey=demo` — Real-time unified trade stream (supports dynamic JSON `{ "type": "subscribe", ... }`)
- `WS /ws/replay?venue=ALL&symbol=ALL&speed=10&limit=5000&apiKey=demo` — Historical Parquet replay at `1x`, `10x`, `100x`, or `max`

### Tests, Retention & Docker

Optional retention env vars (to prevent local `./data` from filling your disk during long runs):

```bash
MAX_DISK_MB=512         # Delete oldest Parquet files when total exceeds 512 MB (0 = unlimited)
RETENTION_HOURS=168     # Delete date partitions older than 7 days (0 = disabled)
FLUSH_INTERVAL_MS=300000 # Use 5 min for long-running captures to avoid tiny files
```

```bash
npm test
docker build -t minibento .
docker run -p 3000:3000 -v $(pwd)/data:/app/data minibento
```

---

## Why Node.js & Production Roadmap

Node.js/TypeScript excels at rapid iteration and concurrent WebSocket I/O, and easily sustains tens of thousands of normalized ticks/sec in a single process. As shown honestly in the benchmark above, **tail latency (`max = 3.85 ms`) reflects V8 garbage-collection pauses** and single-threaded event-loop scheduling.

In a production HFT/institutional hot path, the next steps would be:
1. Move ingestion, normalization, and binary encoding (e.g., SBE / DBN / FlatBuffers) to **Rust or C++** with lock-free ring buffers and zero-copy parsing (`simdjson` / custom parser).
2. Add **Kraken WebSocket v2** (handling JSON number precision via raw-token parsing) and **order-book (`mbp-1` / `mbo`)** schemas alongside trades.
3. Introduce background **Parquet compaction** + object storage upload (S3/R2) for long-term cold tiers.
4. Persist usage metering into a durable store (SQLite/Postgres/ClickHouse) with rate limits and signed API keys.
