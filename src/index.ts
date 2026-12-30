import { loadConfig } from './config.js';
import type { BaseWsAdapter, TickHandler } from './ingestion/adapter.js';
import { BinanceAdapter } from './ingestion/binance.js';
import { CoinbaseAdapter } from './ingestion/coinbase.js';
import { UsageMeter } from './metering/tracker.js';
import { BasisTracker } from './metrics/basis.js';
import { LatencyTracker, ThroughputCounter } from './metrics/latency.js';
import { MonotonicClock } from './schema/decimal.js';
import type { NormalizedTradeTick } from './schema/trade.js';
import { createServer } from './server/app.js';
import { LiveWsHub } from './server/live-ws.js';
import { ReplayWsServer } from './server/replay-ws.js';
import { TickBatchBuffer } from './storage/buffer.js';
import { DuckDbQueryEngine } from './storage/duckdb.js';
import { ParquetWriterWorker } from './storage/parquet-pool.js';
import { pruneParquetStorage } from './storage/retention.js';

async function main(): Promise<void> {
  const config = loadConfig();
  const clock = new MonotonicClock();
  const normalizeLatency = new LatencyTracker(10_000);
  const emitLatency = new LatencyTracker(10_000);
  const throughput = new ThroughputCounter();
  const basis = new BasisTracker();
  const parquetWorker = new ParquetWriterWorker();
  const meter = new UsageMeter(config.pricePerGbUsd);
  const queryEngine = new DuckDbQueryEngine(
    config.dataDir,
    config.pricePerGbUsd,
    config.duckdbMemoryLimit,
  );

  const buffer = new TickBatchBuffer({
    dataDir: config.dataDir,
    maxRows: config.flushMaxRows,
    flushIntervalMs: config.flushIntervalMs,
    writer: (dir, ticks) => parquetWorker.write(dir, ticks),
    onFlush: (files, ms) => {
      const totalRows = files.reduce((s, f) => s + f.rowCount, 0);
      const totalBytes = files.reduce((s, f) => s + f.bytes, 0);
      console.log(
        `[storage] flushed ${totalRows} ticks -> ${files.length} parquet file(s) (${totalBytes} B) in ${ms}ms`,
      );
      if (config.maxDiskMb > 0 || config.retentionHours > 0) {
        void pruneParquetStorage(config.dataDir, {
          maxDiskBytes: config.maxDiskMb * 1024 * 1024,
          retentionHours: config.retentionHours,
        }).then((pruned) => {
          if (pruned.filesDeleted > 0) {
            console.log(
              `[retention] pruned ${pruned.filesDeleted} old parquet file(s) (${pruned.bytesDeleted} B reclaimed)`,
            );
          }
        }).catch((err) => {
          console.error('[retention] prune error:', err);
        });
      }
    },
    onError: (err) => {
      console.error('[storage] flush error:', err);
    },
  });

  const liveHub = new LiveWsHub(
    meter,
    emitLatency,
    config.wsMaxBufferedBytes,
    config.apiKeys,
  );
  const replayServer = new ReplayWsServer(queryEngine, meter, config.apiKeys);

  let sequence = 0n;
  const nextSequence = () => {
    sequence += 1n;
    return sequence;
  };

  const handler: TickHandler = {
    onTick(tick: NormalizedTradeTick, hrStartNs: bigint, normalizeNs: bigint) {
      normalizeLatency.recordNs(normalizeNs);
      throughput.inc();
      basis.update(tick);

      liveHub.broadcast(tick, hrStartNs);
      buffer.push(tick);
    },
  };

  const adapters: BaseWsAdapter[] = [];
  if (config.venues.includes('COINBASE')) {
    adapters.push(
      new CoinbaseAdapter({
        wsUrl: config.coinbaseWsUrl,
        productIds: ['BTC-USD'],
        clock,
        handler,
        nextSequence,
      }),
    );
  }
  if (config.venues.includes('BINANCE')) {
    adapters.push(
      new BinanceAdapter({
        wsUrl: config.binanceWsUrl,
        clock,
        handler,
        nextSequence,
      }),
    );
  }

  const app = await createServer({
    config,
    adapters,
    buffer,
    queryEngine,
    meter,
    normalizeLatency,
    emitLatency,
    throughput,
    basis,
    parquetWorker,
    liveHub,
    replayServer,
  });

  buffer.start();
  for (const adapter of adapters) {
    adapter.start();
  }

  await app.listen({ port: config.port, host: config.host });
  console.log(
    `[minibento] listening on http://${config.host}:${config.port} | venues=${config.venues.join(',')} | dataDir=${config.dataDir}`,
  );

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`\n[minibento] ${signal} received, shutting down gracefully...`);

    for (const adapter of adapters) {
      adapter.stop();
    }
    try {
      const flushed = await buffer.stopAndFlush();
      const rows = flushed.reduce((s, f) => s + f.rowCount, 0);
      if (rows > 0) {
        console.log(`[minibento] final flush persisted ${rows} tick(s)`);
      }
    } catch (err) {
      console.error('[minibento] final flush failed:', err);
    }

    liveHub.close();
    replayServer.close();
    await parquetWorker.close();
    await app.close();
    await queryEngine.close();
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((err) => {
  console.error('[minibento] fatal startup error:', err);
  process.exit(1);
});
