import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { parseBinancePayload } from '../ingestion/binance.js';
import { parseCoinbasePayload } from '../ingestion/coinbase.js';
import { LatencyTracker } from '../metrics/latency.js';
import { MonotonicClock } from '../schema/decimal.js';
import type { NormalizedTradeTick } from '../schema/trade.js';
import { writePartitionedParquet } from '../storage/parquet.js';

/**
 * Deterministic synthetic benchmark harness.
 *
 * Replays realistic raw Binance & Coinbase JSON payloads through the exact same
 * production parsers and Snappy-compressed Parquet writer so README numbers are
 * reproducible and transparently separated from live public feed tick rates.
 */
async function main(): Promise<void> {
  const totalMessages = Number.parseInt(process.env.BENCH_MESSAGES || '50000', 10);
  const clock = new MonotonicClock();
  const normLatency = new LatencyTracker(Math.min(totalMessages, 50_000));

  let seq = 0n;
  const nextSequence = () => {
    seq += 1n;
    return seq;
  };

  // Pre-build raw JSON payloads representing real exchange frames
  const binanceSamples = Array.from({ length: 100 }, (_, i) =>
    JSON.stringify({
      e: 'trade',
      E: 1735419000000 + i,
      s: 'BTCUSDT',
      t: 400000000 + i,
      p: `94250.${(i % 100).toString().padStart(2, '0')}`,
      q: `0.${((i % 900) + 100).toString()}`,
      T: 1735419000000 + i,
      m: i % 2 === 0,
    }),
  );

  const coinbaseSamples = Array.from({ length: 100 }, (_, i) =>
    JSON.stringify({
      channel: 'market_trades',
      client_id: '',
      timestamp: `2024-12-28T20:50:${(i % 60).toString().padStart(2, '0')}.123456Z`,
      sequence_num: i,
      events: [
        {
          type: 'update',
          trades: [
            {
              trade_id: String(900000000 + i),
              product_id: 'BTC-USD',
              price: `94248.${(i % 100).toString().padStart(2, '0')}`,
              size: `0.${((i % 500) + 50).toString()}`,
              side: i % 2 === 0 ? 'SELL' : 'BUY',
              time: `2024-12-28T20:50:${(i % 60).toString().padStart(2, '0')}.${(i * 1000).toString().padStart(6, '0')}Z`,
            },
          ],
        },
      ],
    }),
  );

  // Warm up V8 JIT before measuring
  for (let i = 0; i < 2_000; i++) {
    const ctx = { tsRecvNs: clock.nowEpochNs(), hrStartNs: clock.nowHrNs(), nextSequence };
    if (i % 2 === 0) parseBinancePayload(binanceSamples[i % 100]!, ctx);
    else parseCoinbasePayload(coinbaseSamples[i % 100]!, ctx);
  }
  seq = 0n;

  const collected: NormalizedTradeTick[] = [];
  const startWallHr = process.hrtime.bigint();

  for (let i = 0; i < totalMessages; i++) {
    const hr0 = process.hrtime.bigint();
    const ctx = { tsRecvNs: clock.nowEpochNs(), hrStartNs: hr0, nextSequence };
    const batch =
      i % 2 === 0
        ? parseBinancePayload(binanceSamples[i % 100]!, ctx)
        : parseCoinbasePayload(coinbaseSamples[i % 100]!, ctx);
    const hr1 = process.hrtime.bigint();
    normLatency.recordNs(hr1 - hr0);
    for (const tick of batch.ticks) {
      collected.push(tick);
    }
  }

  const totalParseMs = Number(process.hrtime.bigint() - startWallHr) / 1_000_000;
  const ticksPerSec = Math.round((collected.length * 1_000) / totalParseMs);
  const lat = normLatency.snapshot();

  // Benchmark Snappy-compressed partitioned Parquet write
  const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'minibento-bench-'));
  const flushStart = process.hrtime.bigint();
  const written = await writePartitionedParquet(tmpDir, collected);
  const flushMs = Number(process.hrtime.bigint() - flushStart) / 1_000_000;
  const totalParquetBytes = written.reduce((acc, f) => acc + f.bytes, 0);
  const rawJsonBytes = collected.length * 290;
  const compressionRatio = rawJsonBytes / Math.max(1, totalParquetBytes);

  await fs.rm(tmpDir, { recursive: true, force: true });

  console.log('=== MiniBento Synthetic Benchmark ===');
  console.log(`Runtime:           Node ${process.version} (${process.platform}/${process.arch})`);
  console.log(`Messages parsed:   ${collected.length.toLocaleString()} (50% Binance, 50% Coinbase)`);
  console.log(`Parse wall time:   ${totalParseMs.toFixed(2)} ms`);
  console.log(`Throughput:        ${ticksPerSec.toLocaleString()} normalized ticks/sec`);
  console.log(`Norm latency mean: ${lat.meanUs} us`);
  console.log(`Norm latency p50:  ${lat.p50Us} us`);
  console.log(`Norm latency p95:  ${lat.p95Us} us`);
  console.log(`Norm latency p99:  ${lat.p99Us} us`);
  console.log(`Norm latency max:  ${lat.maxUs} us`);
  console.log(`Parquet write:     ${flushMs.toFixed(2)} ms (${written.length} partitions, ${totalParquetBytes.toLocaleString()} bytes)`);
  console.log(`Bytes/row Parquet: ${(totalParquetBytes / collected.length).toFixed(1)} B vs ~290 B JSONL (${compressionRatio.toFixed(1)}x smaller)`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
