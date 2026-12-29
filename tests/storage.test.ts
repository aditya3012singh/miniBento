import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, it } from 'node:test';
import { UsageMeter } from '../src/metering/tracker.js';
import type { NormalizedTradeTick } from '../src/schema/trade.js';
import { DuckDbQueryEngine } from '../src/storage/duckdb.js';
import { writePartitionedParquet } from '../src/storage/parquet.js';
import { pruneParquetStorage } from '../src/storage/retention.js';

describe('Parquet round-trip & DuckDB slicing', () => {
  it('writes Hive-partitioned Snappy Parquet and queries exact BigInts back', async () => {
    const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'minibento-store-'));
    const engine = new DuckDbQueryEngine(tmpDir, 2.5);

    try {
      const sample: NormalizedTradeTick[] = [
        {
          ts_event: 1_735_419_000_123_456_789n,
          ts_recv: 1_735_419_000_124_000_000n,
          venue: 'COINBASE',
          symbol: 'BTC-USD',
          raw_symbol: 'BTC-USD',
          base_asset: 'BTC',
          quote_asset: 'USD',
          trade_id: 'cb-1',
          price_fixed: 94_250_500_000_000n,
          size_fixed: 145_000_000n,
          side: 'BUY',
          sequence: 1n,
        },
        {
          ts_event: 1_735_419_001_000_000_000n,
          ts_recv: 1_735_419_001_000_500_000n,
          venue: 'BINANCE',
          symbol: 'BTC-USDT',
          raw_symbol: 'BTCUSDT',
          base_asset: 'BTC',
          quote_asset: 'USDT',
          trade_id: 'bn-1',
          price_fixed: 94_265_010_000_000n,
          size_fixed: 250_000_000n,
          side: 'SELL',
          sequence: 2n,
        },
      ];

      const files = await writePartitionedParquet(tmpDir, sample);
      assert.equal(files.length, 2);

      const estAll = await engine.estimateSlice({});
      assert.equal(estAll.rowCount, 2);
      assert.ok(estAll.estimatedBytes.parquet > 0);
      assert.ok(estAll.estimatedBytes.jsonl > estAll.estimatedBytes.csv);

      const cbOnly = await engine.queryTicks({ venue: 'COINBASE' });
      assert.equal(cbOnly.length, 1);
      assert.equal(cbOnly[0]!.price_fixed, 94_250_500_000_000n);
      assert.equal(cbOnly[0]!.ts_event, 1_735_419_000_123_456_789n);

      const exportedCsv = await engine.exportSliceToTempFile({ symbol: 'BTC-USDT' }, 'csv');
      const csvText = await fs.readFile(exportedCsv.filePath, 'utf8');
      assert.equal(exportedCsv.rowCount, 1);
      assert.ok(csvText.includes('94265010000000'));
      await fs.rm(path.dirname(exportedCsv.filePath), { recursive: true, force: true });

      const exportedJsonl = await engine.exportSliceToTempFile({}, 'jsonl');
      assert.equal(exportedJsonl.rowCount, 2);
      const lines = (await fs.readFile(exportedJsonl.filePath, 'utf8')).trim().split('\n');
      assert.equal(lines.length, 2);
      const first = JSON.parse(lines[0]!) as { price: string; ts_event: string };
      assert.equal(first.price, '94250.5');
      assert.equal(first.ts_event, '1735419000123456789');
      await fs.rm(path.dirname(exportedJsonl.filePath), { recursive: true, force: true });
    } finally {
      await engine.close();
      await fs.rm(tmpDir, { recursive: true, force: true });
    }
  });
});

describe('retention pruner', () => {
  it('deletes expired date partitions and enforces maxDiskBytes oldest-first', async () => {
    const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'minibento-ret-'));
    try {
      const oldDir = path.join(tmpDir, 'venue=COINBASE', 'symbol=BTC-USD', 'date=2024-01-01');
      const midDir = path.join(tmpDir, 'venue=COINBASE', 'symbol=BTC-USD', 'date=2026-12-28');
      const newDir = path.join(tmpDir, 'venue=COINBASE', 'symbol=BTC-USD', 'date=2026-12-29');
      await fs.mkdir(oldDir, { recursive: true });
      await fs.mkdir(midDir, { recursive: true });
      await fs.mkdir(newDir, { recursive: true });

      await fs.writeFile(path.join(oldDir, 'part-1.parquet'), Buffer.alloc(100));
      await fs.writeFile(path.join(midDir, 'part-2.parquet'), Buffer.alloc(100));
      await fs.writeFile(path.join(newDir, 'part-3.parquet'), Buffer.alloc(100));

      const nowMs = Date.parse('2026-12-29T12:00:00Z');
      // Age rule removes 2024-01-01; disk cap (150 B) also removes 2026-12-28, keeping only newest 100 B
      const result = await pruneParquetStorage(
        tmpDir,
        { retentionHours: 168, maxDiskBytes: 150 },
        nowMs,
      );
      assert.equal(result.filesDeleted, 2);
      assert.equal(result.bytesDeleted, 200);
      assert.equal(result.remainingBytes, 100);
    } finally {
      await fs.rm(tmpDir, { recursive: true, force: true });
    }
  });
});

describe('usage metering', () => {
  it('computes exact per-key byte counts, message counts, and USD cost', () => {
    const meter = new UsageMeter(2.5); // $2.50 per GiB
    meter.record('key-a', 'export_parquet', 1024 ** 3, 1000, true);
    const summary = meter.getSummary('key-a');
    assert.equal(summary.usage?.bytesServed, 1024 ** 3);
    assert.equal(summary.usage?.messagesServed, 1000);
    assert.equal(summary.usage?.estimatedCostUsd, 2.5);
  });
});
