import fs from 'node:fs/promises';
import path from 'node:path';
import { ByteWriter, parquetWrite } from 'hyparquet-writer';
import { snappyCompress } from 'hysnappy';
import {
  formatUtcDatePartition,
  type NormalizedTradeTick,
} from '../schema/trade.js';

export interface WrittenParquetFile {
  path: string;
  venue: string;
  symbol: string;
  date: string;
  rowCount: number;
  bytes: number;
}

/**
 * Encode a homogeneous batch of NormalizedTradeTick rows into a Snappy-compressed
 * Apache Parquet buffer using pure JS/WASM (no native C++ toolchain required).
 */
export function encodeTicksToParquet(ticks: NormalizedTradeTick[]): Uint8Array {
  const n = ticks.length;
  const tsEvent = new Array<bigint>(n);
  const tsRecv = new Array<bigint>(n);
  const venue = new Array<string>(n);
  const symbol = new Array<string>(n);
  const rawSymbol = new Array<string>(n);
  const baseAsset = new Array<string>(n);
  const quoteAsset = new Array<string>(n);
  const tradeId = new Array<string>(n);
  const priceFixed = new Array<bigint>(n);
  const sizeFixed = new Array<bigint>(n);
  const side = new Array<string>(n);
  const sequence = new Array<bigint>(n);

  for (let i = 0; i < n; i++) {
    const t = ticks[i]!;
    tsEvent[i] = t.ts_event;
    tsRecv[i] = t.ts_recv;
    venue[i] = t.venue;
    symbol[i] = t.symbol;
    rawSymbol[i] = t.raw_symbol;
    baseAsset[i] = t.base_asset;
    quoteAsset[i] = t.quote_asset;
    tradeId[i] = t.trade_id;
    priceFixed[i] = t.price_fixed;
    sizeFixed[i] = t.size_fixed;
    side[i] = t.side;
    sequence[i] = t.sequence;
  }

  const writer = new ByteWriter();
  parquetWrite({
    writer,
    codec: 'SNAPPY',
    compressors: {
      SNAPPY: snappyCompress,
    },
    columnData: [
      { name: 'ts_event', data: tsEvent, type: 'INT64' },
      { name: 'ts_recv', data: tsRecv, type: 'INT64' },
      { name: 'venue', data: venue, type: 'STRING' },
      { name: 'symbol', data: symbol, type: 'STRING' },
      { name: 'raw_symbol', data: rawSymbol, type: 'STRING' },
      { name: 'base_asset', data: baseAsset, type: 'STRING' },
      { name: 'quote_asset', data: quoteAsset, type: 'STRING' },
      { name: 'trade_id', data: tradeId, type: 'STRING' },
      { name: 'price_fixed', data: priceFixed, type: 'INT64' },
      { name: 'size_fixed', data: sizeFixed, type: 'INT64' },
      { name: 'side', data: side, type: 'STRING' },
      { name: 'sequence', data: sequence, type: 'INT64' },
    ],
  });

  return new Uint8Array(writer.getBuffer());
}

/**
 * Group ticks into Hive partitions (venue=X/symbol=Y/date=YYYY-MM-DD), sort each
 * partition by (ts_event, sequence) for optimal Parquet min/max stats and compression,
 * write to a `.tmp` file, and atomically rename into place so readers never see partial files.
 */
export async function writePartitionedParquet(
  dataDir: string,
  ticks: NormalizedTradeTick[],
): Promise<WrittenParquetFile[]> {
  if (ticks.length === 0) return [];

  const groups = new Map<
    string,
    { venue: string; symbol: string; date: string; rows: NormalizedTradeTick[] }
  >();

  for (const tick of ticks) {
    const date = formatUtcDatePartition(tick.ts_event);
    const key = `${tick.venue}|${tick.symbol}|${date}`;
    let group = groups.get(key);
    if (!group) {
      group = {
        venue: tick.venue,
        symbol: tick.symbol,
        date,
        rows: [],
      };
      groups.set(key, group);
    }
    group.rows.push(tick);
  }

  const results: WrittenParquetFile[] = [];
  const stamp = `${Date.now()}-${process.hrtime.bigint().toString(36)}`;

  for (const group of groups.values()) {
    group.rows.sort((a, b) => {
      if (a.ts_event < b.ts_event) return -1;
      if (a.ts_event > b.ts_event) return 1;
      return a.sequence < b.sequence ? -1 : a.sequence > b.sequence ? 1 : 0;
    });

    const partitionDir = path.join(
      dataDir,
      `venue=${group.venue}`,
      `symbol=${group.symbol}`,
      `date=${group.date}`,
    );
    await fs.mkdir(partitionDir, { recursive: true });

    const partName = `part-${stamp}.parquet`;
    const tmpPath = path.join(partitionDir, `.${partName}.tmp`);
    const finalPath = path.join(partitionDir, partName);

    const bytes = encodeTicksToParquet(group.rows);
    await fs.writeFile(tmpPath, bytes);
    await fs.rename(tmpPath, finalPath);

    results.push({
      path: finalPath,
      venue: group.venue,
      symbol: group.symbol,
      date: group.date,
      rowCount: group.rows.length,
      bytes: bytes.byteLength,
    });
  }

  return results;
}
