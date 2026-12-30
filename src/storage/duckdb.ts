import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { DuckDBInstance, type DuckDBConnection } from '@duckdb/node-api';
import { formatFixedToDecimal } from '../schema/decimal.js';
import {
  toWireTradeTick,
  type NormalizedTradeTick,
  type Side,
  type Venue,
} from '../schema/trade.js';

export type ExportFormat = 'parquet' | 'csv' | 'jsonl';
export type CandleInterval = '1s' | '5s' | '15s' | '1m' | '5m' | '15m' | '1h';

export interface OhlcvCandle {
  bucketTsNs: string;
  bucketIso: string;
  openFixed: string;
  highFixed: string;
  lowFixed: string;
  closeFixed: string;
  volumeFixed: string;
  open: string;
  high: string;
  low: string;
  close: string;
  volume: string;
  tradeCount: number;
}

const CANDLE_BUCKET_NS: Record<CandleInterval, bigint> = {
  '1s': 1_000_000_000n,
  '5s': 5_000_000_000n,
  '15s': 15_000_000_000n,
  '1m': 60_000_000_000n,
  '5m': 300_000_000_000n,
  '15m': 900_000_000_000n,
  '1h': 3_600_000_000_000n,
};

export interface SliceQuery {
  venue?: Venue;
  symbol?: string;
  baseAsset?: string;
  startNs?: bigint;
  endNs?: bigint;
}

export interface SliceEstimate {
  rowCount: number;
  fileCount: number;
  minTsEvent: string | null;
  maxTsEvent: string | null;
  estimatedBytes: {
    parquet: number;
    csv: number;
    jsonl: number;
  };
  estimatedCostUsd: {
    parquet: number;
    csv: number;
    jsonl: number;
  };
  pricePerGbUsd: number;
}

export interface StorageSummary {
  dataDir: string;
  parquetFiles: number;
  totalBytesOnDisk: number;
  partitions: string[];
  venues: string[];
  symbols: string[];
}

const SYMBOL_RE = /^[A-Z0-9]+-[A-Z0-9]+$/;
const ASSET_RE = /^[A-Z0-9]{2,12}$/;
const MEMORY_LIMIT_RE = /^\d+(?:KB|MB|GB|KiB|MiB|GiB)$/i;
const VALID_VENUES = new Set<string>(['COINBASE', 'BINANCE']);
const AVG_JSONL_BYTES_PER_ROW = 290;
const AVG_CSV_BYTES_PER_ROW = 135;
const FALLBACK_PARQUET_BYTES_PER_ROW = 48;

function toSqlPath(filePath: string): string {
  return filePath.replace(/\\/g, '/').replace(/'/g, "''");
}

function toBigInt(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number') return BigInt(Math.trunc(value));
  if (typeof value === 'string') return BigInt(value);
  return 0n;
}

async function listParquetFiles(dir: string): Promise<string[]> {
  const results: string[] = [];
  let entries;
  try {
    entries = await fs.readdir(dir, { withFileTypes: true });
  } catch {
    return results;
  }

  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      const nested = await listParquetFiles(full);
      results.push(...nested);
    } else if (entry.isFile() && entry.name.endsWith('.parquet') && !entry.name.startsWith('.')) {
      results.push(full);
    }
  }
  return results;
}

function buildWhereClause(query: SliceQuery): string {
  const clauses: string[] = [];

  if (query.venue) {
    const upper = query.venue.toUpperCase();
    if (!VALID_VENUES.has(upper)) {
      throw new Error(`Invalid venue filter: "${query.venue}"`);
    }
    clauses.push(`venue = '${upper}'`);
  }

  if (query.symbol) {
    const upper = query.symbol.toUpperCase();
    if (!SYMBOL_RE.test(upper)) {
      throw new Error(`Invalid symbol filter: "${query.symbol}"`);
    }
    clauses.push(`symbol = '${upper}'`);
  }

  if (query.baseAsset) {
    const upper = query.baseAsset.toUpperCase();
    if (!ASSET_RE.test(upper)) {
      throw new Error(`Invalid base asset filter: "${query.baseAsset}"`);
    }
    clauses.push(`base_asset = '${upper}'`);
  }

  if (query.startNs !== undefined) {
    clauses.push(`ts_event >= ${query.startNs.toString()}::BIGINT`);
  }

  if (query.endNs !== undefined) {
    clauses.push(`ts_event <= ${query.endNs.toString()}::BIGINT`);
  }

  return clauses.length > 0 ? `WHERE ${clauses.join(' AND ')}` : '';
}

function roundUsd(bytes: number, pricePerGbUsd: number): number {
  const gb = bytes / (1024 ** 3);
  return Number((gb * pricePerGbUsd).toFixed(8));
}

/**
 * Analytical query engine backed by DuckDB (`@duckdb/node-api`).
 * Queries partitioned Parquet files directly with predicate pushdown & column
 * pruning without loading full datasets into the Node.js heap.
 */
export class DuckDbQueryEngine {
  private instance: DuckDBInstance | null = null;
  private conn: DuckDBConnection | null = null;

  constructor(
    private readonly dataDir: string,
    private readonly pricePerGbUsd: number = 2.5,
    private readonly memoryLimit: string = '128MB',
  ) {}

  private async ensureConnection(): Promise<DuckDBConnection> {
    if (!this.instance) {
      this.instance = await DuckDBInstance.create(':memory:');
    }
    if (!this.conn) {
      this.conn = await this.instance.connect();
      const safeLimit = MEMORY_LIMIT_RE.test(this.memoryLimit)
        ? this.memoryLimit
        : '128MB';
      await this.conn.run(`SET memory_limit = '${safeLimit}'`);
    }
    return this.conn;
  }

  async close(): Promise<void> {
    if (this.conn) {
      this.conn.closeSync();
      this.conn = null;
    }
    if (this.instance) {
      this.instance.closeSync();
      this.instance = null;
    }
  }

  async getStorageSummary(): Promise<StorageSummary> {
    const files = await listParquetFiles(this.dataDir);
    let totalBytes = 0;
    const partitions = new Set<string>();
    const venues = new Set<string>();
    const symbols = new Set<string>();

    for (const file of files) {
      try {
        const stat = await fs.stat(file);
        totalBytes += stat.size;
      } catch {
        // Ignore vanished file
      }
      const rel = path.relative(this.dataDir, path.dirname(file)).replace(/\\/g, '/');
      partitions.add(rel);
      const venueMatch = /venue=([^/]+)/.exec(rel);
      if (venueMatch?.[1]) venues.add(venueMatch[1]);
      const symbolMatch = /symbol=([^/]+)/.exec(rel);
      if (symbolMatch?.[1]) symbols.add(symbolMatch[1]);
    }

    return {
      dataDir: this.dataDir,
      parquetFiles: files.length,
      totalBytesOnDisk: totalBytes,
      partitions: Array.from(partitions).sort(),
      venues: Array.from(venues).sort(),
      symbols: Array.from(symbols).sort(),
    };
  }

  async estimateSlice(query: SliceQuery): Promise<SliceEstimate> {
    const files = await listParquetFiles(this.dataDir);
    if (files.length === 0) {
      return {
        rowCount: 0,
        fileCount: 0,
        minTsEvent: null,
        maxTsEvent: null,
        estimatedBytes: { parquet: 0, csv: 0, jsonl: 0 },
        estimatedCostUsd: { parquet: 0, csv: 0, jsonl: 0 },
        pricePerGbUsd: this.pricePerGbUsd,
      };
    }

    let totalDiskBytes = 0;
    for (const f of files) {
      try {
        totalDiskBytes += (await fs.stat(f)).size;
      } catch {
        // Skip file
      }
    }

    const conn = await this.ensureConnection();
    const glob = toSqlPath(path.join(this.dataDir, '**', '*.parquet'));
    const where = buildWhereClause(query);

    const reader = await conn.runAndReadAll(`
      SELECT
        COUNT(*)::BIGINT AS row_count,
        MIN(ts_event) AS min_ts,
        MAX(ts_event) AS max_ts
      FROM read_parquet('${glob}', hive_partitioning = false)
      ${where}
    `);

    const rows = reader.getRowObjects();
    const row = rows[0] ?? {};
    const rowCount = Number(toBigInt(row.row_count));

    const totalReader = await conn.runAndReadAll(`
      SELECT COUNT(*)::BIGINT AS total_rows
      FROM read_parquet('${glob}', hive_partitioning = false)
    `);
    const totalRows = Number(
      toBigInt(totalReader.getRowObjects()[0]?.total_rows ?? 0n),
    );

    const avgParquetBytesPerRow =
      totalRows > 0 && totalDiskBytes > 0
        ? totalDiskBytes / totalRows
        : FALLBACK_PARQUET_BYTES_PER_ROW;

    const estParquet = Math.ceil(rowCount * avgParquetBytesPerRow);
    const estCsv = rowCount * AVG_CSV_BYTES_PER_ROW;
    const estJsonl = rowCount * AVG_JSONL_BYTES_PER_ROW;

    return {
      rowCount,
      fileCount: files.length,
      minTsEvent:
        row.min_ts !== null && row.min_ts !== undefined
          ? toBigInt(row.min_ts).toString()
          : null,
      maxTsEvent:
        row.max_ts !== null && row.max_ts !== undefined
          ? toBigInt(row.max_ts).toString()
          : null,
      estimatedBytes: {
        parquet: estParquet,
        csv: estCsv,
        jsonl: estJsonl,
      },
      estimatedCostUsd: {
        parquet: roundUsd(estParquet, this.pricePerGbUsd),
        csv: roundUsd(estCsv, this.pricePerGbUsd),
        jsonl: roundUsd(estJsonl, this.pricePerGbUsd),
      },
      pricePerGbUsd: this.pricePerGbUsd,
    };
  }

  async queryTicks(
    query: SliceQuery,
    limit: number = 10_000,
    offset: number = 0,
  ): Promise<NormalizedTradeTick[]> {
    const files = await listParquetFiles(this.dataDir);
    if (files.length === 0) return [];

    const conn = await this.ensureConnection();
    const glob = toSqlPath(path.join(this.dataDir, '**', '*.parquet'));
    const where = buildWhereClause(query);
    const safeLimit = Math.max(1, Math.min(100_000, Math.trunc(limit)));
    const safeOffset = Math.max(0, Math.trunc(offset));

    const reader = await conn.runAndReadAll(`
      SELECT
        ts_event, ts_recv, venue, symbol, raw_symbol,
        base_asset, quote_asset, trade_id,
        price_fixed, size_fixed, side, sequence
      FROM read_parquet('${glob}', hive_partitioning = false)
      ${where}
      ORDER BY ts_event ASC, sequence ASC
      LIMIT ${safeLimit}
      OFFSET ${safeOffset}
    `);

    return reader.getRowObjects().map((r) => ({
      ts_event: toBigInt(r.ts_event),
      ts_recv: toBigInt(r.ts_recv),
      venue: String(r.venue) as Venue,
      symbol: String(r.symbol),
      raw_symbol: String(r.raw_symbol),
      base_asset: String(r.base_asset),
      quote_asset: String(r.quote_asset),
      trade_id: String(r.trade_id),
      price_fixed: toBigInt(r.price_fixed),
      size_fixed: toBigInt(r.size_fixed),
      side: String(r.side) as Side,
      sequence: toBigInt(r.sequence),
    }));
  }

  /**
   * Compute OHLCV candles directly over partitioned Parquet files via DuckDB
   * vectorized SQL aggregation (zero full-dataset load into Node.js heap).
   */
  async queryCandles(
    query: SliceQuery,
    interval: CandleInterval = '1m',
    limit: number = 200,
  ): Promise<OhlcvCandle[]> {
    const bucketNs = CANDLE_BUCKET_NS[interval];
    if (!bucketNs) {
      throw new Error(`Invalid candle interval: "${interval}"`);
    }

    const files = await listParquetFiles(this.dataDir);
    if (files.length === 0) return [];

    const conn = await this.ensureConnection();
    const glob = toSqlPath(path.join(this.dataDir, '**', '*.parquet'));
    const where = buildWhereClause(query);
    const safeLimit = Math.max(1, Math.min(2_000, Math.trunc(limit)));

    const reader = await conn.runAndReadAll(`
      WITH bucketed AS (
        SELECT
          (ts_event // ${bucketNs.toString()}::BIGINT) * ${bucketNs.toString()}::BIGINT AS bucket_ns,
          ts_event,
          sequence,
          price_fixed,
          size_fixed
        FROM read_parquet('${glob}', hive_partitioning = false)
        ${where}
      )
      SELECT
        bucket_ns,
        arg_min(price_fixed, {'ts': ts_event, 'seq': sequence}) AS open_fixed,
        MAX(price_fixed) AS high_fixed,
        MIN(price_fixed) AS low_fixed,
        arg_max(price_fixed, {'ts': ts_event, 'seq': sequence}) AS close_fixed,
        SUM(size_fixed) AS volume_fixed,
        COUNT(*)::BIGINT AS trade_count
      FROM bucketed
      GROUP BY bucket_ns
      ORDER BY bucket_ns DESC
      LIMIT ${safeLimit}
    `);

    const rows = reader.getRowObjects();
    // Return oldest -> newest for charting/time-series convenience
    rows.reverse();

    return rows.map((r) => {
      const bucket = toBigInt(r.bucket_ns);
      const openFixed = toBigInt(r.open_fixed);
      const highFixed = toBigInt(r.high_fixed);
      const lowFixed = toBigInt(r.low_fixed);
      const closeFixed = toBigInt(r.close_fixed);
      const volumeFixed = toBigInt(r.volume_fixed);

      return {
        bucketTsNs: bucket.toString(),
        bucketIso: new Date(Number(bucket / 1_000_000n)).toISOString(),
        openFixed: openFixed.toString(),
        highFixed: highFixed.toString(),
        lowFixed: lowFixed.toString(),
        closeFixed: closeFixed.toString(),
        volumeFixed: volumeFixed.toString(),
        open: formatFixedToDecimal(openFixed),
        high: formatFixedToDecimal(highFixed),
        low: formatFixedToDecimal(lowFixed),
        close: formatFixedToDecimal(closeFixed),
        volume: formatFixedToDecimal(volumeFixed),
        tradeCount: Number(toBigInt(r.trade_count)),
      };
    });
  }

  /**
   * Export a filtered historical slice into a temporary flat file (parquet | csv | jsonl)
   * and return its path + exact message count + byte size for metering.
   * Caller is responsible for deleting the temp file after streaming.
   */
  async exportSliceToTempFile(
    query: SliceQuery,
    format: ExportFormat,
  ): Promise<{ filePath: string; bytes: number; rowCount: number }> {
    const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'minibento-export-'));
    const filePath = path.join(tmpDir, `slice.${format}`);
    const files = await listParquetFiles(this.dataDir);

    if (files.length === 0) {
      if (format === 'jsonl') {
        await fs.writeFile(filePath, '');
        return { filePath, bytes: 0, rowCount: 0 };
      }
      if (format === 'csv') {
        const header =
          'ts_event,ts_recv,venue,symbol,raw_symbol,base_asset,quote_asset,trade_id,price_fixed,size_fixed,side,sequence\n';
        await fs.writeFile(filePath, header);
        return { filePath, bytes: Buffer.byteLength(header), rowCount: 0 };
      }
    }

    const conn = await this.ensureConnection();
    const where = buildWhereClause(query);
    const glob = toSqlPath(path.join(this.dataDir, '**', '*.parquet'));

    const selectSql = files.length === 0
      ? `SELECT
           0::BIGINT AS ts_event, 0::BIGINT AS ts_recv, ''::VARCHAR AS venue,
           ''::VARCHAR AS symbol, ''::VARCHAR AS raw_symbol, ''::VARCHAR AS base_asset,
           ''::VARCHAR AS quote_asset, ''::VARCHAR AS trade_id, 0::BIGINT AS price_fixed,
           0::BIGINT AS size_fixed, ''::VARCHAR AS side, 0::BIGINT AS sequence
         WHERE 1 = 0`
      : `SELECT
           ts_event, ts_recv, venue, symbol, raw_symbol,
           base_asset, quote_asset, trade_id,
           price_fixed, size_fixed, side, sequence
         FROM read_parquet('${glob}', hive_partitioning = false)
         ${where}
         ORDER BY ts_event ASC, sequence ASC`;

    if (format === 'parquet') {
      await conn.run(
        `COPY (${selectSql}) TO '${toSqlPath(filePath)}' (FORMAT PARQUET, COMPRESSION SNAPPY)`,
      );
      const countReader = await conn.runAndReadAll(
        `SELECT COUNT(*)::BIGINT AS c FROM read_parquet('${toSqlPath(filePath)}')`,
      );
      const rowCount = Number(toBigInt(countReader.getRowObjects()[0]?.c ?? 0n));
      const stat = await fs.stat(filePath);
      return { filePath, bytes: stat.size, rowCount };
    }

    if (format === 'csv') {
      await conn.run(
        `COPY (${selectSql}) TO '${toSqlPath(filePath)}' (HEADER, DELIMITER ',')`,
      );
      const countReader = await conn.runAndReadAll(
        files.length === 0
          ? `SELECT 0::BIGINT AS c`
          : `SELECT COUNT(*)::BIGINT AS c FROM read_parquet('${glob}', hive_partitioning = false) ${where}`,
      );
      const rowCount = Number(toBigInt(countReader.getRowObjects()[0]?.c ?? 0n));
      const stat = await fs.stat(filePath);
      return { filePath, bytes: stat.size, rowCount };
    }

    // JSONL: serialize BigInt fields losslessly via toWireTradeTick()
    const ticks = await this.queryTicks(query, 100_000, 0);
    const lines = ticks.map((t) => JSON.stringify(toWireTradeTick(t)));
    const payload = lines.length > 0 ? `${lines.join('\n')}\n` : '';
    await fs.writeFile(filePath, payload, 'utf8');
    return {
      filePath,
      bytes: Buffer.byteLength(payload, 'utf8'),
      rowCount: ticks.length,
    };
  }
}
