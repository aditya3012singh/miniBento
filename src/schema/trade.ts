import {
  FIXED_POINT_DECIMALS,
  FIXED_POINT_SCALE,
  formatFixedToDecimal,
} from './decimal.js';

export type Venue = 'COINBASE' | 'BINANCE';
export type Side = 'BUY' | 'SELL';

/**
 * Unified normalized market data record (DBN-inspired trade schema).
 *
 * Notice we preserve honest quote assets:
 *  - Coinbase BTC/USD  -> symbol: "BTC-USD",  quote_asset: "USD"
 *  - Binance BTC/USDT  -> symbol: "BTC-USDT", quote_asset: "USDT"
 * Silently aliasing USDT -> USD introduces basis/price distortion.
 */
export interface NormalizedTradeTick {
  /** Venue matching engine / event timestamp (UTC epoch nanoseconds). */
  ts_event: bigint;
  /** Monotonic-anchored ingest receive timestamp (UTC epoch nanoseconds). */
  ts_recv: bigint;
  /** Exchange identifier. */
  venue: Venue;
  /** Canonical instrument symbol (e.g. BTC-USD, BTC-USDT). */
  symbol: string;
  /** Raw exchange-native symbol (e.g. BTC-USD, BTCUSDT). */
  raw_symbol: string;
  /** Base asset (e.g. BTC). */
  base_asset: string;
  /** Quote asset (USD vs USDT kept distinct). */
  quote_asset: string;
  /** Exchange trade ID used for deduplication and audit. */
  trade_id: string;
  /** Price as fixed-point INT64 scaled by 1e9 (DBN convention). */
  price_fixed: bigint;
  /** Trade size as fixed-point INT64 scaled by 1e9 (DBN convention). */
  size_fixed: bigint;
  /** Aggressor / taker side. */
  side: Side;
  /** Engine-assigned monotonic sequence number across all ingested ticks. */
  sequence: bigint;
}

/**
 * JSON-safe wire representation for WebSocket & HTTP JSONL exports.
 * BigInts are serialized as decimal strings to avoid IEEE-754 loss and JSON.stringify errors.
 */
export interface WireTradeTick {
  ts_event: string;
  ts_recv: string;
  venue: Venue;
  symbol: string;
  raw_symbol: string;
  base_asset: string;
  quote_asset: string;
  trade_id: string;
  price_fixed: string;
  size_fixed: string;
  price: string;
  size: string;
  side: Side;
  sequence: string;
  /** Optional normalization+fanout latency in microseconds (live stream only). */
  ingest_to_emit_us?: number;
}

export function toWireTradeTick(
  tick: NormalizedTradeTick,
  ingestToEmitUs?: number,
): WireTradeTick {
  const wire: WireTradeTick = {
    ts_event: tick.ts_event.toString(),
    ts_recv: tick.ts_recv.toString(),
    venue: tick.venue,
    symbol: tick.symbol,
    raw_symbol: tick.raw_symbol,
    base_asset: tick.base_asset,
    quote_asset: tick.quote_asset,
    trade_id: tick.trade_id,
    price_fixed: tick.price_fixed.toString(),
    size_fixed: tick.size_fixed.toString(),
    price: formatFixedToDecimal(tick.price_fixed),
    size: formatFixedToDecimal(tick.size_fixed),
    side: tick.side,
    sequence: tick.sequence.toString(),
  };
  if (ingestToEmitUs !== undefined) {
    wire.ingest_to_emit_us = ingestToEmitUs;
  }
  return wire;
}

/**
 * Derive UTC YYYY-MM-DD partition key from nanosecond epoch timestamp.
 */
export function formatUtcDatePartition(epochNs: bigint): string {
  const ms = Number(epochNs / 1_000_000n);
  return new Date(ms).toISOString().slice(0, 10);
}

export const TICK_SCHEMA_INFO = {
  name: 'minibento.trades.v1',
  inspiredBy: 'Databento DBN trades schema',
  fixedPointDecimals: FIXED_POINT_DECIMALS,
  fixedPointScale: FIXED_POINT_SCALE.toString(),
  timestampUnit: 'unix_epoch_nanoseconds',
  parquetCompression: 'SNAPPY',
  partitioning: 'venue={VENUE}/symbol={SYMBOL}/date={YYYY-MM-DD}/part-*.parquet',
  fields: [
    { name: 'ts_event', type: 'INT64', description: 'Venue trade timestamp (epoch ns)' },
    { name: 'ts_recv', type: 'INT64', description: 'Ingest receive timestamp (epoch ns, monotonic-anchored)' },
    { name: 'venue', type: 'STRING', description: 'Source venue (COINBASE | BINANCE)' },
    { name: 'symbol', type: 'STRING', description: 'Canonical symbol (BTC-USD vs BTC-USDT kept distinct)' },
    { name: 'raw_symbol', type: 'STRING', description: 'Exchange-native symbol' },
    { name: 'base_asset', type: 'STRING', description: 'Base asset (e.g. BTC)' },
    { name: 'quote_asset', type: 'STRING', description: 'Quote asset (USD | USDT)' },
    { name: 'trade_id', type: 'STRING', description: 'Venue trade identifier (for dedup)' },
    { name: 'price_fixed', type: 'INT64', description: 'Price scaled by 1e9 (no floats)' },
    { name: 'size_fixed', type: 'INT64', description: 'Size scaled by 1e9 (no floats)' },
    { name: 'side', type: 'STRING', description: 'Taker/aggressor side (BUY | SELL)' },
    { name: 'sequence', type: 'INT64', description: 'Engine monotonic sequence number' },
  ],
} as const;
