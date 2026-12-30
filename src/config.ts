import path from 'node:path';
import type { Venue } from './schema/trade.js';

export interface AppConfig {
  port: number;
  host: string;
  venues: Venue[];
  coinbaseWsUrl: string;
  binanceWsUrl: string;
  dataDir: string;
  flushMaxRows: number;
  flushIntervalMs: number;
  maxDiskMb: number;
  retentionHours: number;
  duckdbMemoryLimit: string;
  pricePerGbUsd: number;
  wsMaxBufferedBytes: number;
  apiKeys: Set<string>;
}

const VALID_VENUES = new Set<Venue>(['COINBASE', 'BINANCE']);

function parsePositiveInt(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed) || parsed <= 0) return fallback;
  return parsed;
}

function parseNonNegativeInt(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed) || parsed < 0) return fallback;
  return parsed;
}

function parseNonNegativeFloat(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const parsed = Number.parseFloat(raw);
  if (!Number.isFinite(parsed) || parsed < 0) return fallback;
  return parsed;
}

function parseVenues(raw: string | undefined): Venue[] {
  if (!raw) return ['COINBASE', 'BINANCE'];
  const venues: Venue[] = [];
  for (const part of raw.split(',')) {
    const normalized = part.trim().toUpperCase() as Venue;
    if (VALID_VENUES.has(normalized) && !venues.includes(normalized)) {
      venues.push(normalized);
    }
  }
  return venues.length > 0 ? venues : ['COINBASE', 'BINANCE'];
}

function parseApiKeys(raw: string | undefined): Set<string> {
  const keys = new Set<string>();
  if (!raw) return keys;
  for (const part of raw.split(',')) {
    const trimmed = part.trim();
    if (trimmed.length > 0) keys.add(trimmed);
  }
  return keys;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): AppConfig {
  return {
    port: parsePositiveInt(env.PORT, 3000),
    host: env.HOST?.trim() || '0.0.0.0',
    venues: parseVenues(env.VENUES),
    coinbaseWsUrl:
      env.COINBASE_WS_URL?.trim() || 'wss://advanced-trade-ws.coinbase.com',
    binanceWsUrl:
      env.BINANCE_WS_URL?.trim() ||
      'wss://data-stream.binance.vision/ws/btcusdt@trade',
    dataDir: path.resolve(env.DATA_DIR?.trim() || './data'),
    flushMaxRows: parsePositiveInt(env.FLUSH_MAX_ROWS, 5_000),
    flushIntervalMs: parsePositiveInt(env.FLUSH_INTERVAL_MS, 30_000),
    maxDiskMb: parseNonNegativeInt(env.MAX_DISK_MB, 512),
    retentionHours: parseNonNegativeInt(env.RETENTION_HOURS, 168),
    duckdbMemoryLimit: env.DUCKDB_MEMORY_LIMIT?.trim() || '128MB',
    pricePerGbUsd: parseNonNegativeFloat(env.PRICE_PER_GB_USD, 2.5),
    wsMaxBufferedBytes: parsePositiveInt(
      env.WS_MAX_BUFFERED_BYTES,
      1_048_576,
    ),
    apiKeys: parseApiKeys(env.MINIBENTO_API_KEYS),
  };
}
