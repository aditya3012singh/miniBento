import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { monitorEventLoopDelay } from 'node:perf_hooks';
import Fastify, { type FastifyInstance } from 'fastify';
import fastifyStatic from '@fastify/static';
import type { AppConfig } from '../config.js';
import type { BaseWsAdapter } from '../ingestion/adapter.js';
import type { UsageMeter } from '../metering/tracker.js';
import type { BasisTracker } from '../metrics/basis.js';
import type { LatencyTracker, ThroughputCounter } from '../metrics/latency.js';
import { parseIsoToEpochNs } from '../schema/decimal.js';
import { TICK_SCHEMA_INFO, type Venue } from '../schema/trade.js';
import type { TickBatchBuffer } from '../storage/buffer.js';
import type {
  CandleInterval,
  DuckDbQueryEngine,
  ExportFormat,
  SliceQuery,
} from '../storage/duckdb.js';
import type { ParquetWriterWorker } from '../storage/parquet-pool.js';
import { LiveWsHub } from './live-ws.js';
import { ReplayWsServer } from './replay-ws.js';

const VALID_VENUES = new Set<Venue>(['COINBASE', 'BINANCE']);
const VALID_FORMATS = new Set<ExportFormat>(['parquet', 'csv', 'jsonl']);
const VALID_INTERVALS = new Set<CandleInterval>([
  '1s',
  '5s',
  '15s',
  '1m',
  '5m',
  '15m',
  '1h',
]);

/**
 * Parse flexible time bounds from HTTP/WS query parameters:
 *  - nanosecond epoch string (>= 16 digits)
 *  - millisecond epoch string (13 digits)
 *  - ISO-8601 string or HTML datetime-local ("YYYY-MM-DDTHH:mm") treated as UTC
 */
export function parseTimeParam(raw: string | null | undefined): bigint | undefined {
  if (!raw) return undefined;
  const trimmed = raw.trim();
  if (trimmed.length === 0) return undefined;

  if (/^\d+$/.test(trimmed)) {
    const val = BigInt(trimmed);
    if (trimmed.length >= 16) return val; // nanoseconds
    if (trimmed.length >= 12) return val * 1_000_000n; // milliseconds
    return val * 1_000_000_000n; // seconds
  }

  let normalized = trimmed;
  // Convert HTML datetime-local (e.g. "2026-12-29T09:30") to UTC RFC3339
  if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(normalized)) {
    normalized = `${normalized}:00Z`;
  } else if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?$/.test(normalized)) {
    normalized = `${normalized}Z`;
  }

  return parseIsoToEpochNs(normalized);
}

function parseSliceQuery(params: Record<string, string | undefined>): SliceQuery {
  const query: SliceQuery = {};
  const venue = params.venue?.trim().toUpperCase();
  if (venue && venue !== 'ALL') {
    if (!VALID_VENUES.has(venue as Venue)) {
      throw new Error(`Invalid venue "${params.venue}". Expected COINBASE or BINANCE.`);
    }
    query.venue = venue as Venue;
  }

  const symbol = params.symbol?.trim().toUpperCase();
  if (symbol && symbol !== 'ALL') {
    query.symbol = symbol;
  }

  const base = params.base?.trim().toUpperCase();
  if (base && base !== 'ALL') {
    query.baseAsset = base;
  }

  const startNs = parseTimeParam(params.start);
  const endNs = parseTimeParam(params.end);
  if (startNs !== undefined) query.startNs = startNs;
  if (endNs !== undefined) query.endNs = endNs;

  if (startNs !== undefined && endNs !== undefined && startNs > endNs) {
    throw new Error('start timestamp must be <= end timestamp');
  }

  return query;
}

export interface ServerDeps {
  config: AppConfig;
  adapters: BaseWsAdapter[];
  buffer: TickBatchBuffer;
  queryEngine: DuckDbQueryEngine;
  meter: UsageMeter;
  normalizeLatency: LatencyTracker;
  emitLatency: LatencyTracker;
  throughput: ThroughputCounter;
  basis: BasisTracker;
  parquetWorker: ParquetWriterWorker;
  liveHub: LiveWsHub;
  replayServer: ReplayWsServer;
}

export async function createServer(deps: ServerDeps): Promise<FastifyInstance> {
  const app = Fastify({ logger: false });
  const loopDelay = monitorEventLoopDelay({ resolution: 10 });
  loopDelay.enable();

  const startedAtMs = Date.now();
  const currentDir = path.dirname(fileURLToPath(import.meta.url));
  const publicDir = path.resolve(currentDir, '..', '..', 'public');

  await app.register(fastifyStatic, {
    root: publicDir,
    prefix: '/',
  });

  function resolveApiKey(
    headerKey: string | string[] | undefined,
    queryKey: string | undefined,
  ): string {
    const rawHeader = Array.isArray(headerKey) ? headerKey[0] : headerKey;
    return rawHeader?.trim() || queryKey?.trim() || 'demo';
  }

  function isAuthorized(apiKey: string): boolean {
    return deps.config.apiKeys.size === 0 || deps.config.apiKeys.has(apiKey);
  }

  app.get('/health', async () => {
    const venues = deps.adapters.map((a) => a.getHealth());
    const anyConnected = venues.some((v) => v.connected);
    return {
      status: anyConnected ? 'ok' : 'degraded',
      uptimeSec: Math.round((Date.now() - startedAtMs) / 1000),
      venues: venues.map((v) => ({
        venue: v.venue,
        connected: v.connected,
        ticksEmitted: v.ticksEmitted,
        lastError: v.lastError,
      })),
    };
  });

  app.get('/metrics', async () => {
    const mem = process.memoryUsage();
    const storage = await deps.queryEngine.getStorageSummary();
    return {
      uptimeSec: Math.round((Date.now() - startedAtMs) / 1000),
      runtime: {
        node: process.version,
        rssMb: Math.round((mem.rss / 1024 / 1024) * 100) / 100,
        heapUsedMb: Math.round((mem.heapUsed / 1024 / 1024) * 100) / 100,
        eventLoopLagMs: {
          p50: Math.round((loopDelay.percentile(50) / 1e6) * 100) / 100,
          p95: Math.round((loopDelay.percentile(95) / 1e6) * 100) / 100,
          p99: Math.round((loopDelay.percentile(99) / 1e6) * 100) / 100,
          max: Math.round((loopDelay.max / 1e6) * 100) / 100,
        },
      },
      throughput: {
        totalTicks: deps.throughput.getTotal(),
        currentTicksPerSec: deps.throughput.getCurrentRatePerSec(),
        avgTicksPerSec: deps.throughput.getAverageRatePerSec(),
      },
      latency: {
        normalize: deps.normalizeLatency.snapshot(),
        recvToEmit: deps.emitLatency.snapshot(),
      },
      venues: deps.adapters.map((a) => a.getHealth()),
      basis: deps.basis.snapshot(),
      liveWs: deps.liveHub.getStats(),
      buffer: deps.buffer.getStats(),
      parquetWorker: deps.parquetWorker.getStats(),
      storage,
      usage: deps.meter.getSummary(),
    };
  });

  app.get('/v1/schema', async () => TICK_SCHEMA_INFO);

  app.get('/v1/storage', async () => deps.queryEngine.getStorageSummary());

  app.get<{ Querystring: { apiKey?: string } }>('/v1/usage', async (req) => {
    const key = req.query.apiKey?.trim() || undefined;
    return deps.meter.getSummary(key);
  });

  app.post('/v1/flush', async () => {
    const files = await deps.buffer.flush();
    return {
      flushedFiles: files.length,
      flushedRows: files.reduce((acc, f) => acc + f.rowCount, 0),
      files,
      buffer: deps.buffer.getStats(),
    };
  });

  app.get<{
    Querystring: {
      venue?: string;
      symbol?: string;
      base?: string;
      interval?: string;
      start?: string;
      end?: string;
      limit?: string;
      apiKey?: string;
    };
  }>('/v1/candles', async (req, reply) => {
    const apiKey = resolveApiKey(req.headers['x-api-key'], req.query.apiKey);
    if (!isAuthorized(apiKey)) {
      return reply.code(401).send({ error: 'Invalid API key' });
    }

    const intervalRaw = (req.query.interval?.trim().toLowerCase() ||
      '1m') as CandleInterval;
    if (!VALID_INTERVALS.has(intervalRaw)) {
      return reply.code(400).send({
        error: 'Invalid interval. Expected 1s, 5s, 15s, 1m, 5m, 15m, or 1h.',
      });
    }

    const limitParsed = Number.parseInt(req.query.limit || '200', 10);
    const limit = Number.isFinite(limitParsed)
      ? Math.max(1, Math.min(2_000, limitParsed))
      : 200;

    let query: SliceQuery;
    try {
      query = parseSliceQuery(req.query);
    } catch (err) {
      return reply.code(400).send({
        error: err instanceof Error ? err.message : String(err),
      });
    }

    const startedHr = process.hrtime.bigint();
    const candles = await deps.queryEngine.queryCandles(
      query,
      intervalRaw,
      limit,
    );
    const queryMs =
      Math.round(Number(process.hrtime.bigint() - startedHr) / 10_000) / 100;

    const payload = {
      interval: intervalRaw,
      query: req.query,
      queryMs,
      count: candles.length,
      candles,
    };
    const byteLen = Buffer.byteLength(JSON.stringify(payload), 'utf8');
    deps.meter.record(apiKey, 'candles_json', byteLen, candles.length, true);
    reply.header('X-Minibento-Bytes', String(byteLen));
    reply.header('X-Minibento-Rows', String(candles.length));
    reply.header('X-Minibento-Query-Ms', String(queryMs));
    return payload;
  });

  app.get<{
    Querystring: {
      venue?: string;
      symbol?: string;
      base?: string;
      start?: string;
      end?: string;
    };
  }>('/v1/estimate', async (req, reply) => {
    try {
      const query = parseSliceQuery(req.query);
      const estimate = await deps.queryEngine.estimateSlice(query);
      return {
        query: req.query,
        pendingBufferRows: deps.buffer.getStats().pendingRows,
        ...estimate,
      };
    } catch (err) {
      return reply.code(400).send({
        error: err instanceof Error ? err.message : String(err),
      });
    }
  });

  app.get<{
    Querystring: {
      format?: string;
      venue?: string;
      symbol?: string;
      base?: string;
      start?: string;
      end?: string;
      apiKey?: string;
    };
  }>('/v1/export', async (req, reply) => {
    const apiKey = resolveApiKey(req.headers['x-api-key'], req.query.apiKey);
    if (!isAuthorized(apiKey)) {
      return reply.code(401).send({ error: 'Invalid API key' });
    }

    const formatRaw = (req.query.format?.trim().toLowerCase() ||
      'parquet') as ExportFormat;
    if (!VALID_FORMATS.has(formatRaw)) {
      return reply
        .code(400)
        .send({ error: 'Invalid format. Expected parquet, csv, or jsonl.' });
    }

    let query: SliceQuery;
    try {
      query = parseSliceQuery(req.query);
    } catch (err) {
      return reply.code(400).send({
        error: err instanceof Error ? err.message : String(err),
      });
    }

    const exported = await deps.queryEngine.exportSliceToTempFile(
      query,
      formatRaw,
    );
    const channel =
      formatRaw === 'parquet'
        ? 'export_parquet'
        : formatRaw === 'csv'
          ? 'export_csv'
          : 'export_jsonl';
    deps.meter.record(apiKey, channel, exported.bytes, exported.rowCount, true);
    const costUsd = deps.meter.computeCostUsd(exported.bytes);

    const contentType =
      formatRaw === 'parquet'
        ? 'application/octet-stream'
        : formatRaw === 'csv'
          ? 'text/csv; charset=utf-8'
          : 'application/x-ndjson; charset=utf-8';

    const fileName = `minibento-${query.symbol ?? query.baseAsset ?? 'all'}-${Date.now()}.${formatRaw}`;

    reply.header('Content-Type', contentType);
    reply.header('Content-Disposition', `attachment; filename="${fileName}"`);
    reply.header('Content-Length', exported.bytes);
    reply.header('X-Minibento-Bytes', String(exported.bytes));
    reply.header('X-Minibento-Rows', String(exported.rowCount));
    reply.header('X-Minibento-Cost-Usd', costUsd.toFixed(8));
    reply.header('X-Minibento-Api-Key', apiKey);

    const stream = fs.createReadStream(exported.filePath);
    const cleanup = () => {
      void fsp.rm(path.dirname(exported.filePath), {
        recursive: true,
        force: true,
      });
    };
    stream.once('close', cleanup);
    stream.once('error', cleanup);

    return reply.send(stream);
  });

  // Route WebSocket upgrades on the same HTTP server port
  app.server.on('upgrade', (req, socket, head) => {
    const pathname = new URL(req.url ?? '/', 'http://localhost').pathname;
    if (pathname === '/ws/live') {
      deps.liveHub.wss.handleUpgrade(req, socket, head, (ws) => {
        deps.liveHub.wss.emit('connection', ws, req);
      });
    } else if (pathname === '/ws/replay') {
      deps.replayServer.wss.handleUpgrade(req, socket, head, (ws) => {
        deps.replayServer.wss.emit('connection', ws, req);
      });
    } else {
      socket.destroy();
    }
  });

  app.addHook('onClose', () => {
    loopDelay.disable();
  });

  return app;
}
