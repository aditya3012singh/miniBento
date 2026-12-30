import WebSocket from 'ws';
import type { MonotonicClock } from '../schema/decimal.js';
import type { NormalizedTradeTick, Venue } from '../schema/trade.js';
import { TradeDeduplicator } from './dedup.js';

export interface VenueHealth {
  venue: Venue;
  wsUrl: string;
  connected: boolean;
  reconnectCount: number;
  messagesReceived: number;
  ticksEmitted: number;
  duplicatesDropped: number;
  outOfOrderCount: number;
  parseErrors: number;
  snapshotsSkipped: number;
  lastMessageAt: string | null;
  lastEventTs: string | null;
  lastHttpStatus: number | null;
  lastError: string | null;
}

export interface ParsedBatch {
  ticks: NormalizedTradeTick[];
  snapshotsSkipped: number;
}

export interface TickContext {
  tsRecvNs: bigint;
  hrStartNs: bigint;
  venue: Venue;
  nextSequence: () => bigint;
}

export interface TickHandler {
  onTick(
    tick: NormalizedTradeTick,
    hrStartNs: bigint,
    normalizeNs: bigint,
  ): void;
}

export interface BaseWsAdapterOptions {
  venue: Venue;
  wsUrl: string;
  clock: MonotonicClock;
  handler: TickHandler;
  nextSequence: () => bigint;
  dedupCapacity?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  staleTimeoutMs?: number;
}

/**
 * Shared resilient WebSocket ingestion base class:
 *  - Exponential backoff with full jitter on disconnect
 *  - Ping/pong heartbeat & stale stream detection
 *  - Bounded trade_id deduplication
 *  - Out-of-order ts_event tracking
 *  - Explicit HTTP error capture (e.g., Binance 451 geo-block)
 */
export abstract class BaseWsAdapter {
  protected readonly venue: Venue;
  protected readonly wsUrl: string;
  protected readonly clock: MonotonicClock;
  protected readonly handler: TickHandler;
  protected readonly nextSequence: () => bigint;

  private readonly dedup: TradeDeduplicator;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly staleTimeoutMs: number;

  private ws: WebSocket | null = null;
  private stopped = false;
  private attempt = 0;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private watchdogTimer: NodeJS.Timeout | null = null;
  private lastActivityMs = 0;
  private lastEventTsNs: bigint | null = null;

  private readonly stats = {
    connected: false,
    reconnectCount: 0,
    messagesReceived: 0,
    ticksEmitted: 0,
    duplicatesDropped: 0,
    outOfOrderCount: 0,
    parseErrors: 0,
    snapshotsSkipped: 0,
    lastMessageAt: null as string | null,
    lastHttpStatus: null as number | null,
    lastError: null as string | null,
  };

  constructor(options: BaseWsAdapterOptions) {
    this.venue = options.venue;
    this.wsUrl = options.wsUrl;
    this.clock = options.clock;
    this.handler = options.handler;
    this.nextSequence = options.nextSequence;
    this.dedup = new TradeDeduplicator(options.dedupCapacity ?? 50_000);
    this.baseBackoffMs = options.baseBackoffMs ?? 500;
    this.maxBackoffMs = options.maxBackoffMs ?? 30_000;
    this.staleTimeoutMs = options.staleTimeoutMs ?? 45_000;
  }

  /** Subclasses send subscribe payloads (if required by the exchange) on open. */
  protected abstract onOpen(ws: WebSocket): void;

  /** Subclasses translate a raw exchange message string into normalized ticks. */
  protected abstract parseMessage(raw: string, ctx: TickContext): ParsedBatch;

  start(): void {
    this.stopped = false;
    this.connect();
  }

  stop(): void {
    this.stopped = true;
    this.clearTimers();
    if (this.ws) {
      this.ws.removeAllListeners();
      try {
        this.ws.terminate();
      } catch {
        // Ignore teardown errors
      }
      this.ws = null;
    }
    this.stats.connected = false;
  }

  getHealth(): VenueHealth {
    return {
      venue: this.venue,
      wsUrl: this.wsUrl,
      connected: this.stats.connected,
      reconnectCount: this.stats.reconnectCount,
      messagesReceived: this.stats.messagesReceived,
      ticksEmitted: this.stats.ticksEmitted,
      duplicatesDropped: this.stats.duplicatesDropped,
      outOfOrderCount: this.stats.outOfOrderCount,
      parseErrors: this.stats.parseErrors,
      snapshotsSkipped: this.stats.snapshotsSkipped,
      lastMessageAt: this.stats.lastMessageAt,
      lastEventTs: this.lastEventTsNs !== null ? this.lastEventTsNs.toString() : null,
      lastHttpStatus: this.stats.lastHttpStatus,
      lastError: this.stats.lastError,
    };
  }

  private connect(): void {
    if (this.stopped) return;

    const ws = new WebSocket(this.wsUrl, {
      handshakeTimeout: 10_000,
    });
    this.ws = ws;

    ws.on('open', () => {
      this.attempt = 0;
      this.stats.connected = true;
      this.stats.lastError = null;
      this.stats.lastHttpStatus = 101;
      this.lastActivityMs = Date.now();
      this.startWatchdog(ws);
      this.onOpen(ws);
    });

    ws.on('message', (data: WebSocket.RawData) => {
      const hrStartNs = this.clock.nowHrNs();
      const tsRecvNs = this.clock.nowEpochNs();
      this.lastActivityMs = Date.now();
      this.stats.messagesReceived++;
      this.stats.lastMessageAt = new Date().toISOString();

      const raw = typeof data === 'string' ? data : Buffer.isBuffer(data) ? data.toString('utf8') : Buffer.concat(Array.isArray(data) ? data : [new Uint8Array(data)]).toString('utf8');

      try {
        const result = this.parseMessage(raw, {
          tsRecvNs,
          hrStartNs,
          venue: this.venue,
          nextSequence: this.nextSequence,
        });
        const parseDoneHr = this.clock.nowHrNs();
        const perTickNormNs =
          result.ticks.length > 0
            ? (parseDoneHr - hrStartNs) / BigInt(result.ticks.length)
            : 0n;

        this.stats.snapshotsSkipped += result.snapshotsSkipped;

        for (const tick of result.ticks) {
          const dedupKey = `${tick.venue}:${tick.trade_id}`;
          if (!this.dedup.markIfNew(dedupKey)) {
            this.stats.duplicatesDropped++;
            continue;
          }

          if (this.lastEventTsNs !== null && tick.ts_event < this.lastEventTsNs) {
            this.stats.outOfOrderCount++;
          } else {
            this.lastEventTsNs = tick.ts_event;
          }

          this.stats.ticksEmitted++;
          // Pass true per-tick normalize time separately from per-tick emit time
          // so earlier ticks' ws.send() calls in a batched frame never inflate normalize latency.
          this.handler.onTick(tick, this.clock.nowHrNs(), perTickNormNs);
        }
      } catch (err) {
        this.stats.parseErrors++;
        this.stats.lastError = err instanceof Error ? err.message : String(err);
      }
    });

    ws.on('pong', () => {
      this.lastActivityMs = Date.now();
    });

    ws.on('unexpected-response', (_req, res) => {
      this.stats.lastHttpStatus = res.statusCode ?? null;
      this.stats.lastError = `Unexpected HTTP status ${res.statusCode ?? 'unknown'} (${res.statusMessage ?? ''})`;
      this.stats.connected = false;
      this.clearWatchdog();
      res.resume();
      ws.terminate();
      this.scheduleReconnect();
    });

    ws.on('error', (err) => {
      this.stats.lastError = err.message;
    });

    ws.on('close', (code, reason) => {
      this.stats.connected = false;
      this.clearWatchdog();
      if (this.ws === ws) {
        this.ws = null;
      }
      if (!this.stopped) {
        const msg = reason.toString('utf8');
        if (!this.stats.lastError) {
          this.stats.lastError = `Closed (code=${code}${msg ? `, reason=${msg}` : ''})`;
        }
        this.scheduleReconnect();
      }
    });
  }

  private startWatchdog(ws: WebSocket): void {
    this.clearWatchdog();
    this.watchdogTimer = setInterval(() => {
      if (ws.readyState !== WebSocket.OPEN) return;
      const idleMs = Date.now() - this.lastActivityMs;
      if (idleMs > this.staleTimeoutMs) {
        this.stats.lastError = `Stream stale for ${idleMs}ms; reconnecting`;
        ws.terminate();
        return;
      }
      try {
        ws.ping();
      } catch {
        // Ignore ping errors; close handler will reconnect
      }
    }, Math.max(5_000, Math.floor(this.staleTimeoutMs / 3)));
    this.watchdogTimer.unref();
  }

  private scheduleReconnect(): void {
    if (this.stopped || this.reconnectTimer) return;
    this.stats.reconnectCount++;
    const expDelay = Math.min(
      this.maxBackoffMs,
      this.baseBackoffMs * 2 ** this.attempt,
    );
    this.attempt = Math.min(this.attempt + 1, 10);
    // Jittered delay (50%–100% of exponential cap) prevents thundering herd
    const jitteredMs = Math.floor(expDelay * (0.5 + Math.random() * 0.5));

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, jitteredMs);
    this.reconnectTimer.unref();
  }

  private clearWatchdog(): void {
    if (this.watchdogTimer) {
      clearInterval(this.watchdogTimer);
      this.watchdogTimer = null;
    }
  }

  private clearTimers(): void {
    this.clearWatchdog();
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }
}
