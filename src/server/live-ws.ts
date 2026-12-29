import type { IncomingMessage } from 'node:http';
import WebSocket, { WebSocketServer } from 'ws';
import type { UsageMeter } from '../metering/tracker.js';
import type { LatencyTracker } from '../metrics/latency.js';
import {
  toWireTradeTick,
  type NormalizedTradeTick,
  type Venue,
} from '../schema/trade.js';

interface LiveClient {
  ws: WebSocket;
  apiKey: string;
  venueFilter: Set<Venue> | null;
  symbolFilter: string | null;
  baseFilter: string | null;
  messagesSent: number;
  bytesSent: number;
}

export interface LiveWsStats {
  connectedClients: number;
  totalBroadcasts: number;
  slowConsumersDropped: number;
}

const VALID_VENUES = new Set<Venue>(['COINBASE', 'BINANCE']);

function parseClientFilters(reqUrl: string): {
  apiKey: string;
  venueFilter: Set<Venue> | null;
  symbolFilter: string | null;
  baseFilter: string | null;
} {
  const url = new URL(reqUrl, 'http://localhost');
  const apiKey = url.searchParams.get('apiKey')?.trim() || 'demo';

  const venueParam = url.searchParams.get('venue')?.trim();
  let venueFilter: Set<Venue> | null = null;
  if (venueParam && venueParam.toUpperCase() !== 'ALL') {
    const parsed = new Set<Venue>();
    for (const part of venueParam.split(',')) {
      const v = part.trim().toUpperCase() as Venue;
      if (VALID_VENUES.has(v)) parsed.add(v);
    }
    if (parsed.size > 0) venueFilter = parsed;
  }

  const symbolParam = url.searchParams.get('symbol')?.trim().toUpperCase();
  const baseParam = url.searchParams.get('base')?.trim().toUpperCase();

  return {
    apiKey,
    venueFilter,
    symbolFilter: symbolParam && symbolParam !== 'ALL' ? symbolParam : null,
    baseFilter: baseParam && baseParam !== 'ALL' ? baseParam : null,
  };
}

function matchesFilter(client: LiveClient, tick: NormalizedTradeTick): boolean {
  if (client.venueFilter && !client.venueFilter.has(tick.venue)) return false;
  if (client.symbolFilter && tick.symbol !== client.symbolFilter) return false;
  if (client.baseFilter && tick.base_asset !== client.baseFilter) return false;
  return true;
}

/**
 * Fan-out hub for unified live normalized ticks with:
 *  - Per-client venue / symbol / base filtering
 *  - Bounded backpressure guard (disconnects slow consumers before OOM)
 *  - Byte- and message-level usage metering
 *  - Recent ring buffer so newly connected UIs see immediate activity
 */
export class LiveWsHub {
  readonly wss: WebSocketServer;
  private readonly clients = new Set<LiveClient>();
  private readonly recentTicks: string[] = [];
  private readonly recentMax = 50;
  private totalBroadcasts = 0;
  private slowConsumersDropped = 0;

  constructor(
    private readonly meter: UsageMeter,
    private readonly emitLatency: LatencyTracker,
    private readonly maxBufferedBytes: number,
    private readonly allowedApiKeys: Set<string>,
  ) {
    this.wss = new WebSocketServer({ noServer: true });
    this.wss.on('connection', (ws, req) => this.handleConnection(ws, req));
  }

  private handleConnection(ws: WebSocket, req: IncomingMessage): void {
    const filters = parseClientFilters(req.url ?? '/ws/live');
    if (
      this.allowedApiKeys.size > 0 &&
      !this.allowedApiKeys.has(filters.apiKey)
    ) {
      ws.close(1008, 'Invalid API key');
      return;
    }

    const client: LiveClient = {
      ws,
      ...filters,
      messagesSent: 0,
      bytesSent: 0,
    };

    this.clients.add(client);

    // Send hello envelope describing active subscription
    const hello = JSON.stringify({
      type: 'connected',
      mode: 'live',
      filters: {
        venue: client.venueFilter ? Array.from(client.venueFilter) : 'ALL',
        symbol: client.symbolFilter ?? 'ALL',
        base: client.baseFilter ?? 'ALL',
      },
      apiKey: client.apiKey,
    });
    ws.send(hello);
    this.meter.record(client.apiKey, 'live_ws', Buffer.byteLength(hello), 1, true);

    ws.on('message', (data) => {
      // Allow clients to send lightweight ping or dynamic filter updates
      try {
        const msg = JSON.parse(data.toString('utf8')) as {
          type?: string;
          venue?: string;
          symbol?: string;
          base?: string;
        };
        if (msg.type === 'ping') {
          ws.send(JSON.stringify({ type: 'pong', ts: Date.now() }));
        } else if (msg.type === 'subscribe') {
          if (msg.venue !== undefined) {
            if (!msg.venue || msg.venue.toUpperCase() === 'ALL') {
              client.venueFilter = null;
            } else {
              const next = new Set<Venue>();
              for (const part of msg.venue.split(',')) {
                const v = part.trim().toUpperCase() as Venue;
                if (VALID_VENUES.has(v)) next.add(v);
              }
              client.venueFilter = next.size > 0 ? next : null;
            }
          }
          if (msg.symbol !== undefined) {
            const sym = msg.symbol.trim().toUpperCase();
            client.symbolFilter = sym && sym !== 'ALL' ? sym : null;
          }
          if (msg.base !== undefined) {
            const base = msg.base.trim().toUpperCase();
            client.baseFilter = base && base !== 'ALL' ? base : null;
          }
          ws.send(
            JSON.stringify({
              type: 'subscribed',
              filters: {
                venue: client.venueFilter ? Array.from(client.venueFilter) : 'ALL',
                symbol: client.symbolFilter ?? 'ALL',
                base: client.baseFilter ?? 'ALL',
              },
            }),
          );
        }
      } catch {
        // Ignore malformed client control frames
      }
    });

    ws.on('close', () => {
      this.clients.delete(client);
    });

    ws.on('error', () => {
      this.clients.delete(client);
    });
  }

  broadcast(tick: NormalizedTradeTick, hrStartNs: bigint): void {
    const ingestToEmitNs = process.hrtime.bigint() - hrStartNs;
    const ingestToEmitUs =
      Math.round(Number(ingestToEmitNs) / 10) / 100; // 2 decimal places in us

    const wire = toWireTradeTick(tick, ingestToEmitUs);
    const payload = JSON.stringify({ type: 'trade', data: wire });
    const byteLen = Buffer.byteLength(payload, 'utf8');

    // Keep recent ticks for diagnostics
    this.recentTicks.push(payload);
    if (this.recentTicks.length > this.recentMax) {
      this.recentTicks.shift();
    }

    if (this.clients.size > 0) {
      for (const client of this.clients) {
        if (client.ws.readyState !== WebSocket.OPEN) {
          this.clients.delete(client);
          continue;
        }
        if (!matchesFilter(client, tick)) continue;

        // Backpressure protection: disconnect slow consumers instead of buffering endlessly
        if (client.ws.bufferedAmount > this.maxBufferedBytes) {
          this.slowConsumersDropped++;
          try {
            client.ws.send(
              JSON.stringify({
                type: 'error',
                code: 'SLOW_CONSUMER',
                message: `Client exceeded max bufferedAmount (${this.maxBufferedBytes} bytes); disconnecting to prevent server backpressure.`,
              }),
            );
            client.ws.close(1013, 'Slow consumer');
          } catch {
            // Force close below
          }
          client.ws.terminate();
          this.clients.delete(client);
          continue;
        }

        client.ws.send(payload);
        client.messagesSent++;
        client.bytesSent += byteLen;
        this.totalBroadcasts++;
        this.meter.record(client.apiKey, 'live_ws', byteLen, 1, false);
      }
    }

    this.emitLatency.recordNs(process.hrtime.bigint() - hrStartNs);
  }

  getStats(): LiveWsStats {
    return {
      connectedClients: this.clients.size,
      totalBroadcasts: this.totalBroadcasts,
      slowConsumersDropped: this.slowConsumersDropped,
    };
  }

  close(): void {
    for (const client of this.clients) {
      try {
        client.ws.close(1001, 'Server shutting down');
      } catch {
        // Ignore
      }
    }
    this.clients.clear();
    this.wss.close();
  }
}
