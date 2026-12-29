import type { IncomingMessage } from 'node:http';
import WebSocket, { WebSocketServer } from 'ws';
import type { UsageMeter } from '../metering/tracker.js';
import type { DuckDbQueryEngine, SliceQuery } from '../storage/duckdb.js';
import { toWireTradeTick, type Venue } from '../schema/trade.js';
import { parseTimeParam } from './app.js';

const VALID_VENUES = new Set<Venue>(['COINBASE', 'BINANCE']);
const MAX_GAP_SLEEP_MS = 2_000;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class ReplayWsServer {
  readonly wss: WebSocketServer;

  constructor(
    private readonly queryEngine: DuckDbQueryEngine,
    private readonly meter: UsageMeter,
    private readonly allowedApiKeys: Set<string>,
  ) {
    this.wss = new WebSocketServer({ noServer: true });
    this.wss.on('connection', (ws, req) => {
      void this.handleConnection(ws, req);
    });
  }

  private async handleConnection(
    ws: WebSocket,
    req: IncomingMessage,
  ): Promise<void> {
    const url = new URL(req.url ?? '/ws/replay', 'http://localhost');
    const apiKey = url.searchParams.get('apiKey')?.trim() || 'demo';
    if (this.allowedApiKeys.size > 0 && !this.allowedApiKeys.has(apiKey)) {
      ws.close(1008, 'Invalid API key');
      return;
    }

    let cancelled = false;
    ws.on('close', () => {
      cancelled = true;
    });
    ws.on('error', () => {
      cancelled = true;
    });

    try {
      const venueRaw = url.searchParams.get('venue')?.trim().toUpperCase();
      const symbolRaw = url.searchParams.get('symbol')?.trim().toUpperCase();
      const baseRaw = url.searchParams.get('base')?.trim().toUpperCase();
      const speedRaw = url.searchParams.get('speed')?.trim().toLowerCase() || '10';
      const limitRaw = Number.parseInt(url.searchParams.get('limit') || '5000', 10);

      const query: SliceQuery = {};
      if (venueRaw && venueRaw !== 'ALL' && VALID_VENUES.has(venueRaw as Venue)) {
        query.venue = venueRaw as Venue;
      }
      if (symbolRaw && symbolRaw !== 'ALL') {
        query.symbol = symbolRaw;
      }
      if (baseRaw && baseRaw !== 'ALL') {
        query.baseAsset = baseRaw;
      }
      const startNs = parseTimeParam(url.searchParams.get('start'));
      const endNs = parseTimeParam(url.searchParams.get('end'));
      if (startNs !== undefined) query.startNs = startNs;
      if (endNs !== undefined) query.endNs = endNs;

      const isMaxSpeed = speedRaw === 'max';
      const speedNum = isMaxSpeed
        ? Infinity
        : Math.max(1, Math.min(1000, Number.parseFloat(speedRaw) || 10));
      const limit = Number.isFinite(limitRaw)
        ? Math.max(1, Math.min(50_000, limitRaw))
        : 5_000;

      const ticks = await this.queryEngine.queryTicks(query, limit, 0);
      if (cancelled || ws.readyState !== WebSocket.OPEN) return;

      const startMsg = JSON.stringify({
        type: 'replay_start',
        mode: 'replay',
        speed: isMaxSpeed ? 'max' : speedNum,
        totalRows: ticks.length,
        apiKey,
      });
      ws.send(startMsg);
      this.meter.record(apiKey, 'replay_ws', Buffer.byteLength(startMsg), 1, true);

      let prevEventNs: bigint | null = null;
      let sentRows = 0;
      let sentBytes = 0;

      for (const tick of ticks) {
        if (cancelled || ws.readyState !== WebSocket.OPEN) break;

        if (!isMaxSpeed && prevEventNs !== null && tick.ts_event > prevEventNs) {
          const deltaMs = Number(tick.ts_event - prevEventNs) / 1_000_000;
          const scaledMs = deltaMs / speedNum;
          if (scaledMs >= 2) {
            await sleep(Math.min(MAX_GAP_SLEEP_MS, scaledMs));
          }
          if (cancelled || ws.readyState !== WebSocket.OPEN) break;
        }
        prevEventNs = tick.ts_event;

        const payload = JSON.stringify({
          type: 'trade',
          data: toWireTradeTick(tick),
        });
        const byteLen = Buffer.byteLength(payload, 'utf8');
        ws.send(payload);
        sentRows++;
        sentBytes += byteLen;
        this.meter.record(apiKey, 'replay_ws', byteLen, 1, false);
      }

      if (!cancelled && ws.readyState === WebSocket.OPEN) {
        const doneMsg = JSON.stringify({
          type: 'replay_complete',
          rowsSent: sentRows,
          bytesSent: sentBytes,
          estimatedCostUsd: this.meter.computeCostUsd(sentBytes),
        });
        ws.send(doneMsg);
        ws.close(1000, 'Replay complete');
      }
    } catch (err) {
      if (!cancelled && ws.readyState === WebSocket.OPEN) {
        ws.send(
          JSON.stringify({
            type: 'error',
            message: err instanceof Error ? err.message : String(err),
          }),
        );
        ws.close(1011, 'Replay error');
      }
    }
  }

  close(): void {
    this.wss.close();
  }
}
