import type WebSocket from 'ws';
import { parseDecimalToFixed, parseIsoToEpochNs } from '../schema/decimal.js';
import type { NormalizedTradeTick, Side } from '../schema/trade.js';
import {
  BaseWsAdapter,
  type BaseWsAdapterOptions,
  type ParsedBatch,
  type TickContext,
} from './adapter.js';

interface CoinbaseTrade {
  trade_id?: string;
  product_id?: string;
  price?: string;
  size?: string;
  side?: string;
  time?: string;
}

interface CoinbaseEvent {
  type?: string;
  trades?: CoinbaseTrade[];
}

interface CoinbaseMessage {
  channel?: string;
  events?: CoinbaseEvent[];
}

/**
 * Normalize a raw Coinbase Advanced Trade `market_trades` WebSocket JSON message.
 *
 * CRITICAL market-microstructure detail:
 *   Coinbase's `side` field on `market_trades` refers to the **MAKER's** side.
 *   To align with aggressor/taker side semantics across venues:
 *     - Coinbase `side: "SELL"` (maker sold)   -> normalized `side: "BUY"`  (taker bought)
 *     - Coinbase `side: "BUY"`  (maker bought) -> normalized `side: "SELL"` (taker sold)
 */
export function parseCoinbasePayload(
  raw: string,
  ctx: Omit<TickContext, 'venue'>,
  includeSnapshots: boolean = false,
): ParsedBatch {
  const msg = JSON.parse(raw) as CoinbaseMessage;
  if (msg.channel !== 'market_trades' || !Array.isArray(msg.events)) {
    return { ticks: [], snapshotsSkipped: 0 };
  }

  const ticks: NormalizedTradeTick[] = [];
  let snapshotsSkipped = 0;

  for (const event of msg.events) {
    if (event.type === 'snapshot' && !includeSnapshots) {
      snapshotsSkipped += Array.isArray(event.trades) ? event.trades.length : 0;
      continue;
    }

    if (!Array.isArray(event.trades)) continue;

    for (const trade of event.trades) {
      if (
        !trade.trade_id ||
        !trade.product_id ||
        !trade.price ||
        !trade.size ||
        !trade.time ||
        (trade.side !== 'BUY' && trade.side !== 'SELL')
      ) {
        continue;
      }

      const [base, quote] = trade.product_id.split('-');
      if (!base || !quote) continue;

      // Invert maker side -> aggressor/taker side
      const takerSide: Side = trade.side === 'SELL' ? 'BUY' : 'SELL';

      ticks.push({
        ts_event: parseIsoToEpochNs(trade.time),
        ts_recv: ctx.tsRecvNs,
        venue: 'COINBASE',
        symbol: `${base}-${quote}`,
        raw_symbol: trade.product_id,
        base_asset: base,
        quote_asset: quote,
        trade_id: trade.trade_id,
        price_fixed: parseDecimalToFixed(trade.price),
        size_fixed: parseDecimalToFixed(trade.size),
        side: takerSide,
        sequence: ctx.nextSequence(),
      });
    }
  }

  return { ticks, snapshotsSkipped };
}

export interface CoinbaseAdapterOptions
  extends Omit<BaseWsAdapterOptions, 'venue'> {
  productIds?: string[];
  includeSnapshots?: boolean;
}

export class CoinbaseAdapter extends BaseWsAdapter {
  private readonly productIds: string[];
  private readonly includeSnapshots: boolean;

  constructor(options: CoinbaseAdapterOptions) {
    super({ ...options, venue: 'COINBASE' });
    this.productIds = options.productIds ?? ['BTC-USD'];
    this.includeSnapshots = options.includeSnapshots ?? false;
  }

  protected override onOpen(ws: WebSocket): void {
    // Public market_trades channel requires no JWT.
    ws.send(
      JSON.stringify({
        type: 'subscribe',
        channel: 'market_trades',
        product_ids: this.productIds,
      }),
    );
    // Heartbeats keep idle connections healthy across quiet periods.
    ws.send(
      JSON.stringify({
        type: 'subscribe',
        channel: 'heartbeats',
        product_ids: this.productIds,
      }),
    );
  }

  protected override parseMessage(raw: string, ctx: TickContext): ParsedBatch {
    return parseCoinbasePayload(raw, ctx, this.includeSnapshots);
  }
}
