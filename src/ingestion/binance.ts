import type WebSocket from 'ws';
import { msToEpochNs, parseDecimalToFixed } from '../schema/decimal.js';
import type { NormalizedTradeTick, Side } from '../schema/trade.js';
import {
  BaseWsAdapter,
  type BaseWsAdapterOptions,
  type ParsedBatch,
  type TickContext,
} from './adapter.js';

interface BinanceTradeMessage {
  e?: string;
  E?: number;
  s?: string;
  t?: number;
  p?: string;
  q?: string;
  T?: number;
  m?: boolean;
}

interface BinanceCombinedEnvelope {
  stream?: string;
  data?: BinanceTradeMessage;
}

const KNOWN_QUOTES = ['USDT', 'USDC', 'FDUSD', 'USD'] as const;

function splitBinanceSymbol(rawSymbol: string): {
  base: string;
  quote: string;
  canonical: string;
} | null {
  const upper = rawSymbol.toUpperCase();
  for (const quote of KNOWN_QUOTES) {
    if (upper.endsWith(quote) && upper.length > quote.length) {
      const base = upper.slice(0, -quote.length);
      return { base, quote, canonical: `${base}-${quote}` };
    }
  }
  return null;
}

/**
 * Normalize a raw Binance Spot `@trade` WebSocket JSON message (single or combined stream).
 *
 * CRITICAL details:
 *   - Binance `BTCUSDT` is quoted in Tether (USDT), NOT fiat USD. We emit canonical
 *     symbol `BTC-USDT` (`quote_asset: "USDT"`) so basis differences stay honest.
 *   - Binance `m` (`isBuyerMaker`):
 *       `m === true`  -> buyer was maker  -> aggressor/taker was `SELL`
 *       `m === false` -> seller was maker -> aggressor/taker was `BUY`
 *   - Binance `T` is epoch milliseconds -> multiplied by 1e6 for epoch nanoseconds.
 */
export function parseBinancePayload(
  raw: string,
  ctx: Omit<TickContext, 'venue'>,
): ParsedBatch {
  const parsed = JSON.parse(raw) as BinanceTradeMessage | BinanceCombinedEnvelope;
  const msg: BinanceTradeMessage =
    'data' in parsed && parsed.data && typeof parsed.data === 'object'
      ? parsed.data
      : (parsed as BinanceTradeMessage);

  if (msg.e !== 'trade') {
    return { ticks: [], snapshotsSkipped: 0 };
  }

  if (
    typeof msg.s !== 'string' ||
    typeof msg.t !== 'number' ||
    typeof msg.p !== 'string' ||
    typeof msg.q !== 'string' ||
    typeof msg.T !== 'number' ||
    typeof msg.m !== 'boolean'
  ) {
    return { ticks: [], snapshotsSkipped: 0 };
  }

  const pair = splitBinanceSymbol(msg.s);
  if (!pair) {
    return { ticks: [], snapshotsSkipped: 0 };
  }

  const takerSide: Side = msg.m ? 'SELL' : 'BUY';

  const tick: NormalizedTradeTick = {
    ts_event: msToEpochNs(msg.T),
    ts_recv: ctx.tsRecvNs,
    venue: 'BINANCE',
    symbol: pair.canonical,
    raw_symbol: msg.s,
    base_asset: pair.base,
    quote_asset: pair.quote,
    trade_id: String(msg.t),
    price_fixed: parseDecimalToFixed(msg.p),
    size_fixed: parseDecimalToFixed(msg.q),
    side: takerSide,
    sequence: ctx.nextSequence(),
  };

  return { ticks: [tick], snapshotsSkipped: 0 };
}

export type BinanceAdapterOptions = Omit<BaseWsAdapterOptions, 'venue'>;

export class BinanceAdapter extends BaseWsAdapter {
  constructor(options: BinanceAdapterOptions) {
    super({ ...options, venue: 'BINANCE' });
  }

  protected override onOpen(_ws: WebSocket): void {
    // Single-stream URL (/ws/btcusdt@trade) auto-subscribes upon connection.
  }

  protected override parseMessage(raw: string, ctx: TickContext): ParsedBatch {
    return parseBinancePayload(raw, ctx);
  }
}
