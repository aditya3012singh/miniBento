import { formatFixedToDecimal } from '../schema/decimal.js';
import type { NormalizedTradeTick } from '../schema/trade.js';

export interface QuoteSnapshot {
  symbol: string;
  venue: string;
  priceFixed: string;
  price: string;
  tsEvent: string;
}

export interface BasisSnapshot {
  pair: string;
  usd: QuoteSnapshot | null;
  usdt: QuoteSnapshot | null;
  /** Exact USDT - USD difference (fixed-point string, 1e9 scale). */
  spreadFixed: string | null;
  /** Exact USDT - USD difference as decimal USD string (e.g. "53.65"). */
  spreadUsd: string | null;
  /** Basis in basis points: ((USDT - USD) / USD) * 10,000. */
  spreadBps: number | null;
  /** Timestamp difference (USDT ts_event - USD ts_event) in milliseconds. */
  eventSkewMs: number | null;
}

/**
 * Tracks live cross-venue basis between Coinbase BTC-USD (fiat USD) and
 * Binance BTC-USDT (Tether USDT) using exact BigInt fixed-point subtraction.
 */
export class BasisTracker {
  private latestUsd: NormalizedTradeTick | null = null;
  private latestUsdt: NormalizedTradeTick | null = null;

  update(tick: NormalizedTradeTick): void {
    if (tick.symbol === 'BTC-USD') {
      if (!this.latestUsd || tick.ts_event >= this.latestUsd.ts_event) {
        this.latestUsd = tick;
      }
    } else if (tick.symbol === 'BTC-USDT') {
      if (!this.latestUsdt || tick.ts_event >= this.latestUsdt.ts_event) {
        this.latestUsdt = tick;
      }
    }
  }

  snapshot(): BasisSnapshot {
    const usdSnap: QuoteSnapshot | null = this.latestUsd
      ? {
          symbol: this.latestUsd.symbol,
          venue: this.latestUsd.venue,
          priceFixed: this.latestUsd.price_fixed.toString(),
          price: formatFixedToDecimal(this.latestUsd.price_fixed),
          tsEvent: this.latestUsd.ts_event.toString(),
        }
      : null;

    const usdtSnap: QuoteSnapshot | null = this.latestUsdt
      ? {
          symbol: this.latestUsdt.symbol,
          venue: this.latestUsdt.venue,
          priceFixed: this.latestUsdt.price_fixed.toString(),
          price: formatFixedToDecimal(this.latestUsdt.price_fixed),
          tsEvent: this.latestUsdt.ts_event.toString(),
        }
      : null;

    if (!this.latestUsd || !this.latestUsdt || this.latestUsd.price_fixed === 0n) {
      return {
        pair: 'BTC-USDT - BTC-USD',
        usd: usdSnap,
        usdt: usdtSnap,
        spreadFixed: null,
        spreadUsd: null,
        spreadBps: null,
        eventSkewMs: null,
      };
    }

    // Exact BigInt subtraction for USD spread
    const diffFixed = this.latestUsdt.price_fixed - this.latestUsd.price_fixed;
    // Compute bps * 100 using integer math for 2 decimal precision: (diff * 1_000_000) / usd
    const bpsHundredths = (diffFixed * 1_000_000n) / this.latestUsd.price_fixed;
    const spreadBps = Number(bpsHundredths) / 100;
    const eventSkewMs =
      Math.round(Number(this.latestUsdt.ts_event - this.latestUsd.ts_event) / 10_000) /
      100;

    return {
      pair: 'BTC-USDT - BTC-USD',
      usd: usdSnap,
      usdt: usdtSnap,
      spreadFixed: diffFixed.toString(),
      spreadUsd: formatFixedToDecimal(diffFixed),
      spreadBps,
      eventSkewMs,
    };
  }
}
