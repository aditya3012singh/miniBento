import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { parseBinancePayload } from '../src/ingestion/binance.js';
import { parseCoinbasePayload } from '../src/ingestion/coinbase.js';
import { TradeDeduplicator } from '../src/ingestion/dedup.js';
import { LatencyTracker } from '../src/metrics/latency.js';
import { toWireTradeTick } from '../src/schema/trade.js';

function makeCtx() {
  let seq = 0n;
  return {
    tsRecvNs: 1_735_419_000_124_001_200n,
    hrStartNs: 1_000n,
    nextSequence: () => {
      seq += 1n;
      return seq;
    },
  };
}

describe('Binance adapter parser', () => {
  it('preserves BTC-USDT quote honesty and maps isBuyerMaker to taker side', () => {
    const raw = JSON.stringify({
      e: 'trade',
      E: 1735419000130,
      s: 'BTCUSDT',
      t: 12345678,
      p: '94250.50',
      q: '0.14500000',
      T: 1735419000123,
      m: true, // buyer was maker -> taker SOLD
    });

    const batch = parseBinancePayload(raw, makeCtx());
    assert.equal(batch.ticks.length, 1);
    const tick = batch.ticks[0]!;
    assert.equal(tick.venue, 'BINANCE');
    assert.equal(tick.symbol, 'BTC-USDT');
    assert.equal(tick.quote_asset, 'USDT');
    assert.equal(tick.raw_symbol, 'BTCUSDT');
    assert.equal(tick.trade_id, '12345678');
    assert.equal(tick.price_fixed, 94_250_500_000_000n);
    assert.equal(tick.size_fixed, 145_000_000n);
    assert.equal(tick.side, 'SELL');
    assert.equal(tick.ts_event, 1_735_419_000_123_000_000n);

    // Combined-stream envelope + m: false -> taker BUY
    const combined = JSON.stringify({
      stream: 'btcusdt@trade',
      data: {
        e: 'trade',
        s: 'BTCUSDT',
        t: 12345679,
        p: '94251.00',
        q: '0.01',
        T: 1735419000200,
        m: false,
      },
    });
    const batch2 = parseBinancePayload(combined, makeCtx());
    assert.equal(batch2.ticks[0]!.side, 'BUY');
  });
});

describe('Coinbase Advanced Trade adapter parser', () => {
  it('inverts maker side to taker side and preserves sub-ms timestamps', () => {
    const raw = JSON.stringify({
      channel: 'market_trades',
      client_id: '',
      timestamp: '2026-03-31T06:00:12.516946132Z',
      sequence_num: 1851,
      events: [
        {
          type: 'update',
          trades: [
            {
              product_id: 'BTC-USD',
              trade_id: '929248657',
              price: '88355.59',
              size: '0.00136573',
              time: '2026-03-31T06:00:12.44524Z',
              side: 'SELL', // maker SELL -> taker BUY
            },
            {
              product_id: 'BTC-USD',
              trade_id: '929248658',
              price: '88355.00',
              size: '0.05',
              time: '2026-03-31T06:00:12.446123Z',
              side: 'BUY', // maker BUY -> taker SELL
            },
          ],
        },
      ],
    });

    const batch = parseCoinbasePayload(raw, makeCtx());
    assert.equal(batch.ticks.length, 2);
    assert.equal(batch.ticks[0]!.venue, 'COINBASE');
    assert.equal(batch.ticks[0]!.symbol, 'BTC-USD');
    assert.equal(batch.ticks[0]!.quote_asset, 'USD');
    assert.equal(batch.ticks[0]!.side, 'BUY');
    assert.equal(batch.ticks[0]!.price_fixed, 88_355_590_000_000n);
    assert.equal(batch.ticks[0]!.size_fixed, 1_365_730n);
    assert.equal(batch.ticks[0]!.ts_event % 1_000_000_000n, 445_240_000n);
    assert.equal(batch.ticks[1]!.side, 'SELL');

    // JSON wire serialization must not throw on BigInt
    const wire = toWireTradeTick(batch.ticks[0]!, 42.5);
    assert.doesNotThrow(() => JSON.stringify(wire));
    assert.equal(wire.price, '88355.59');
    assert.equal(wire.price_fixed, '88355590000000');
  });

  it('skips initial snapshot events on live streams by default', () => {
    const raw = JSON.stringify({
      channel: 'market_trades',
      events: [
        {
          type: 'snapshot',
          trades: [
            {
              product_id: 'BTC-USD',
              trade_id: '1',
              price: '90000',
              size: '0.1',
              time: '2026-03-31T06:00:00Z',
              side: 'BUY',
            },
          ],
        },
      ],
    });
    const skipped = parseCoinbasePayload(raw, makeCtx(), false);
    assert.equal(skipped.ticks.length, 0);
    assert.equal(skipped.snapshotsSkipped, 1);
  });
});

describe('deduplicator & latency tracker', () => {
  it('evicts oldest keys when full', () => {
    const dedup = new TradeDeduplicator(2);
    assert.equal(dedup.markIfNew('A'), true);
    assert.equal(dedup.markIfNew('A'), false);
    assert.equal(dedup.markIfNew('B'), true);
    assert.equal(dedup.markIfNew('C'), true); // evicts A
    assert.equal(dedup.markIfNew('A'), true); // A accepted again
  });

  it('computes p50/p95/p99 in microseconds', () => {
    const tracker = new LatencyTracker(100);
    for (let i = 1; i <= 100; i++) {
      tracker.recordNs(i * 1_000); // 1us .. 100us
    }
    const snap = tracker.snapshot();
    assert.equal(snap.p50Us, 50);
    assert.equal(snap.p95Us, 95);
    assert.equal(snap.p99Us, 99);
    assert.equal(snap.maxUs, 100);
  });
});
