import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import {
  FIXED_POINT_SCALE,
  MonotonicClock,
  epochNsToIso,
  formatFixedToDecimal,
  msToEpochNs,
  parseDecimalToFixed,
  parseIsoToEpochNs,
} from '../src/schema/decimal.js';

describe('fixed-point decimal parsing (1e9 DBN scale)', () => {
  it('parses decimal strings losslessly without float artifacts', () => {
    assert.equal(FIXED_POINT_SCALE, 1_000_000_000n);
    assert.equal(parseDecimalToFixed('94250.50'), 94_250_500_000_000n);
    assert.equal(parseDecimalToFixed('0.1'), 100_000_000n);
    assert.equal(parseDecimalToFixed('0.000000001'), 1n);
    assert.equal(parseDecimalToFixed('0.0000000009'), 0n); // truncates sub-nanounit
    assert.equal(parseDecimalToFixed('1.5e-4'), 150_000n);
    assert.equal(parseDecimalToFixed('94250'), 94_250_000_000_000n);
    assert.equal(parseDecimalToFixed('-12.34'), -12_340_000_000n);
  });

  it('avoids classic IEEE-754 0.1 + 0.2 rounding bug', () => {
    const a = parseDecimalToFixed('0.1');
    const b = parseDecimalToFixed('0.2');
    assert.equal(formatFixedToDecimal(a + b), '0.3');
  });

  it('formats fixed-point BigInts cleanly', () => {
    assert.equal(formatFixedToDecimal(94_250_500_000_000n), '94250.5');
    assert.equal(formatFixedToDecimal(94_250_500_000_000n, 9, false), '94250.500000000');
    assert.equal(formatFixedToDecimal(1n), '0.000000001');
    assert.equal(formatFixedToDecimal(0n), '0');
    assert.equal(formatFixedToDecimal(-500_000_000n), '-0.5');
  });

  it('rejects malformed decimal strings', () => {
    assert.throws(() => parseDecimalToFixed('abc'));
    assert.throws(() => parseDecimalToFixed(''));
  });
});

describe('nanosecond timestamp parsing', () => {
  it('preserves full microsecond/nanosecond precision from RFC3339', () => {
    const ns = parseIsoToEpochNs('2026-12-29T04:16:00.123456789Z');
    assert.equal(ns % 1_000_000_000n, 123_456_789n);
    assert.equal(epochNsToIso(ns), '2026-12-29T04:16:00.123456789Z');

    const micro = parseIsoToEpochNs('2026-12-29T04:16:00.00456Z');
    assert.equal(micro % 1_000_000_000n, 4_560_000n);
  });

  it('converts millisecond timestamps to nanoseconds', () => {
    assert.equal(msToEpochNs(1735419000123), 1_735_419_000_123_000_000n);
  });

  it('MonotonicClock yields strictly non-decreasing readings', () => {
    const clock = new MonotonicClock();
    const t1 = clock.nowEpochNs();
    const t2 = clock.nowEpochNs();
    assert.ok(t2 >= t1);
  });
});
