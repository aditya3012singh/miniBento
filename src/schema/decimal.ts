/**
 * Fixed-point arithmetic & nanosecond timestamp utilities.
 *
 * Matches Databento DBN convention:
 *  - Prices & sizes stored as signed 64-bit integers scaled by 1e9 (FIXED_POINT_SCALE).
 *  - Timestamps stored as UNIX epoch nanoseconds (BigInt).
 *
 * String decimal inputs are parsed character-by-character so IEEE-754 floating-point
 * precision loss is never introduced on the hot normalization path.
 */

export const FIXED_POINT_DECIMALS = 9;
export const FIXED_POINT_SCALE = 1_000_000_000n;
const NS_PER_MS = 1_000_000n;
const NS_PER_SEC = 1_000_000_000n;

const DECIMAL_RE = /^([+-])?(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/;
const ISO_RE =
  /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})$/;

/**
 * Parse a decimal string (including optional scientific notation) directly into
 * a fixed-point BigInt scaled by 10^9 without touching IEEE-754 floats.
 */
export function parseDecimalToFixed(
  raw: string,
  decimals: number = FIXED_POINT_DECIMALS,
): bigint {
  const trimmed = raw.trim();
  const match = DECIMAL_RE.exec(trimmed);
  if (!match) {
    throw new Error(`Invalid decimal string: "${raw}"`);
  }

  const sign = match[1] === '-' ? -1n : 1n;
  const intPart = match[2] ?? '0';
  const fracPart = match[3] ?? '';
  const exp = match[4] ? Number.parseInt(match[4], 10) : 0;

  if (!Number.isSafeInteger(exp)) {
    throw new Error(`Exponent out of range in decimal string: "${raw}"`);
  }

  // Combine digits and track the decimal point position from the left.
  const digits = intPart + fracPart;
  const decimalPos = intPart.length + exp + decimals;

  let scaledDigits: string;
  if (decimalPos <= 0) {
    // Magnitude smaller than 1 unit at target scale -> truncates to 0
    return 0n;
  } else if (decimalPos >= digits.length) {
    scaledDigits = digits + '0'.repeat(decimalPos - digits.length);
  } else {
    // Truncate digits beyond target precision (no float rounding)
    scaledDigits = digits.slice(0, decimalPos);
  }

  const magnitude = BigInt(scaledDigits);
  return magnitude === 0n ? 0n : sign * magnitude;
}

/**
 * Format a fixed-point BigInt (scaled by 10^9) back to an exact decimal string.
 */
export function formatFixedToDecimal(
  value: bigint,
  decimals: number = FIXED_POINT_DECIMALS,
  trimTrailingZeros: boolean = true,
): string {
  const negative = value < 0n;
  const abs = negative ? -value : value;
  const divisor = 10n ** BigInt(decimals);
  const intPart = abs / divisor;
  let fracPart = (abs % divisor).toString().padStart(decimals, '0');

  if (trimTrailingZeros) {
    fracPart = fracPart.replace(/0+$/, '');
  }

  const prefix = negative ? '-' : '';
  return fracPart.length > 0 ? `${prefix}${intPart}.${fracPart}` : `${prefix}${intPart}`;
}

/**
 * Convert an RFC3339/ISO-8601 timestamp string to UNIX epoch nanoseconds without
 * losing sub-millisecond precision (JS Date.parse truncates to milliseconds).
 */
export function parseIsoToEpochNs(iso: string): bigint {
  const trimmed = iso.trim();
  const match = ISO_RE.exec(trimmed);
  if (!match) {
    throw new Error(`Invalid ISO-8601 timestamp: "${iso}"`);
  }

  const basePart = match[1]!;
  const fracRaw = match[2] ?? '';
  const tzPart = match[3]!;

  // Whole-second epoch ms via Date.parse (no sub-second truncation bug).
  const baseMs = Date.parse(`${basePart}${tzPart}`);
  if (Number.isNaN(baseMs)) {
    throw new Error(`Unparseable ISO-8601 timestamp: "${iso}"`);
  }

  const fracPadded = fracRaw.slice(0, 9).padEnd(9, '0');
  const subSecNs = BigInt(fracPadded);
  return BigInt(baseMs) * NS_PER_MS + subSecNs;
}

/**
 * Convert millisecond epoch timestamp (e.g., Binance `T`) to epoch nanoseconds.
 */
export function msToEpochNs(ms: number | bigint): bigint {
  if (typeof ms === 'bigint') return ms * NS_PER_MS;
  if (!Number.isSafeInteger(ms)) {
    throw new Error(`Invalid millisecond timestamp: ${ms}`);
  }
  return BigInt(ms) * NS_PER_MS;
}

/**
 * Convert epoch nanoseconds to an ISO-8601 string with full nanosecond precision.
 */
export function epochNsToIso(ns: bigint): string {
  const secs = ns / NS_PER_SEC;
  const remNs = ns % NS_PER_SEC;
  const positiveRem = remNs < 0n ? remNs + NS_PER_SEC : remNs;
  const adjustedSecs = remNs < 0n ? secs - 1n : secs;
  const isoSec = new Date(Number(adjustedSecs * 1000n))
    .toISOString()
    .slice(0, 19);
  return `${isoSec}.${positiveRem.toString().padStart(9, '0')}Z`;
}

/**
 * Monotonic wall-clock anchored at process start to avoid NTP clock jumps
 * corrupting in-process ts_recv ordering or latency deltas.
 */
export class MonotonicClock {
  private readonly epochAnchorNs: bigint;
  private readonly hrAnchorNs: bigint;

  constructor(initialEpochMs: number = Date.now()) {
    this.epochAnchorNs = BigInt(initialEpochMs) * NS_PER_MS;
    this.hrAnchorNs = process.hrtime.bigint();
  }

  /** Current wall-clock estimate in epoch nanoseconds (monotonic within process). */
  nowEpochNs(): bigint {
    return this.epochAnchorNs + (process.hrtime.bigint() - this.hrAnchorNs);
  }

  /** High-resolution monotonic reading for elapsed-time measurements. */
  nowHrNs(): bigint {
    return process.hrtime.bigint();
  }
}
