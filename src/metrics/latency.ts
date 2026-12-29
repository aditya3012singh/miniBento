/**
 * Fixed-capacity ring buffer for low-overhead p50/p95/p99/max latency tracking
 * (in nanoseconds), avoiding unbounded memory growth under sustained load.
 */
export interface LatencySummary {
  count: number;
  windowSize: number;
  p50Us: number;
  p95Us: number;
  p99Us: number;
  maxUs: number;
  meanUs: number;
}

export class LatencyTracker {
  private readonly samples: Float64Array;
  private writeIdx = 0;
  private filled = 0;
  private totalCount = 0;

  constructor(private readonly capacity: number = 10_000) {
    this.samples = new Float64Array(capacity);
  }

  recordNs(durationNs: bigint | number): void {
    const val = typeof durationNs === 'bigint' ? Number(durationNs) : durationNs;
    this.samples[this.writeIdx] = val < 0 ? 0 : val;
    this.writeIdx = (this.writeIdx + 1) % this.capacity;
    if (this.filled < this.capacity) {
      this.filled++;
    }
    this.totalCount++;
  }

  snapshot(): LatencySummary {
    if (this.filled === 0) {
      return {
        count: 0,
        windowSize: 0,
        p50Us: 0,
        p95Us: 0,
        p99Us: 0,
        maxUs: 0,
        meanUs: 0,
      };
    }

    const sorted = Array.from(this.samples.subarray(0, this.filled)).sort(
      (a, b) => a - b,
    );

    let sum = 0;
    for (let i = 0; i < sorted.length; i++) {
      sum += sorted[i]!;
    }

    const atPercentile = (p: number): number => {
      const idx = Math.min(
        sorted.length - 1,
        Math.max(0, Math.ceil(p * sorted.length) - 1),
      );
      return round2(sorted[idx]! / 1_000);
    };

    return {
      count: this.totalCount,
      windowSize: sorted.length,
      p50Us: atPercentile(0.5),
      p95Us: atPercentile(0.95),
      p99Us: atPercentile(0.99),
      maxUs: round2(sorted[sorted.length - 1]! / 1_000),
      meanUs: round2(sum / sorted.length / 1_000),
    };
  }

  reset(): void {
    this.writeIdx = 0;
    this.filled = 0;
    this.totalCount = 0;
  }
}

function round2(n: number): number {
  return Math.round(n * 100) / 100;
}

/**
 * Simple sliding window tracker for ticks/sec throughput computation.
 */
export class ThroughputCounter {
  private total = 0;
  private readonly startedAtMs = Date.now();
  private windowCount = 0;
  private windowStartMs = Date.now();
  private lastWindowRate = 0;

  inc(by: number = 1): void {
    this.total += by;
    this.windowCount += by;
    const now = Date.now();
    const elapsed = now - this.windowStartMs;
    if (elapsed >= 1_000) {
      this.lastWindowRate = (this.windowCount * 1_000) / elapsed;
      this.windowCount = 0;
      this.windowStartMs = now;
    }
  }

  getTotal(): number {
    return this.total;
  }

  getCurrentRatePerSec(): number {
    const now = Date.now();
    const elapsed = now - this.windowStartMs;
    if (elapsed >= 1_000) {
      return round2((this.windowCount * 1_000) / elapsed);
    }
    return round2(this.lastWindowRate);
  }

  getAverageRatePerSec(): number {
    const elapsed = Math.max(1, Date.now() - this.startedAtMs);
    return round2((this.total * 1_000) / elapsed);
  }
}
