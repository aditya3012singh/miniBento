import type { NormalizedTradeTick } from '../schema/trade.js';
import {
  writePartitionedParquet,
  type WrittenParquetFile,
} from './parquet.js';

export type ParquetBatchWriter = (
  dataDir: string,
  ticks: NormalizedTradeTick[],
) => Promise<WrittenParquetFile[]>;

export interface BatchBufferOptions {
  dataDir: string;
  maxRows: number;
  flushIntervalMs: number;
  writer?: ParquetBatchWriter;
  onFlush?: (files: WrittenParquetFile[], flushDurationMs: number) => void;
  onError?: (err: unknown) => void;
}

export interface BatchBufferStats {
  pendingRows: number;
  flushedRows: number;
  flushedFiles: number;
  flushedBytes: number;
  flushCount: number;
  lastFlushAt: string | null;
  lastFlushDurationMs: number;
}

/**
 * In-memory tick accumulator that flushes normalized batches into partitioned
 * Snappy-compressed Parquet files by row threshold, interval timer, or shutdown.
 *
 * Avoids writing tiny per-tick files (the "small files problem") while guaranteeing
 * buffered ticks are atomically persisted during graceful shutdown.
 */
export class TickBatchBuffer {
  private buffer: NormalizedTradeTick[] = [];
  private timer: NodeJS.Timeout | null = null;
  private activeFlush: Promise<WrittenParquetFile[]> | null = null;
  private stopped = false;

  private readonly stats: BatchBufferStats = {
    pendingRows: 0,
    flushedRows: 0,
    flushedFiles: 0,
    flushedBytes: 0,
    flushCount: 0,
    lastFlushAt: null,
    lastFlushDurationMs: 0,
  };

  constructor(private readonly options: BatchBufferOptions) {}

  start(): void {
    if (this.timer) return;
    this.stopped = false;
    this.timer = setInterval(() => {
      if (this.buffer.length > 0) {
        void this.flush();
      }
    }, this.options.flushIntervalMs);
    this.timer.unref();
  }

  push(tick: NormalizedTradeTick): void {
    this.buffer.push(tick);
    this.stats.pendingRows = this.buffer.length;
    if (this.buffer.length >= this.options.maxRows && !this.activeFlush) {
      void this.flush();
    }
  }

  async flush(): Promise<WrittenParquetFile[]> {
    // Serialize concurrent flush calls cleanly so no rows are dropped or double-written
    if (this.activeFlush) {
      await this.activeFlush;
      if (this.buffer.length === 0) return [];
    }

    if (this.buffer.length === 0) return [];

    const batch = this.buffer;
    this.buffer = [];
    this.stats.pendingRows = 0;

    const startedHr = process.hrtime.bigint();
    const writer = this.options.writer ?? writePartitionedParquet;
    const promise = (async () => {
      try {
        const files = await writer(this.options.dataDir, batch);
        const durationMs =
          Math.round(Number(process.hrtime.bigint() - startedHr) / 10_000) / 100;

        this.stats.flushCount++;
        this.stats.flushedRows += batch.length;
        this.stats.flushedFiles += files.length;
        for (const f of files) {
          this.stats.flushedBytes += f.bytes;
        }
        this.stats.lastFlushAt = new Date().toISOString();
        this.stats.lastFlushDurationMs = durationMs;

        this.options.onFlush?.(files, durationMs);
        return files;
      } catch (err) {
        // Put rows back at the front so transient disk errors don't drop data
        if (!this.stopped) {
          this.buffer = batch.concat(this.buffer);
          this.stats.pendingRows = this.buffer.length;
        }
        this.options.onError?.(err);
        throw err;
      } finally {
        this.activeFlush = null;
      }
    })();

    this.activeFlush = promise;
    return promise;
  }

  async stopAndFlush(): Promise<WrittenParquetFile[]> {
    this.stopped = true;
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
    if (this.activeFlush) {
      try {
        await this.activeFlush;
      } catch {
        // Attempt final flush below
      }
    }
    return this.flush();
  }

  getStats(): BatchBufferStats {
    return { ...this.stats, pendingRows: this.buffer.length };
  }
}
