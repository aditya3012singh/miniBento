import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import { Worker } from 'node:worker_threads';
import type { NormalizedTradeTick } from '../schema/trade.js';
import type { WrittenParquetFile } from './parquet.js';
import type {
  ParquetWorkerRequest,
  ParquetWorkerResponse,
} from './parquet-worker.js';

export interface ParquetWorkerStats {
  enabled: boolean;
  jobsCompleted: number;
  jobsFailed: number;
  restarts: number;
  lastEncodeMs: number;
  inFlight: number;
}

interface PendingJob {
  resolve: (files: WrittenParquetFile[]) => void;
  reject: (err: Error) => void;
}

/**
 * Offloads Snappy Parquet encoding and atomic file writes onto a dedicated
 * Node.js `worker_threads` worker so the main event loop stays focused on
 * low-latency WebSocket ingestion and fan-out.
 *
 * BigInt fields (`ts_event`, `ts_recv`, `price_fixed`, `size_fixed`, `sequence`)
 * transfer losslessly via Node's structured clone algorithm.
 */
export class ParquetWriterWorker {
  private worker: Worker | null = null;
  private nextId = 1;
  private readonly pending = new Map<number, PendingJob>();
  private closed = false;

  private readonly stats: ParquetWorkerStats = {
    enabled: true,
    jobsCompleted: 0,
    jobsFailed: 0,
    restarts: 0,
    lastEncodeMs: 0,
    inFlight: 0,
  };

  private ensureWorker(): Worker {
    if (this.worker) return this.worker;

    // Prefer compiled .js sibling in dist/; fall back to .ts via tsx loader during dev/tests.
    const jsUrl = new URL('./parquet-worker.js', import.meta.url);
    const tsUrl = new URL('./parquet-worker.ts', import.meta.url);
    const hasJs = fs.existsSync(fileURLToPath(jsUrl));

    const worker = hasJs
      ? new Worker(jsUrl)
      : new Worker(tsUrl, { execArgv: ['--import', 'tsx'] });

    worker.on('message', (msg: ParquetWorkerResponse) => {
      const job = this.pending.get(msg.id);
      if (!job) return;
      this.pending.delete(msg.id);
      this.stats.inFlight = this.pending.size;

      if (msg.ok) {
        this.stats.jobsCompleted++;
        this.stats.lastEncodeMs = msg.encodeMs;
        job.resolve(msg.files);
      } else {
        this.stats.jobsFailed++;
        job.reject(new Error(msg.error));
      }
    });

    worker.on('error', (err) => {
      this.failAllPending(err instanceof Error ? err : new Error(String(err)));
    });

    worker.on('exit', (code) => {
      if (this.worker === worker) {
        this.worker = null;
      }
      if (!this.closed && code !== 0) {
        this.stats.restarts++;
        this.failAllPending(
          new Error(`Parquet writer worker exited unexpectedly (code=${code})`),
        );
      }
    });

    this.worker = worker;
    return worker;
  }

  private failAllPending(err: Error): void {
    for (const [id, job] of this.pending.entries()) {
      this.stats.jobsFailed++;
      job.reject(err);
      this.pending.delete(id);
    }
    this.stats.inFlight = 0;
  }

  write(
    dataDir: string,
    ticks: NormalizedTradeTick[],
  ): Promise<WrittenParquetFile[]> {
    if (ticks.length === 0) return Promise.resolve([]);
    if (this.closed) {
      return Promise.reject(new Error('ParquetWriterWorker is closed'));
    }

    const worker = this.ensureWorker();
    const id = this.nextId++;

    return new Promise<WrittenParquetFile[]>((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.stats.inFlight = this.pending.size;
      const req: ParquetWorkerRequest = { id, dataDir, ticks };
      worker.postMessage(req);
    });
  }

  getStats(): ParquetWorkerStats {
    return { ...this.stats, inFlight: this.pending.size };
  }

  async close(): Promise<void> {
    this.closed = true;
    const worker = this.worker;
    this.worker = null;
    if (worker) {
      await worker.terminate();
    }
    this.failAllPending(new Error('ParquetWriterWorker closed'));
  }
}
