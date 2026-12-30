import { parentPort } from 'node:worker_threads';
import type { NormalizedTradeTick } from '../schema/trade.js';
import {
  writePartitionedParquet,
  type WrittenParquetFile,
} from './parquet.js';

export interface ParquetWorkerRequest {
  id: number;
  dataDir: string;
  ticks: NormalizedTradeTick[];
}

export type ParquetWorkerResponse =
  | {
      id: number;
      ok: true;
      files: WrittenParquetFile[];
      encodeMs: number;
    }
  | {
      id: number;
      ok: false;
      error: string;
    };

if (!parentPort) {
  throw new Error('parquet-worker must be run inside a Node worker_threads Worker');
}

parentPort.on('message', async (msg: ParquetWorkerRequest) => {
  const startedHr = process.hrtime.bigint();
  try {
    const files = await writePartitionedParquet(msg.dataDir, msg.ticks);
    const encodeMs =
      Math.round(Number(process.hrtime.bigint() - startedHr) / 10_000) / 100;
    const response: ParquetWorkerResponse = {
      id: msg.id,
      ok: true,
      files,
      encodeMs,
    };
    parentPort!.postMessage(response);
  } catch (err) {
    const response: ParquetWorkerResponse = {
      id: msg.id,
      ok: false,
      error: err instanceof Error ? err.message : String(err),
    };
    parentPort!.postMessage(response);
  }
});
