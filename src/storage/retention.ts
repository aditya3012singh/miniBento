import fs from 'node:fs/promises';
import path from 'node:path';

export interface RetentionPolicy {
  /** Maximum total bytes across all .parquet files (0 = unlimited). */
  maxDiskBytes: number;
  /** Delete date partitions older than this many hours (0 = disabled). */
  retentionHours: number;
}

export interface RetentionResult {
  filesDeleted: number;
  bytesDeleted: number;
  remainingBytes: number;
}

interface ParquetEntry {
  filePath: string;
  size: number;
  mtimeMs: number;
  partitionDateMs: number | null;
}

const DATE_DIR_RE = /date=(\d{4}-\d{2}-\d{2})/;

async function collectParquetEntries(dir: string): Promise<ParquetEntry[]> {
  const entries: ParquetEntry[] = [];
  let dirItems;
  try {
    dirItems = await fs.readdir(dir, { withFileTypes: true });
  } catch {
    return entries;
  }

  for (const item of dirItems) {
    const full = path.join(dir, item.name);
    if (item.isDirectory()) {
      entries.push(...(await collectParquetEntries(full)));
    } else if (
      item.isFile() &&
      item.name.endsWith('.parquet') &&
      !item.name.startsWith('.')
    ) {
      try {
        const stat = await fs.stat(full);
        const match = DATE_DIR_RE.exec(full.replace(/\\/g, '/'));
        const partitionDateMs = match?.[1]
          ? Date.parse(`${match[1]}T23:59:59.999Z`)
          : null;
        entries.push({
          filePath: full,
          size: stat.size,
          mtimeMs: stat.mtimeMs,
          partitionDateMs:
            partitionDateMs !== null && !Number.isNaN(partitionDateMs)
              ? partitionDateMs
              : null,
        });
      } catch {
        // Ignore vanished file
      }
    }
  }
  return entries;
}

async function removeEmptyDirs(dir: string, rootDir: string): Promise<void> {
  if (path.resolve(dir) === path.resolve(rootDir)) return;
  try {
    const items = await fs.readdir(dir);
    if (items.length === 0) {
      await fs.rmdir(dir);
      await removeEmptyDirs(path.dirname(dir), rootDir);
    }
  } catch {
    // Ignore errors removing non-empty/missing directories
  }
}

/**
 * Enforce age-based (retentionHours) and size-based (maxDiskBytes) limits on
 * archived Parquet files. Deletes oldest files first and cleans up empty
 * Hive partition directories so local disks never fill up unexpectedly.
 */
export async function pruneParquetStorage(
  dataDir: string,
  policy: RetentionPolicy,
  nowMs: number = Date.now(),
): Promise<RetentionResult> {
  if (policy.maxDiskBytes <= 0 && policy.retentionHours <= 0) {
    return { filesDeleted: 0, bytesDeleted: 0, remainingBytes: -1 };
  }

  const entries = await collectParquetEntries(dataDir);
  if (entries.length === 0) {
    return { filesDeleted: 0, bytesDeleted: 0, remainingBytes: 0 };
  }

  // Sort oldest first (by partition date if available, otherwise file mtime)
  entries.sort((a, b) => {
    const aKey = a.partitionDateMs ?? a.mtimeMs;
    const bKey = b.partitionDateMs ?? b.mtimeMs;
    return aKey - bKey || a.mtimeMs - b.mtimeMs;
  });

  const cutoffMs =
    policy.retentionHours > 0
      ? nowMs - policy.retentionHours * 3_600_000
      : null;

  let totalBytes = entries.reduce((acc, e) => acc + e.size, 0);
  let filesDeleted = 0;
  let bytesDeleted = 0;

  for (const entry of entries) {
    const isExpired =
      cutoffMs !== null &&
      (entry.partitionDateMs ?? entry.mtimeMs) < cutoffMs;
    const isOverCap =
      policy.maxDiskBytes > 0 && totalBytes > policy.maxDiskBytes;

    if (!isExpired && !isOverCap) continue;

    try {
      await fs.unlink(entry.filePath);
      filesDeleted++;
      bytesDeleted += entry.size;
      totalBytes -= entry.size;
      await removeEmptyDirs(path.dirname(entry.filePath), dataDir);
    } catch {
      // Ignore already-deleted files
    }
  }

  return {
    filesDeleted,
    bytesDeleted,
    remainingBytes: totalBytes,
  };
}
