/**
 * Bounded FIFO deduplication cache keyed by "<VENUE>:<trade_id>".
 * Prevents duplicate emissions across WebSocket reconnects or overlapping
 * snapshots without unbounded heap growth.
 */
export class TradeDeduplicator {
  private readonly seen = new Set<string>();
  private readonly order: string[];
  private head = 0;
  private sizeCount = 0;

  constructor(private readonly maxEntries: number = 50_000) {
    this.order = new Array<string>(maxEntries);
  }

  /**
   * Returns true if the key has NOT been seen before (and records it).
   * Returns false if the key is a duplicate.
   */
  markIfNew(key: string): boolean {
    if (this.seen.has(key)) {
      return false;
    }

    if (this.sizeCount === this.maxEntries) {
      const evicted = this.order[this.head];
      if (evicted !== undefined) {
        this.seen.delete(evicted);
      }
      this.order[this.head] = key;
      this.head = (this.head + 1) % this.maxEntries;
    } else {
      const insertIdx = (this.head + this.sizeCount) % this.maxEntries;
      this.order[insertIdx] = key;
      this.sizeCount++;
    }

    this.seen.add(key);
    return true;
  }

  clear(): void {
    this.seen.clear();
    this.head = 0;
    this.sizeCount = 0;
  }
}
