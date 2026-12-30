/**
 * Byte- and message-level usage metering tracker (inspired by Databento's
 * usage-based billing model). Tracks consumption per API key and per channel.
 */
export type DeliveryChannel =
  | 'live_ws'
  | 'replay_ws'
  | 'candles_json'
  | 'export_parquet'
  | 'export_csv'
  | 'export_jsonl';

export interface UsageBucket {
  bytesServed: number;
  messagesServed: number;
  requests: number;
  estimatedCostUsd: number;
  byChannel: Partial<Record<DeliveryChannel, { bytes: number; messages: number; requests: number }>>;
  lastActivityAt: string;
}

export class UsageMeter {
  private readonly keys = new Map<string, UsageBucket>();
  private totalBytes = 0;
  private totalMessages = 0;
  private totalRequests = 0;

  constructor(private readonly pricePerGbUsd: number = 2.5) {}

  computeCostUsd(bytes: number): number {
    const gb = bytes / (1024 ** 3);
    return Number((gb * this.pricePerGbUsd).toFixed(8));
  }

  record(
    apiKey: string,
    channel: DeliveryChannel,
    bytes: number,
    messages: number,
    incrementRequest: boolean = true,
  ): void {
    const key = apiKey || 'demo';
    let bucket = this.keys.get(key);
    if (!bucket) {
      bucket = {
        bytesServed: 0,
        messagesServed: 0,
        requests: 0,
        estimatedCostUsd: 0,
        byChannel: {},
        lastActivityAt: new Date().toISOString(),
      };
      this.keys.set(key, bucket);
    }

    bucket.bytesServed += bytes;
    bucket.messagesServed += messages;
    if (incrementRequest) {
      bucket.requests += 1;
      this.totalRequests += 1;
    }
    bucket.estimatedCostUsd = this.computeCostUsd(bucket.bytesServed);
    bucket.lastActivityAt = new Date().toISOString();

    let ch = bucket.byChannel[channel];
    if (!ch) {
      ch = { bytes: 0, messages: 0, requests: 0 };
      bucket.byChannel[channel] = ch;
    }
    ch.bytes += bytes;
    ch.messages += messages;
    if (incrementRequest) ch.requests += 1;

    this.totalBytes += bytes;
    this.totalMessages += messages;
  }

  getSummary(filterApiKey?: string) {
    if (filterApiKey) {
      return {
        pricePerGbUsd: this.pricePerGbUsd,
        apiKey: filterApiKey,
        usage: this.keys.get(filterApiKey) ?? null,
      };
    }

    const perKey: Record<string, UsageBucket> = {};
    for (const [k, v] of this.keys.entries()) {
      perKey[k] = v;
    }

    return {
      pricePerGbUsd: this.pricePerGbUsd,
      totals: {
        bytesServed: this.totalBytes,
        messagesServed: this.totalMessages,
        requests: this.totalRequests,
        estimatedCostUsd: this.computeCostUsd(this.totalBytes),
      },
      perKey,
    };
  }
}
