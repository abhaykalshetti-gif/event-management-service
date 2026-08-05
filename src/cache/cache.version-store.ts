import { createClient, RedisClientType } from '@redis/client';

export interface VersionStore {
  incr(key: string): Promise<number>;
  mget(keys: string[]): Promise<(number | null)[]>;
  connect?(): Promise<void>;
  disconnect?(): Promise<void>;
}

// Per-process, per-pod counters. An INCR on one pod does not invalidate
// another - only safe for single-process dev.
export class MemoryVersionStore implements VersionStore {
  private readonly versions = new Map<string, number>();

  async incr(key: string): Promise<number> {
    const next = (this.versions.get(key) ?? 1) + 1;
    this.versions.set(key, next);
    return next;
  }

  async mget(keys: string[]): Promise<(number | null)[]> {
    return keys.map((key) => this.versions.get(key) ?? null);
  }
}

// Raw redis client (not Keyv) so counter keys and value keys share the same
// `${prefix}:...` keyspace - see cache.service.ts for the split-keyspace fix.
export class RedisVersionStore implements VersionStore {
  readonly client: RedisClientType;

  constructor(url: string) {
    this.client = createClient({ url }) as RedisClientType;
  }

  async connect(): Promise<void> {
    if (!this.client.isOpen) {
      await this.client.connect();
    }
  }

  async incr(key: string): Promise<number> {
    return this.client.incr(key);
  }

  async mget(keys: string[]): Promise<(number | null)[]> {
    const values = await this.client.mGet(keys);
    return values.map((v) => (v === null ? null : Number(v)));
  }

  async disconnect(): Promise<void> {
    if (this.client.isOpen) {
      await this.client.disconnect();
    }
  }
}
