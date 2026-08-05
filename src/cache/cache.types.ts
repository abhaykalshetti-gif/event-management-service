export type CacheProvider = 'memory' | 'redis';

export interface CacheModuleConfig {
  enabled: boolean;
  provider: CacheProvider;
  redisUrl?: string;
  keyPrefix: string;
  disabledNamespaces: string[];
  opTimeoutMs: number;
  cbFailures: number;
  cbCooldownMs: number;
  metricsIntervalMs: number;
}

export interface GetOrLoadParams<T> {
  namespace: string;
  key: string;
  dependsOn?: string[];
  ttlSeconds: number;
  loader: () => Promise<T>;
}

export interface BulkGetOrLoadParams<TId, T> {
  ids: TId[];
  namespaceFor: (id: TId) => string;
  key?: (id: TId) => string;
  dependsOn?: (id: TId) => string[];
  ttlSeconds: number;
  loader: (missingIds: TId[]) => Promise<Map<TId, T>>;
}

export type CacheMetricEvent = 'hit' | 'miss' | 'error' | 'bypass';

export type RedisHealth = 'ok' | 'unreachable' | 'not-configured' | 'disabled';

export interface CacheHealth {
  redis: RedisHealth;
  disabledNamespaces: string[];
  counters: Record<string, Record<CacheMetricEvent, number>>;
}
