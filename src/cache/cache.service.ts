import {
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import Keyv from 'keyv';
import KeyvRedis from '@keyv/redis';
import { LoggerWinston } from 'src/common/logger/logger.util';
import { buildCacheConfig } from './cache.config';
import { CircuitBreaker } from './cache.circuit-breaker';
import { CacheMetrics } from './cache.metrics';
import {
  MemoryVersionStore,
  RedisVersionStore,
  VersionStore,
} from './cache.version-store';
import {
  BulkGetOrLoadParams,
  CacheHealth,
  CacheModuleConfig,
  GetOrLoadParams,
} from './cache.types';
import { isCacheable, namespaceFamily } from './cache.util';

const FAILED = Symbol('cache-op-failed');

@Injectable()
export class CacheService implements OnModuleInit, OnApplicationShutdown {
  readonly config: CacheModuleConfig;
  private store: Keyv;
  private versionStore: VersionStore;
  private breaker: CircuitBreaker;
  private redisConfigured = false;

  constructor(
    configService: ConfigService,
    private readonly metrics: CacheMetrics,
  ) {
    this.config = buildCacheConfig(configService);
    this.breaker = new CircuitBreaker(
      this.config.cbFailures,
      this.config.cbCooldownMs,
    );
  }

  async onModuleInit(): Promise<void> {
    if (!this.config.enabled) {
      return;
    }

    if (this.config.provider === 'redis' && this.config.redisUrl) {
      const versionStore = new RedisVersionStore(this.config.redisUrl);
      try {
        await versionStore.connect();
        this.redisConfigured = true;
      } catch (error) {
        LoggerWinston.error(
          'Redis cache connection failed, continuing degraded (loader fallback on every op)',
          error?.message,
          'CacheService',
        );
      }
      this.versionStore = versionStore;
      // Reuse the same connection for the value store so both counters and
      // values live under the identical `${keyPrefix}:...` keyspace - fixes
      // the Keyv double-prefix hazard (see README §6.1 of the caching plan).
      this.store = new Keyv(new KeyvRedis(versionStore.client as any), {
        namespace: undefined,
      });
      this.store.on('error', (error) =>
        LoggerWinston.error(
          'Cache store error',
          error?.message,
          'CacheService',
        ),
      );
    } else {
      if (this.config.provider === 'redis' && !this.config.redisUrl) {
        LoggerWinston.error(
          'CACHE_PROVIDER=redis but REDIS_URL is empty, falling back to memory',
          undefined,
          'CacheService',
        );
      }
      this.versionStore = new MemoryVersionStore();
      this.store = new Keyv();
    }

    this.metrics.startLogging(this.config.metricsIntervalMs);
  }

  async onApplicationShutdown(): Promise<void> {
    if (!this.versionStore?.disconnect) return;
    await Promise.race([
      this.versionStore.disconnect(),
      new Promise<void>((resolve) => setTimeout(resolve, 3000)),
    ]).catch(() =>
      LoggerWinston.error(
        'Timed out disconnecting Redis cache client during shutdown',
        undefined,
        'CacheService',
      ),
    );
  }

  private counterKey(namespace: string): string {
    return `${this.config.keyPrefix}:v:${namespace}`;
  }

  private valueKey(namespace: string, version: number, key: string): string {
    return `${this.config.keyPrefix}:${namespace}:v${version}:${key}`;
  }

  private isNamespaceCacheable(namespace: string): boolean {
    if (this.config.disabledNamespaces.length === 0) return true;
    const family = namespaceFamily(namespace);
    return !(
      this.config.disabledNamespaces.includes(namespace) ||
      this.config.disabledNamespaces.includes(family)
    );
  }

  // Wraps every Redis-touching op with a per-op timeout and feeds the
  // circuit breaker. Any failure is treated as a miss by the caller - the
  // loader runs and the request still succeeds.
  private async executeOp<T>(op: () => Promise<T>): Promise<T | typeof FAILED> {
    try {
      const result = await Promise.race([
        op(),
        new Promise<typeof FAILED>((_, reject) =>
          setTimeout(
            () => reject(new Error('cache op timeout')),
            this.config.opTimeoutMs,
          ),
        ),
      ]);
      this.breaker.recordSuccess();
      return result;
    } catch (error) {
      this.breaker.recordFailure();
      return FAILED;
    }
  }

  async getOrLoad<T>({
    namespace,
    key,
    dependsOn = [],
    ttlSeconds,
    loader,
  }: GetOrLoadParams<T>): Promise<T> {
    if (!this.config.enabled) {
      return loader();
    }

    if (!this.isNamespaceCacheable(namespace)) {
      this.metrics.record(namespace, 'bypass');
      return loader();
    }

    if (this.breaker.isOpen()) {
      this.metrics.record(namespace, 'bypass');
      return loader();
    }

    const namespaces = [namespace, ...dependsOn];
    const counterKeys = namespaces.map((ns) => this.counterKey(ns));
    const versions = await this.executeOp(() =>
      this.versionStore.mget(counterKeys),
    );

    if (versions === FAILED) {
      this.metrics.record(namespace, 'error');
      return loader();
    }

    const [nsVersion, ...depVersions] = versions.map((v) => v ?? 1);
    const depSuffix = depVersions.map((v) => `dv${v}`).join(':');
    const entryKey = this.valueKey(
      namespace,
      nsVersion,
      depSuffix ? `${depSuffix}:${key}` : key,
    );

    const cached = await this.executeOp(() => this.store.get(entryKey));

    if (cached === FAILED) {
      this.metrics.record(namespace, 'error');
      return loader();
    }

    if (cached !== undefined) {
      this.metrics.record(namespace, 'hit');
      return cached as T;
    }

    this.metrics.record(namespace, 'miss');
    const result = await loader();

    if (isCacheable(result)) {
      await this.executeOp(() =>
        this.store.set(entryKey, result, ttlSeconds * 1000),
      );
    }

    return result;
  }

  async bulkGetOrLoad<TId, T>({
    ids,
    namespaceFor,
    key = () => 'item',
    dependsOn = () => [],
    ttlSeconds,
    loader,
  }: BulkGetOrLoadParams<TId, T>): Promise<Map<TId, T>> {
    const result = new Map<TId, T>();
    if (ids.length === 0) return result;

    if (
      !this.config.enabled ||
      this.breaker.isOpen() ||
      !ids.some((id) => this.isNamespaceCacheable(namespaceFor(id)))
    ) {
      if (this.config.enabled) {
        ids.forEach((id) => this.metrics.record(namespaceFor(id), 'bypass'));
      }
      return loader(ids);
    }

    const perId = ids.map((id) => ({
      id,
      namespace: namespaceFor(id),
      dependsOn: dependsOn(id),
      key: key(id),
    }));

    const allCounterKeys = Array.from(
      new Set(
        perId.flatMap((p) => [p.namespace, ...p.dependsOn]).map((ns) => this.counterKey(ns)),
      ),
    );

    // Round-trip 1: fetch every version counter in one MGET.
    const versions = await this.executeOp(() =>
      this.versionStore.mget(allCounterKeys),
    );

    if (versions === FAILED) {
      ids.forEach((id) => this.metrics.record(namespaceFor(id), 'error'));
      return loader(ids);
    }

    const versionByCounterKey = new Map<string, number>();
    allCounterKeys.forEach((ck, i) => versionByCounterKey.set(ck, versions[i] ?? 1));

    const entries = perId.map((p) => {
      const nsVersion = versionByCounterKey.get(this.counterKey(p.namespace)) ?? 1;
      const depSuffix = p.dependsOn
        .map((d) => `dv${versionByCounterKey.get(this.counterKey(d)) ?? 1}`)
        .join(':');
      return {
        ...p,
        entryKey: this.valueKey(
          p.namespace,
          nsVersion,
          depSuffix ? `${depSuffix}:${p.key}` : p.key,
        ),
      };
    });

    // Round-trip 2: fetch every value key in one MGET.
    const cachedValues = await this.executeOp(() =>
      this.store.get(entries.map((e) => e.entryKey)),
    );

    const missingIds: TId[] = [];
    if (cachedValues === FAILED) {
      entries.forEach((e) => this.metrics.record(e.namespace, 'error'));
      missingIds.push(...ids);
    } else {
      const values = cachedValues as unknown[];
      entries.forEach((e, i) => {
        const value = values[i];
        if (value !== undefined) {
          this.metrics.record(e.namespace, 'hit');
          result.set(e.id, value as T);
        } else {
          this.metrics.record(e.namespace, 'miss');
          missingIds.push(e.id);
        }
      });
    }

    if (missingIds.length > 0) {
      const loaded = await loader(missingIds);
      const entryById = new Map(entries.map((e) => [e.id, e]));
      await Promise.all(
        Array.from(loaded.entries()).map(async ([id, value]) => {
          result.set(id, value);
          const entry = entryById.get(id);
          if (entry && isCacheable(value)) {
            await this.executeOp(() =>
              this.store.set(entry.entryKey, value, ttlSeconds * 1000),
            );
          }
        }),
      );
    }

    return result;
  }

  async invalidate(
    namespace: string | string[],
    caller = 'unknown',
  ): Promise<void> {
    if (!this.config.enabled) {
      return;
    }
    const namespaces = Array.isArray(namespace) ? namespace : [namespace];
    await Promise.all(
      namespaces.map(async (ns) => {
        const version = await this.executeOp(() =>
          this.versionStore.incr(this.counterKey(ns)),
        );
        if (version === FAILED) {
          this.metrics.record(ns, 'error');
          return;
        }
        LoggerWinston.debug(
          `cache INCR ns=${ns} v=${version} caller=${caller}`,
          'CacheService',
        );
      }),
    );
  }

  getHealth(): CacheHealth {
    let redis: CacheHealth['redis'] = 'not-configured';
    if (!this.config.enabled) {
      redis = 'disabled';
    } else if (this.config.provider === 'redis') {
      redis = this.redisConfigured && !this.breaker.isOpen() ? 'ok' : 'unreachable';
    }
    return {
      redis,
      disabledNamespaces: this.config.disabledNamespaces,
      counters: this.metrics.snapshot(),
    };
  }
}
