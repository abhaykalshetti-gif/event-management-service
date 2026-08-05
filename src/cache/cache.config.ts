import { ConfigService } from '@nestjs/config';
import { CacheModuleConfig } from './cache.types';

export function buildCacheConfig(
  configService: ConfigService,
): CacheModuleConfig {
  const provider = (
    configService.get<string>('CACHE_PROVIDER') || 'memory'
  ).toLowerCase() as CacheModuleConfig['provider'];

  const disabledNamespaces = (
    configService.get<string>('CACHE_DISABLED_NAMESPACES') || ''
  )
    .split(',')
    .map((ns) => ns.trim())
    .filter((ns) => ns.length > 0);

  return {
    enabled:
      (configService.get<string>('CACHE_ENABLED') || 'false').toLowerCase() ===
      'true',
    provider,
    redisUrl: configService.get<string>('REDIS_URL') || undefined,
    keyPrefix: configService.get<string>('CACHE_KEY_PREFIX') || 'ems',
    disabledNamespaces,
    opTimeoutMs: Number(configService.get('CACHE_OP_TIMEOUT_MS')) || 150,
    cbFailures: Number(configService.get('CACHE_CB_FAILURES')) || 5,
    cbCooldownMs: Number(configService.get('CACHE_CB_COOLDOWN_MS')) || 30000,
    metricsIntervalMs:
      Number(configService.get('CACHE_METRICS_INTERVAL_MS')) || 60000,
  };
}
