import { Global, Module } from '@nestjs/common';
import { CacheService } from './cache.service';
import { CacheMetrics } from './cache.metrics';

// Global so every feature module can inject CacheService without importing
// CacheModule explicitly. This replaces any ad-hoc CACHE_MANAGER usage -
// application code must never talk to Redis/Keyv directly.
@Global()
@Module({
  providers: [CacheService, CacheMetrics],
  exports: [CacheService],
})
export class CacheModule {}
