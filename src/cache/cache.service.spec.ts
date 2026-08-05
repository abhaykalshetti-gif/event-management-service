import { ConfigService } from '@nestjs/config';
import { CacheService } from './cache.service';
import { CacheMetrics } from './cache.metrics';

function makeService(env: Record<string, string>) {
  const configService = {
    get: (key: string) => env[key],
  } as unknown as ConfigService;
  return new CacheService(configService, new CacheMetrics());
}

describe('CacheService', () => {
  describe('CACHE_ENABLED=false', () => {
    it('is a pure pass-through: loader always runs, invalidate is a no-op', async () => {
      const service = makeService({ CACHE_ENABLED: 'false' });
      await service.onModuleInit();

      const loader = jest.fn().mockResolvedValue({ value: 1 });
      await service.getOrLoad({
        namespace: 'eventlist',
        key: 'k',
        ttlSeconds: 60,
        loader,
      });
      await service.getOrLoad({
        namespace: 'eventlist',
        key: 'k',
        ttlSeconds: 60,
        loader,
      });

      expect(loader).toHaveBeenCalledTimes(2);
      await expect(
        service.invalidate('eventlist'),
      ).resolves.toBeUndefined();
    });
  });

  describe('CACHE_ENABLED=true, memory provider', () => {
    it('miss then hit on the second read', async () => {
      const service = makeService({
        CACHE_ENABLED: 'true',
        CACHE_PROVIDER: 'memory',
      });
      await service.onModuleInit();

      const loader = jest.fn().mockResolvedValue({ value: 'events' });

      const first = await service.getOrLoad({
        namespace: 'eventlist',
        key: 'filters-hash',
        ttlSeconds: 60,
        loader,
      });
      const second = await service.getOrLoad({
        namespace: 'eventlist',
        key: 'filters-hash',
        ttlSeconds: 60,
        loader,
      });

      expect(first).toEqual({ value: 'events' });
      expect(second).toEqual({ value: 'events' });
      expect(loader).toHaveBeenCalledTimes(1);

      const snapshot = service.getHealth().counters;
      expect(snapshot.eventlist).toEqual({
        hit: 1,
        miss: 1,
        error: 0,
        bypass: 0,
      });
    });

    it('write invalidates: next read after invalidate is a fresh miss', async () => {
      const service = makeService({
        CACHE_ENABLED: 'true',
        CACHE_PROVIDER: 'memory',
      });
      await service.onModuleInit();

      const loader = jest
        .fn()
        .mockResolvedValueOnce({ value: 'v1' })
        .mockResolvedValueOnce({ value: 'v2' });

      const first = await service.getOrLoad({
        namespace: 'eventlist',
        key: 'filters-hash',
        ttlSeconds: 60,
        loader,
      });
      expect(first).toEqual({ value: 'v1' });

      await service.invalidate('eventlist', 'test');

      const second = await service.getOrLoad({
        namespace: 'eventlist',
        key: 'filters-hash',
        ttlSeconds: 60,
        loader,
      });
      expect(second).toEqual({ value: 'v2' });
      expect(loader).toHaveBeenCalledTimes(2);
    });

    it('never caches null, undefined, false, or an empty array', async () => {
      const service = makeService({
        CACHE_ENABLED: 'true',
        CACHE_PROVIDER: 'memory',
      });
      await service.onModuleInit();

      for (const emptyValue of [null, undefined, false, []]) {
        const loader = jest.fn().mockResolvedValue(emptyValue);
        await service.getOrLoad({
          namespace: 'eventlist',
          key: `empty-${String(emptyValue)}`,
          ttlSeconds: 60,
          loader,
        });
        await service.getOrLoad({
          namespace: 'eventlist',
          key: `empty-${String(emptyValue)}`,
          ttlSeconds: 60,
          loader,
        });
        expect(loader).toHaveBeenCalledTimes(2); // both calls are misses
      }
    });
  });

  describe('Redis-down passthrough', () => {
    it('a failing version store degrades to loader-on-every-call without throwing', async () => {
      const service = makeService({
        CACHE_ENABLED: 'true',
        CACHE_PROVIDER: 'memory',
      });
      await service.onModuleInit();

      // Simulate Redis being unreachable by swapping in a store whose ops
      // always reject - CacheService must never surface that to the caller.
      (service as any).versionStore = {
        incr: () => Promise.reject(new Error('ECONNREFUSED')),
        mget: () => Promise.reject(new Error('ECONNREFUSED')),
      };

      const loader = jest.fn().mockResolvedValue({ value: 'from-db' });
      const result = await service.getOrLoad({
        namespace: 'eventlist',
        key: 'k',
        ttlSeconds: 60,
        loader,
      });

      expect(result).toEqual({ value: 'from-db' });
      expect(loader).toHaveBeenCalledTimes(1);
      expect(service.getHealth().counters.eventlist.error).toBeGreaterThan(0);
    });

    it('opens the circuit breaker after consecutive failures and bypasses without attempting redis', async () => {
      const service = makeService({
        CACHE_ENABLED: 'true',
        CACHE_PROVIDER: 'memory',
        CACHE_CB_FAILURES: '2',
        CACHE_CB_COOLDOWN_MS: '30000',
      });
      await service.onModuleInit();

      const mget = jest.fn().mockRejectedValue(new Error('down'));
      (service as any).versionStore = { incr: jest.fn(), mget };

      const loader = jest.fn().mockResolvedValue({ value: 1 });
      await service.getOrLoad({ namespace: 'eventlist', key: 'a', ttlSeconds: 60, loader });
      await service.getOrLoad({ namespace: 'eventlist', key: 'b', ttlSeconds: 60, loader });
      // Breaker should now be open; a third call must not touch mget again.
      await service.getOrLoad({ namespace: 'eventlist', key: 'c', ttlSeconds: 60, loader });

      expect(mget).toHaveBeenCalledTimes(2);
      expect(loader).toHaveBeenCalledTimes(3);
      expect(service.getHealth().counters.eventlist.bypass).toBeGreaterThan(0);
    });
  });

  describe('CACHE_DISABLED_NAMESPACES', () => {
    it('bypasses reads for the disabled namespace but invalidation still fires', async () => {
      const service = makeService({
        CACHE_ENABLED: 'true',
        CACHE_PROVIDER: 'memory',
        CACHE_DISABLED_NAMESPACES: 'eventlist',
      });
      await service.onModuleInit();

      const loader = jest.fn().mockResolvedValue({ value: 1 });
      await service.getOrLoad({ namespace: 'eventlist', key: 'a', ttlSeconds: 60, loader });
      await service.getOrLoad({ namespace: 'eventlist', key: 'a', ttlSeconds: 60, loader });

      expect(loader).toHaveBeenCalledTimes(2);
      expect(service.getHealth().counters.eventlist.bypass).toBe(2);

      const incrSpy = jest.spyOn(service as any, 'executeOp');
      await service.invalidate('eventlist');
      expect(incrSpy).toHaveBeenCalled();
    });
  });
});
