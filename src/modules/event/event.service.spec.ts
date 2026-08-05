import { ConfigService } from '@nestjs/config';
import { EventService } from './event.service';
import { CacheService } from '../../cache/cache.service';
import { CacheMetrics } from '../../cache/cache.metrics';

function mockResponse() {
  const res: any = {};
  res.status = jest.fn().mockReturnValue(res);
  res.json = jest.fn().mockReturnValue(res);
  return res;
}

function makeCacheService(enabled: boolean) {
  const configService = {
    get: (key: string) =>
      key === 'CACHE_ENABLED' ? String(enabled) : undefined,
  } as unknown as ConfigService;
  return new CacheService(configService, new CacheMetrics());
}

describe('EventService caching (getEvents / eventlist)', () => {
  let service: EventService;
  let cacheService: CacheService;
  let eventRepetitionRepository: { query: jest.Mock };

  const row = {
    total_count: '1',
    endDateTime: new Date(Date.now() + 86400000).toISOString(),
  };

  beforeEach(async () => {
    cacheService = makeCacheService(true);
    await cacheService.onModuleInit();

    eventRepetitionRepository = { query: jest.fn().mockResolvedValue([row]) };

    const configService = {
      get: (key: string) =>
        key === 'EVENT_CREATION_LIMIT' ? 100 : key === 'TIMEZONE' ? 'UTC' : undefined,
    } as unknown as ConfigService;

    service = new EventService(
      {} as any, // eventRepository
      {} as any, // eventDetailRepository
      eventRepetitionRepository as any,
      {} as any, // attendeesService
      configService,
      { publishTrackingEvent: jest.fn() } as any, // kafkaService
      cacheService,
    );
  });

  it('hit: identical filters on the second call do not touch the DB again', async () => {
    const requestBody = { filters: { status: ['live'] }, limit: 10, offset: 0 };

    await service.getEvents(mockResponse(), requestBody, 'user-1');
    await service.getEvents(mockResponse(), requestBody, 'user-1');

    expect(eventRepetitionRepository.query).toHaveBeenCalledTimes(1);
    expect(cacheService.getHealth().counters.eventlist).toMatchObject({
      hit: 1,
      miss: 1,
    });
  });

  it('miss: different filters produce a distinct cache key and hit the DB again', async () => {
    await service.getEvents(
      mockResponse(),
      { filters: { status: ['live'] }, limit: 10, offset: 0 },
      'user-1',
    );
    await service.getEvents(
      mockResponse(),
      { filters: { status: ['archived'] }, limit: 10, offset: 0 },
      'user-1',
    );

    expect(eventRepetitionRepository.query).toHaveBeenCalledTimes(2);
  });

  it('write-then-fresh: invalidating eventlist forces the next read to miss', async () => {
    const requestBody = { filters: { status: ['live'] }, limit: 10, offset: 0 };

    await service.getEvents(mockResponse(), requestBody, 'user-1');
    expect(eventRepetitionRepository.query).toHaveBeenCalledTimes(1);

    // Simulates the invalidation a create/update hook fires after commit.
    await cacheService.invalidate('eventlist', 'test');

    await service.getEvents(mockResponse(), requestBody, 'user-1');
    expect(eventRepetitionRepository.query).toHaveBeenCalledTimes(2);
  });

  it('CACHE_ENABLED=false: every call is a pass-through to the DB', async () => {
    cacheService = makeCacheService(false);
    await cacheService.onModuleInit();
    service = new EventService(
      {} as any,
      {} as any,
      eventRepetitionRepository as any,
      {} as any,
      {
        get: (key: string) =>
          key === 'EVENT_CREATION_LIMIT' ? 100 : key === 'TIMEZONE' ? 'UTC' : undefined,
      } as unknown as ConfigService,
      { publishTrackingEvent: jest.fn() } as any,
      cacheService,
    );

    const requestBody = { filters: { status: ['live'] }, limit: 10, offset: 0 };
    await service.getEvents(mockResponse(), requestBody, 'user-1');
    await service.getEvents(mockResponse(), requestBody, 'user-1');

    expect(eventRepetitionRepository.query).toHaveBeenCalledTimes(2);
  });

  it('redis-down: a failing version store still serves the request from the DB', async () => {
    (cacheService as any).versionStore = {
      incr: () => Promise.reject(new Error('down')),
      mget: () => Promise.reject(new Error('down')),
    };

    const requestBody = { filters: { status: ['live'] }, limit: 10, offset: 0 };
    const res = mockResponse();
    await expect(
      service.getEvents(res, requestBody, 'user-1'),
    ).resolves.toBeDefined();
    expect(res.status).toHaveBeenCalledWith(200);
  });
});
