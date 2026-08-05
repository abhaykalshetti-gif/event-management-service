import { Injectable, OnModuleDestroy } from '@nestjs/common';
import { LoggerWinston } from 'src/common/logger/logger.util';
import { CacheMetricEvent } from './cache.types';
import { namespaceFamily } from './cache.util';

type Counters = Record<CacheMetricEvent, number>;

function emptyCounters(): Counters {
  return { hit: 0, miss: 0, error: 0, bypass: 0 };
}

@Injectable()
export class CacheMetrics implements OnModuleDestroy {
  private readonly counters = new Map<string, Counters>();
  private timer: NodeJS.Timeout | undefined;

  record(namespace: string, event: CacheMetricEvent): void {
    const family = namespaceFamily(namespace);
    const counters = this.counters.get(family) ?? emptyCounters();
    counters[event] += 1;
    this.counters.set(family, counters);
  }

  snapshot(): Record<string, Counters> {
    const out: Record<string, Counters> = {};
    for (const [family, counters] of this.counters.entries()) {
      out[family] = { ...counters };
    }
    return out;
  }

  startLogging(intervalMs: number): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      const snapshot = this.snapshot();
      if (Object.keys(snapshot).length === 0) return;
      LoggerWinston.log(
        `cache metrics ${JSON.stringify(snapshot)}`,
        'CacheMetrics',
      );
    }, intervalMs);
    this.timer.unref?.();
  }

  onModuleDestroy() {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }
}
