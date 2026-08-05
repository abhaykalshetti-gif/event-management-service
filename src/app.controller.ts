import { Controller, Get } from '@nestjs/common';
import { AppService } from './app.service';
import { CacheService } from './cache/cache.service';

@Controller()
export class AppController {
  constructor(
    private readonly appService: AppService,
    private readonly cacheService: CacheService,
  ) {}

  @Get()
  getWelcome(): string {
    return this.appService.getWelcomeMessage();
  }

  // Informational only - cache health never fails the health check.
  @Get('health')
  getHealth() {
    return {
      status: 'ok',
      cache: this.cacheService.getHealth(),
    };
  }
}
