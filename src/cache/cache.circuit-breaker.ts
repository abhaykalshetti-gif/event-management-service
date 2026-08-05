// After `failureThreshold` consecutive op failures the breaker opens and
// every op is skipped (treated as bypass, not error) for `cooldownMs`, so a
// dead Redis adds no latency to the request path.
export class CircuitBreaker {
  private consecutiveFailures = 0;
  private openedAt = 0;

  constructor(
    private readonly failureThreshold: number,
    private readonly cooldownMs: number,
  ) {}

  isOpen(): boolean {
    if (this.openedAt === 0) return false;
    if (Date.now() - this.openedAt >= this.cooldownMs) {
      // Cooldown elapsed: half-open, let the next op decide the new state.
      this.openedAt = 0;
      this.consecutiveFailures = 0;
      return false;
    }
    return true;
  }

  recordSuccess(): void {
    this.consecutiveFailures = 0;
    this.openedAt = 0;
  }

  recordFailure(): void {
    this.consecutiveFailures += 1;
    if (this.consecutiveFailures >= this.failureThreshold) {
      this.openedAt = Date.now();
    }
  }
}
