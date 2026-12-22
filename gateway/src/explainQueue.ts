/**
 * Background work for "why was this blocked?" (/explain takes ~0.5 s, too slow for the decision path).
 * A few jobs run at once; if the queue is full we skip the job instead of slowing down payments
 * (this is called backpressure). Skipped payments can be explained later on demand.
 */
export class ExplainQueue {
  private queue: (() => Promise<void>)[] = [];
  private running = 0;
  done = 0;
  skipped = 0;
  failed = 0;
  private lastError = "";

  constructor(private parallel: number, private maxQueued: number) {}

  get waiting() {
    return this.queue.length;
  }

  push(job: () => Promise<void>): boolean {
    if (this.queue.length >= this.maxQueued) {
      this.skipped++;
      return false;
    }
    this.queue.push(job);
    this.next();
    return true;
  }

  private next() {
    while (this.running < this.parallel && this.queue.length) {
      const job = this.queue.shift()!;
      this.running++;
      job()
        .then(() => this.done++)
        .catch((e: Error) => {
          this.failed++;
          if (e.message !== this.lastError) console.warn(`[explain] failed: ${(this.lastError = e.message)}`);
        })
        .finally(() => {
          this.running--;
          this.next();
        });
    }
  }

  /** Wait until all queued jobs finish (used when shutting down). */
  async drain(timeoutMs: number) {
    const end = Date.now() + timeoutMs;
    while ((this.running || this.queue.length) && Date.now() < end) await new Promise((r) => setTimeout(r, 50));
  }
}
