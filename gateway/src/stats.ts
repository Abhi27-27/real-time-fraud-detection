/** Numbers printed every few seconds: throughput, block rate and latency percentiles (p50 / p95 / p99). */
export class Stats {
  scored = 0;
  blocked = 0;
  chargebacks = 0;
  unknownChargebacks = 0;
  replays = 0;
  deadLettered = 0;
  private window: number[] = []; // gateway time per payment (ms) since the last report
  private eventAge: number[] = []; // time from "payment put on Kafka" to "decision stored" (ms)
  private lastScored = 0;
  private lastTime = Date.now();

  record(latencyMs: number, ageMs: number | null) {
    this.window.push(latencyMs);
    if (ageMs !== null) this.eventAge.push(ageMs);
  }

  static percentile(sorted: number[], p: number) {
    if (!sorted.length) return NaN;
    return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
  }

  report(extra = ""): string {
    const now = Date.now();
    const rate = ((this.scored - this.lastScored) * 1000) / Math.max(now - this.lastTime, 1);
    const lat = [...this.window].sort((a, b) => a - b);
    const age = [...this.eventAge].sort((a, b) => a - b);
    const p = (xs: number[], q: number) => Stats.percentile(xs, q).toFixed(1);
    const blockPct = this.scored ? ((100 * this.blocked) / this.scored).toFixed(2) : "0.00";
    const line =
      `${this.scored.toLocaleString()} scored (${rate.toFixed(0)}/s) | BLOCK ${blockPct}% | ` +
      (lat.length ? `gateway p50 ${p(lat, 50)} ms p95 ${p(lat, 95)} ms p99 ${p(lat, 99)} ms | ` : "") +
      (age.length ? `Kafka->decision p50 ${p(age, 50)} ms | ` : "") +
      `chargebacks ${this.chargebacks.toLocaleString()} | replays skipped ${this.replays}` + extra;
    this.window = [];
    this.eventAge = [];
    this.lastScored = this.scored;
    this.lastTime = now;
    return line;
  }
}
