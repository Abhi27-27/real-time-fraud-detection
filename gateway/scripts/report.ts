/**
 * How is the model doing in "production"? Reads Postgres.
 *
 * Fraud labels arrive 60 days late (chargebacks), so we can only judge payments that are at least
 * 60 days older than the newest one: for those, every fraud has been reported by now.
 *
 *   npm run report
 */
import pg from "pg";
import { config } from "../src/config.js";
import { loadArtifacts } from "../src/artifacts.js";

const delayS = loadArtifacts().ctx.labelDelayS;
const pool = new pg.Pool(config.postgres);
const q = async (sql: string, args: unknown[] = []) => (await pool.query(sql, args)).rows;

const [overall] = await q(`
  SELECT count(*)::int AS scored,
         count(*) FILTER (WHERE decision = 'BLOCK')::int AS blocked,
         percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms) AS p50,
         percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95,
         percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms) AS p99,
         max(event_time_s) AS newest,
         count(reasons)::int AS explained
  FROM decisions`);
if (!overall.scored) {
  console.log("No decisions yet. Is the gateway running and has the simulator sent payments?");
  process.exit(0);
}
const [labels] = await q("SELECT count(*)::int AS n FROM labels");
console.log("=== Live decisions ===");
console.log(`Payments scored:      ${overall.scored.toLocaleString()}`);
console.log(`Blocked:              ${overall.blocked.toLocaleString()} (${((100 * overall.blocked) / overall.scored).toFixed(2)}%)` +
  `, with reasons: ${overall.explained.toLocaleString()}`);
console.log(`Decision time:        p50 ${(+overall.p50).toFixed(2)} ms, p95 ${(+overall.p95).toFixed(2)} ms, p99 ${(+overall.p99).toFixed(2)} ms`);
console.log(`Chargebacks received: ${labels.n.toLocaleString()}`);

const cutoff = Number(overall.newest) - delayS;
const [m] = await q(`
  SELECT count(*)::int AS n,
         count(l.transaction_id)::int AS fraud,
         count(*) FILTER (WHERE d.decision = 'BLOCK' AND l.transaction_id IS NOT NULL)::int AS caught,
         count(*) FILTER (WHERE d.decision = 'BLOCK' AND l.transaction_id IS NULL)::int AS false_alarms,
         coalesce(sum(d.amount) FILTER (WHERE l.transaction_id IS NOT NULL), 0)::float AS fraud_usd,
         coalesce(sum(d.amount) FILTER (WHERE d.decision = 'BLOCK' AND l.transaction_id IS NOT NULL), 0)::float AS caught_usd
  FROM decisions d LEFT JOIN labels l USING (transaction_id)
  WHERE d.event_time_s <= $1`, [cutoff]);

console.log(`\n=== Model quality on payments old enough to have all their labels (${m.n.toLocaleString()} payments) ===`);
if (!m.n || !m.fraud) {
  console.log(`Not enough history yet: labels are complete only for payments ${delayS / 86400}+ days older than the newest one.`);
  console.log("Send more of the data with the simulator (the full replay covers about 180 days).");
} else {
  const genuine = m.n - m.fraud;
  console.log(`Fraud rate:              ${((100 * m.fraud) / m.n).toFixed(2)}%`);
  console.log(`Fraud caught (recall):   ${((100 * m.caught) / m.fraud).toFixed(1)}% of frauds, ` +
    `${((100 * m.caught_usd) / m.fraud_usd).toFixed(1)}% of fraud dollars`);
  console.log(`Precision:               ${((100 * m.caught) / Math.max(m.caught + m.false_alarms, 1)).toFixed(1)}% of blocks were really fraud`);
  console.log(`False alarms:            ${((1000 * m.false_alarms) / Math.max(genuine, 1)).toFixed(1)} per 1,000 genuine payments`);
  console.log("\nNote: these payments include the training period, so this is not a fair test score; the notebook's");
  console.log("test-set numbers are the honest ones. This report shows the monitoring a bank would run in production.");
}
await pool.end();
