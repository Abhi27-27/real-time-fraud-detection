/**
 * Fresh start: empties the payments topic, the Redis memory and the Postgres tables.
 * Stop the gateway (Ctrl + C) first. Then run the simulator again from the beginning.
 *
 *   npm run reset
 */
import { Kafka, logLevel } from "kafkajs";
import { Redis } from "ioredis";
import pg from "pg";
import { config } from "../src/config.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const kafka = new Kafka({ clientId: "fraud-reset", brokers: config.kafkaBrokers, logLevel: logLevel.NOTHING });
const admin = kafka.admin();
await admin.connect();
try {
  await admin.deleteGroups([config.groupId]);
} catch (e) {
  const msg = (e as Error).message;
  if (/non.?empty/i.test(msg)) {
    console.error("The gateway is still running. Stop it with Ctrl + C, then run  npm run reset  again.");
    process.exit(1);
  }
}
const existing = (await admin.listTopics()).filter((t) => [config.topic, config.deadLetterTopic].includes(t));
if (existing.length) await admin.deleteTopics({ topics: existing });
for (let i = 0; i < 20; i++) {
  try {
    await admin.createTopics({ topics: [{ topic: config.topic, numPartitions: 6 }], waitForLeaders: true });
    break;
  } catch {
    await sleep(500); // deletion finishes in the background
  }
}
await admin.disconnect();
console.log(`Kafka: topic '${config.topic}' emptied (6 partitions), consumer group '${config.groupId}' reset`);

const redis = new Redis(config.redisUrl);
await redis.flushdb();
redis.disconnect();
console.log("Redis: customer memory cleared");

const pool = new pg.Pool(config.postgres);
await pool.query("TRUNCATE decisions, labels");
await pool.end();
console.log("Postgres: decisions and labels emptied");
console.log("\nDone. Start the gateway, then send payments with the simulator.");
