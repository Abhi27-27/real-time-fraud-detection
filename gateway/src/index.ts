/**
 * Fraud gateway: reads payments from Kafka, computes live features, asks the model service, stores decisions.
 *
 *   Kafka "payments" --> [ gateway ] --> model service (BLOCK / ALLOW)
 *                           |   \--> Redis: live customer memory
 *                           \------> Postgres: every decision + confirmed frauds
 *
 * Start:  npm start      Stop: Ctrl + C
 */
import { Kafka, logLevel, Partitioners } from "kafkajs";
import { Redis } from "ioredis";
import pg from "pg";
import { loadArtifacts } from "./artifacts.js";
import { config } from "./config.js";
import { ExplainQueue } from "./explainQueue.js";
import { BadMessageError, createHandler } from "./handler.js";
import { BadRequestError, HttpModelClient } from "./modelClient.js";
import { Stats } from "./stats.js";
import { PgDecisionStore, RedisCardStore } from "./stores.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitForModel(model: HttpModelClient) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await model.health();
    } catch (e) {
      if (attempt % 5 === 0) {
        console.log(`Waiting for the model service at ${config.modelUrl} (${(e as Error).message}).`);
        console.log("  Start it in another terminal:  cd model-service   then   py -3.13 -m uvicorn app.main:app --port 8000");
      }
      await sleep(2000);
    }
  }
}

async function main() {
  // 1. What the notebook saved
  const artifacts = loadArtifacts();
  console.log(`Model expects ${artifacts.featureNames.length} features; label delay ${artifacts.ctx.labelDelayS / 86400} days; ` +
    `missing values written as "${artifacts.ctx.missingToken}"`);

  // 2. Postgres (record book)
  const pool = new pg.Pool({ ...config.postgres, max: config.partitionsInParallel + config.explainParallel + 2 });
  try {
    await pool.query("SELECT 1 FROM decisions LIMIT 1");
  } catch (e) {
    throw new Error(`Postgres not ready (${(e as Error).message}). Is Docker running? Try: docker compose up -d`);
  }

  // 3. Redis
  const redis = new Redis(config.redisUrl, { maxRetriesPerRequest: 3 });
  await redis.ping();

  // 4. Model service
  const model = new HttpModelClient(config.modelUrl, config.modelTimeoutMs);
  const health = await waitForModel(model);
  if (health.n_features !== artifacts.featureNames.length) {
    throw new Error(`Model service has ${health.n_features} features but fraud_meta.json lists ${artifacts.featureNames.length}. ` +
      "Are they from the same notebook run?");
  }
  console.log(`Model service OK: version ${health.model_version}, threshold ${health.threshold}`);

  // 5. Kafka
  const kafka = new Kafka({ clientId: "fraud-gateway", brokers: config.kafkaBrokers, logLevel: logLevel.WARN });
  const admin = kafka.admin();
  await admin.connect();
  const existing = await admin.listTopics();
  const toCreate = [
    ...(existing.includes(config.topic) ? [] : [{ topic: config.topic, numPartitions: 6 }]),
    ...(existing.includes(config.deadLetterTopic) ? [] : [{ topic: config.deadLetterTopic, numPartitions: 1 }]),
  ];
  if (toCreate.length) await admin.createTopics({ topics: toCreate, waitForLeaders: true });
  await admin.disconnect();

  const producer = kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner }); // only for dead letters
  await producer.connect();
  const consumer = kafka.consumer({ groupId: config.groupId });
  await consumer.connect();
  await consumer.subscribe({ topic: config.topic, fromBeginning: true });

  const stats = new Stats();
  const explain = config.explain ? new ExplainQueue(config.explainParallel, config.explainQueueMax) : null;
  const handle = createHandler({
    cards: new RedisCardStore(redis), decisions: new PgDecisionStore(pool), model, explain, stats, artifacts,
  });

  await consumer.run({
    partitionsConsumedConcurrently: config.partitionsInParallel, // one worker per partition; a card always stays on one
    eachMessage: async ({ partition, message, heartbeat }) => {
      const value = message.value?.toString() ?? "";
      try {
        await handle(value, { kafkaTimestampMs: Number(message.timestamp), heartbeat });
      } catch (e) {
        if (!(e instanceof BadMessageError || e instanceof BadRequestError)) throw e;
        // Dead-letter topic: park the broken message with the reason, and keep going
        stats.deadLettered++;
        await producer.send({
          topic: config.deadLetterTopic,
          messages: [{
            key: message.key, value: message.value,
            headers: { error: (e as Error).message, from: `${config.topic}/${partition}/${message.offset}` },
          }],
        });
        console.warn(`[dead-letter] partition ${partition} offset ${message.offset}: ${(e as Error).message}`);
      }
    },
  });
  console.log(`Gateway running: reading '${config.topic}' as group '${config.groupId}'. Ctrl + C to stop.\n`);

  const extra = () =>
    (explain ? ` | explain queue ${explain.waiting} (done ${explain.done}, skipped ${explain.skipped})` : "") +
    (stats.deadLettered ? ` | dead-lettered ${stats.deadLettered}` : "") +
    (stats.unknownChargebacks ? ` | chargebacks for unseen payments ${stats.unknownChargebacks}` : "");
  let lastScored = -1;
  const timer = setInterval(() => {
    if (stats.scored === lastScored && !explain?.waiting) return; // quiet when nothing is happening
    lastScored = stats.scored;
    console.log(stats.report(extra()));
  }, config.statsEverySec * 1000);

  let stopping = false;
  const stop = async () => {
    if (stopping) return;
    stopping = true;
    console.log("\nStopping ...");
    clearInterval(timer);
    await consumer.disconnect();
    await explain?.drain(5000);
    await producer.disconnect();
    console.log(stats.report(extra()));
    redis.disconnect();
    await pool.end();
    process.exit(0);
  };
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);
}

main().catch((e) => {
  console.error(`\nGateway could not start: ${e.message}`);
  process.exit(1);
});
