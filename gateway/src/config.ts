/** Settings from environment variables (the .env file in the fraud-risk-platform folder). */
import path from "node:path";
import { fileURLToPath } from "node:url";
import dotenv from "dotenv";

const here = path.dirname(fileURLToPath(import.meta.url));
export const PLATFORM_ROOT = path.resolve(here, "..", ".."); // fraud-risk-platform/
dotenv.config({ path: path.join(PLATFORM_ROOT, ".env"), quiet: true });

const env = (name: string, fallback: string) => process.env[name] ?? fallback;

export const config = {
  kafkaBrokers: env("KAFKA_BROKERS", "localhost:19092").split(","),
  topic: env("KAFKA_TOPIC", "payments"),
  deadLetterTopic: env("KAFKA_DLQ_TOPIC", "payments.dlq"),
  groupId: env("KAFKA_GROUP_ID", "fraud-gateway"),
  partitionsInParallel: Number(env("PARTITIONS_IN_PARALLEL", "6")),
  redisUrl: env("REDIS_URL", "redis://localhost:6379"),
  modelUrl: env("MODEL_URL", "http://localhost:8000"),
  modelTimeoutMs: Number(env("MODEL_TIMEOUT_MS", "2000")),
  artifactsDir: env("ARTIFACTS_DIR", path.join(PLATFORM_ROOT, "training", "artifacts")),
  postgres: {
    host: env("POSTGRES_HOST", "localhost"),
    port: Number(env("POSTGRES_PORT", "5432")),
    user: env("POSTGRES_USER", "fraud"),
    password: env("POSTGRES_PASSWORD", "fraud_local_only"),
    database: env("POSTGRES_DB", "fraud"),
  },
  explain: env("EXPLAIN_BLOCKS", "on") === "on", // get reasons for blocked payments in the background
  explainParallel: Number(env("EXPLAIN_PARALLEL", "1")),
  explainQueueMax: Number(env("EXPLAIN_QUEUE_MAX", "200")),
  statsEverySec: Number(env("STATS_EVERY_SEC", "5")),
};
