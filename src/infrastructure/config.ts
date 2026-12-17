export type Environment = Readonly<Record<string, string | undefined>>;

function integer(env: Environment, name: string, initial: number, min: number, max: number): number {
  const raw = env[name];
  if (raw === undefined) return initial;
  if (!/^\d+$/.test(raw) || +raw < min || +raw > max) throw new Error(`Invalid ${name}`);
  return +raw;
}

export function readConfig(env: Environment = process.env) {
  const initialDelayMs = integer(env, 'REFERENCE_INITIAL_DELAY_MS', 1000, 20, 300000);
  return {
    databaseUrl: env.DATABASE_URL ?? 'postgresql://wager:wager@127.0.0.1:15432/wager',
    sqsEndpoint: env.SQS_ENDPOINT ?? 'http://127.0.0.1:14566',
    awsRegion: env.AWS_REGION ?? 'us-east-1',
    awsAccessKeyId: env.AWS_ACCESS_KEY_ID ?? 'test',
    awsSecretAccessKey: env.AWS_SECRET_ACCESS_KEY ?? 'test',
    requestQueue: env.SQS_REQUEST_QUEUE ?? 'wager-transactions.fifo',
    deadLetterQueue: env.SQS_DLQ ?? 'wager-transactions-dlq.fifo',
    eventsQueue: env.SQS_EVENTS_QUEUE ?? 'wager-events.fifo',
    maxReceives: integer(env, 'SQS_MAX_RECEIVES', 5, 2, 20),
    sqsVisibilitySeconds: integer(env, 'SQS_VISIBILITY_SECONDS', 30, 2, 43200),
    sqsRetryBase: integer(env, 'SQS_RETRY_BASE_SECONDS', 2, 1, 60),
    sqsWaitSeconds: integer(env, 'SQS_WAIT_SECONDS', 10, 1, 20),
    pollMs: integer(env, 'WORKER_POLL_MS', 250, 20, 5000),
    databasePool: integer(env, 'DATABASE_POOL_SIZE', 12, 4, 100),
    referencePolicy: {
      initialDelayMs,
      maxDelayMs: integer(env, 'REFERENCE_MAX_DELAY_MS', 300000, initialDelayMs, 3600000),
      ttlMs: integer(env, 'REFERENCE_TTL_MS', 86400000, 20, 604800000),
    },
    host: env.HOST ?? '127.0.0.1',
    port: integer(env, 'PORT', 3000, 0, 65535),
    workersEnabled: env.WORKERS_ENABLED !== 'false',
  };
}

export type Config = ReturnType<typeof readConfig>;
