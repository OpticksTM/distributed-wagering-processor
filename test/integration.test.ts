import { afterAll, beforeAll, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import {
  ChangeMessageVisibilityCommand, CreateQueueCommand, DeleteMessageCommand, DeleteQueueCommand, GetQueueAttributesCommand,
  ReceiveMessageCommand, SendMessageCommand,
} from '@aws-sdk/client-sqs';
import type { WagerResult } from '../src/application/ports';
import type { EventEnvelope } from '../src/domain/events';
import { readConfig } from '../src/infrastructure/config';
import { openDatabase, type Database } from '../src/infrastructure/database';
import { createSqsClient } from '../src/infrastructure/sqs';
import { createRuntime } from '../src/runtime';

const tag = randomUUID().replaceAll('-', '').slice(0, 12);
const dbName = 'wager_test_' + tag;
const base = readConfig();
const databaseUrl = new URL(base.databaseUrl);
databaseUrl.pathname = '/' + dbName;
const requestName = 'wager-test-' + tag + '.fifo';
const dlqName = 'wager-test-dlq-' + tag + '.fifo';
const eventsName = 'wager-test-events-' + tag + '.fifo';
const childEnv = {
  ...process.env, DATABASE_URL: databaseUrl.toString(), SQS_REQUEST_QUEUE: requestName,
  SQS_DLQ: dlqName, SQS_EVENTS_QUEUE: eventsName, PORT: '0', HOST: '127.0.0.1',
  SQS_WAIT_SECONDS: '1', SQS_VISIBILITY_SECONDS: '2', SQS_RETRY_BASE_SECONDS: '1',
  SQS_MAX_RECEIVES: '3', WORKER_POLL_MS: '40', REFERENCE_INITIAL_DELAY_MS: '150',
};
const client = createSqsClient(base);
let admin: Database | undefined;
let database: Database;
let databaseCreated = false;
let requestQueue: string;
let dlq: string;
let eventsQueue: string;

type Child = Bun.Subprocess<'ignore', 'pipe', 'inherit'>;
interface Running {
  readonly child: Child;
  readonly url: string;
}
const children = new Set<Child>();
let api: Running[];

async function createQueue(QueueName: string, additional: Record<string, string> = {}) {
  const reply = await client.send(new CreateQueueCommand({
    QueueName, Attributes: { FifoQueue: 'true', ...additional },
  }));
  if (!reply.QueueUrl) throw new Error('LocalStack did not return a queue URL');
  return reply.QueueUrl;
}

function linesUntil(p: Child, event: string): Promise<Record<string, string>> {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error(`Timed out waiting for ${event}: ${recent.join(' ')}`)), 12000);
    const recent: string[] = [];
    let buffer = '';
    let ready = false;
    void (async () => {
      for await (const chunk of p.stdout.pipeThrough(new TextDecoderStream())) {
        buffer += chunk;
        const lines = buffer.split('\n');
        buffer = lines.pop() ?? '';
        if (ready) continue;
        for (const line of lines) {
          recent.push(line);
          if (recent.length > 10) recent.shift();
          try {
            const payload = JSON.parse(line);
            if (payload.event === event) {
              clearTimeout(timeout);
              ready = true;
              resolve(payload);
            }
          } catch {
            // Child diagnostics may be plain text.
          }
        }
      }
      if (!ready) {
        clearTimeout(timeout);
        reject(new Error(`Process exited before ${event}: ${recent.join(' ')}`));
      }
    })().catch(reject);
  });
}

function launch(script: string, environment: Record<string, string | undefined> = {}): Child {
  const child = Bun.spawn([process.execPath, new URL(script, import.meta.url).pathname], {
    stdin: 'ignore', stdout: 'pipe', stderr: 'inherit', env: { ...childEnv, ...environment },
  });
  children.add(child);
  return child;
}

async function start(workersEnabled: boolean, extra: Record<string, string> = {}): Promise<Running> {
  const child = launch('../src/main.ts', { WORKERS_ENABLED: String(workersEnabled), ...extra });
  const { url } = await linesUntil(child, 'http_listening');
  if (!url) throw new Error('Child service did not report its URL');
  return { child, url };
}

async function stop(child: Child, signal: 'SIGTERM' | 'SIGKILL' = 'SIGTERM') {
  child.kill(signal);
  const exited = await Promise.race([child.exited, Bun.sleep(12000).then(() => -1)]);
  if (exited === -1) {
    child.kill('SIGKILL');
    await child.exited;
    throw new Error('Worker did not exit gracefully');
  }
  children.delete(child);
  return exited;
}

beforeAll(async () => {
  admin = await openDatabase(base);
  await admin.em.fork().execute(`CREATE DATABASE "${dbName}"`);
  databaseCreated = true;
  database = await openDatabase(readConfig(childEnv));
  const migrator = database.getMigrator();
  await migrator.up();
  await migrator.down({ to: 0 });
  const [check] = await database.em.fork().execute<Array<{ exists: boolean }>>(
    "SELECT to_regclass('public.wallets') IS NOT NULL AS exists",
  );
  expect(check?.exists).toBe(false);
  await migrator.up();

  dlq = await createQueue(dlqName);
  const dlqAttributes = await client.send(new GetQueueAttributesCommand({ QueueUrl: dlq, AttributeNames: ['QueueArn'] }));
  requestQueue = await createQueue(requestName, {
    VisibilityTimeout: '2',
    RedrivePolicy: JSON.stringify({ deadLetterTargetArn: dlqAttributes.Attributes?.QueueArn, maxReceiveCount: 3 }),
  });
  eventsQueue = await createQueue(eventsName);
  api = await Promise.all([start(false), start(false), start(false)]);
}, 60000);

afterAll(async () => {
  await Promise.allSettled([...children].map(child => stop(child)));
  await database?.close(true);
  if (admin && databaseCreated) await admin.em.fork().execute(`DROP DATABASE "${dbName}" WITH (FORCE)`);
  await admin?.close(true);
  await Promise.allSettled([requestQueue, dlq, eventsQueue].filter(Boolean).map(QueueUrl =>
    client.send(new DeleteQueueCommand({ QueueUrl })),
  ));
  client.destroy();
}, 45000);

interface WalletResponse {
  id: string;
  playerId: string;
  balance: { amount: string; currency: string };
  version: number;
}

interface Input {
  walletId: string;
  playerId: string;
  providerId: string;
  externalTransactionId: string;
  gameId: string;
  roundId: string;
  kind: string;
  money: { amount: string; currency: string };
  referenceExternalTransactionId?: string;
}

async function http<T>(baseUrl: string, path: string, method = 'GET', body?: unknown, key?: string) {
  const response = await fetch(baseUrl + path, {
    method, body: body === undefined ? undefined : JSON.stringify(body),
    headers: {
      ...(body === undefined ? {} : { 'Content-Type': 'application/json' }),
      ...(key === undefined ? {} : { 'Idempotency-Key': key }),
    },
    signal: AbortSignal.timeout(12000),
  });
  return { status: response.status, data: await response.json() as T };
}

function instance(index = 0): string {
  const running = api[index % api.length];
  if (!running) throw new Error('Missing service instance');
  return running.url;
}

async function openWallet(amount = '100.00', index = 0) {
  const result = await http<WalletResponse>(instance(index), '/wallets', 'POST', {
    playerId: randomUUID(), initialBalance: { amount, currency: 'BRL' },
  });
  expect(result.status).toBe(201);
  return result.data;
}

function wager(wallet: WalletResponse, amount: string, fields: Partial<Input> = {}): Input {
  return {
    walletId: wallet.id, playerId: wallet.playerId, providerId: 'provider-test', externalTransactionId: randomUUID(),
    gameId: 'game', roundId: wallet.id, kind: 'BET', money: { amount, currency: 'BRL' }, ...fields,
  };
}

function key(input: Input) {
  return `${input.providerId}:${input.externalTransactionId}`;
}

function submit(input: Input, index = 0, idempotencyKey = key(input)) {
  return http<WagerResult & { idempotentReplay: boolean }>(
    instance(index), '/wagering/transactions', 'POST', input, idempotencyKey,
  );
}

async function consistent(wallet: WalletResponse, amount: string, entries: number) {
  const reply = await http<{
    consistent: boolean; storedBalance: { amount: string }; calculatedBalance: { amount: string };
    difference: { amount: string }; checkedEntries: number;
  }>(instance(), `/wallets/${wallet.id}/reconciliation`, 'POST');
  expect(reply.status).toBe(200);
  expect(reply.data.consistent).toBe(true);
  expect(reply.data.storedBalance.amount).toBe(amount);
  expect(reply.data.calculatedBalance.amount).toBe(amount);
  expect(reply.data.difference.amount).toBe('0.00');
  expect(reply.data.checkedEntries).toBe(entries);
}

async function send(input: Input, messageId = randomUUID(), idempotencyKey = key(input)) {
  await client.send(new SendMessageCommand({
    QueueUrl: requestQueue, MessageGroupId: input.walletId, MessageDeduplicationId: randomUUID(),
    MessageBody: JSON.stringify({
      messageId, type: 'WagerTransactionRequested', occurredAt: new Date().toISOString(),
      data: { ...input, idempotencyKey },
    }),
  }));
  return messageId;
}

async function lookup(input: Input) {
  return http<WagerResult>(instance(),
    `/providers/${input.providerId}/wagering/transactions/${input.externalTransactionId}`);
}

async function until<T>(read: () => Promise<T>, accept: (value: T) => boolean, timeout = 15000): Promise<T> {
  const end = Date.now() + timeout;
  do {
    const value = await read();
    if (accept(value)) return value;
    await Bun.sleep(50);
  } while (Date.now() < end);
  throw new Error('Condition did not become true before timeout');
}

test('50 parallel submissions across three instances produce one debit and preserve the original receipt', async () => {
  const wallet = await openWallet();
  const input = wager(wallet, '25.00');
  const replies = await Promise.all(Array.from({ length: 50 }, (_, index) => submit(input, index)));
  expect(replies.filter(reply => reply.status === 201)).toHaveLength(1);
  expect(replies.filter(reply => reply.status === 200 && reply.data.idempotentReplay)).toHaveLength(49);
  expect(new Set(replies.map(reply => reply.data.transactionId)).size).toBe(1);
  expect(replies.every(reply => reply.data.balance.amount === '75.00')).toBe(true);
  expect((await submit({ ...input, money: { amount: '26.00', currency: 'BRL' } }, 2)).status).toBe(409);
  expect((await submit(input, 1, 'another-idempotency-key')).status).toBe(409);
  expect((await submit(wager(wallet, '5.00'), 1)).status).toBe(201);
  expect((await submit(input, 2)).data.balance.amount).toBe('75.00');
  await consistent(wallet, '70.00', 3);
}, 25000);

test('two competing bets of 80.00 produce one rejection and a 20.00 balance', async () => {
  const wallet = await openWallet();
  const replies = await Promise.all([submit(wager(wallet, '80.00')), submit(wager(wallet, '80.00'), 1)]);
  expect(replies.map(reply => reply.status).sort()).toEqual([201, 422]);
  expect(replies.find(reply => reply.status === 422)?.data.failureCode).toBe('INSUFFICIENT_FUNDS');
  const result = await http<{ entries: { direction: string }[] }>(instance(2), `/wallets/${wallet.id}/ledger`);
  expect(result.data.entries.filter(entry => entry.direction === 'DEBIT')).toHaveLength(1);
  await consistent(wallet, '20.00', 2);
});

test('three instances contend for one wallet while a distinct wallet progresses in parallel', async () => {
  const hot = await openWallet('100.00');
  const other = await openWallet('100.00', 2);
  const em = database.em.fork();
  await em.begin();
  try {
    await em.execute('SELECT id FROM wallets WHERE id = ? FOR UPDATE', [hot.id]);
    const hotBets = [0, 1, 2].map(index => submit(wager(hot, '40.00'), index));
    const otherBet = await Promise.race([
      submit(wager(other, '10.00'), 2),
      Bun.sleep(2500).then(() => { throw new Error('Unrelated wallet was blocked'); }),
    ]);
    expect(otherBet.status).toBe(201);
    await em.commit();
    expect((await Promise.all(hotBets)).map(reply => reply.status).sort()).toEqual([201, 201, 422]);
  } catch (error) {
    if (em.isInTransaction()) await em.rollback();
    throw error;
  }
  await consistent(hot, '20.00', 3);
  await consistent(other, '90.00', 2);
});

test('out-of-order SQS refund and HTTP rollback settle when their bets arrive, with a durable pending receipt', async () => {
  const wallet = await openWallet();
  const bet = wager(wallet, '10.00');
  const second = wager(wallet, '15.00');
  const refund = wager(wallet, '10.00', { kind: 'REFUND', referenceExternalTransactionId: bet.externalTransactionId });
  const rollback = wager(wallet, '15.00', { kind: 'ROLLBACK', referenceExternalTransactionId: second.externalTransactionId });
  const worker = await start(true, { REFERENCE_TTL_MS: '4000' });
  try {
    await send(refund);
    await until(() => lookup(refund), reply => reply.data.status === 'PENDING_REFERENCE');
    expect((await submit(rollback)).status).toBe(202);
    expect((await submit(bet, 1)).status).toBe(201);
    expect((await submit(second, 2)).status).toBe(201);
    await Promise.all([refund, rollback].map(input =>
      until(() => lookup(input), reply => reply.data.status === 'PROCESSED'),
    ));
    expect((await submit(refund, 2)).data).toMatchObject({ status: 'PENDING_REFERENCE', idempotentReplay: true });
    const duplicate = wager(wallet, '10.00', { kind: 'REFUND', referenceExternalTransactionId: bet.externalTransactionId });
    expect((await submit(duplicate, 1)).data.failureCode).toBe('REFERENCE_ALREADY_REVERSED');
    await consistent(wallet, '100.00', 5);
  } finally {
    expect(await stop(worker.child)).toBe(0);
  }
}, 30000);

test('an absent reference expires with a stable rejection and no ledger movement', async () => {
  const wallet = await openWallet('0.00');
  const refund = wager(wallet, '5.00', { kind: 'REFUND', referenceExternalTransactionId: randomUUID() });
  expect((await submit(refund)).status).toBe(202);
  const worker = await start(true, { REFERENCE_TTL_MS: '350', REFERENCE_MAX_DELAY_MS: '200' });
  try {
    const rejected = await until(() => lookup(refund), reply => reply.data.status === 'REJECTED');
    expect(rejected.data.failureCode).toBe('REFERENCE_NOT_FOUND');
    await consistent(wallet, '0.00', 0);
  } finally {
    expect(await stop(worker.child)).toBe(0);
  }
}, 25000);

test('SQL constraints preserve uniqueness, ledger immutability, non-negative balances and atomic rollback', async () => {
  const wallet = await openWallet();
  const duplicate = await http(instance(1), '/wallets', 'POST', {
    playerId: wallet.playerId, initialBalance: { amount: '25.00', currency: 'BRL' },
  });
  expect(duplicate.status).toBe(409);
  const em = database.em.fork();
  await expect(em.execute("UPDATE wallets SET balance = '-1.00' WHERE id = ?", [wallet.id])).rejects.toThrow();
  await expect(em.execute("UPDATE wallets SET balance = '99.00' WHERE id = ?", [wallet.id])).rejects.toThrow('Wallet and ledger do not match');
  await expect(em.execute('DELETE FROM wallet_ledger WHERE wallet_id = ?', [wallet.id])).rejects.toThrow('append-only');
  await expect(em.execute('UPDATE wallet_ledger SET amount = amount WHERE wallet_id = ?', [wallet.id])).rejects.toThrow('append-only');
  await expect(em.execute('TRUNCATE wallet_ledger')).rejects.toThrow('append-only');

  const input = wager(wallet, '10.00');
  const w = await submit(input);
  expect(w.status).toBe(201);
  const before = await http<{ entries: { walletVersion: number }[]; nextCursor: string }>(
    instance(), `/wallets/${wallet.id}/ledger?limit=1`,
  );
  expect(before.data.entries[0]?.walletVersion).toBe(2);
  expect(before.data.nextCursor).toBeTruthy();
  expect((await submit(wager(wallet, '15.00'))).status).toBe(201);
  const page = await http<{ entries: { walletVersion: number }[]; nextCursor: string | null }>(
    instance(), `/wallets/${wallet.id}/ledger?cursor=${before.data.nextCursor}&limit=1`,
  );
  expect(page.data.entries[0]?.walletVersion).toBe(1);
  expect(page.data.nextCursor).toBeNull();
  expect((await http(instance(), `/wagering/transactions/${w.data.transactionId}`)).status).toBe(200);
  expect((await http(instance(), '/health/ready')).status).toBe(200);

  const broken = wager(wallet, '1.00');
  const constraint = 'test_atomic_' + tag;
  // Reject only the second event, after the consumer has written inbox, wager, wallet, ledger and first event.
  await em.execute(`ALTER TABLE outbox ADD CONSTRAINT "${constraint}"
    CHECK (event_type <> 'WalletBalanceChanged' OR aggregate_id <> '${wallet.id}') NOT VALID`);
  const runtime = await createRuntime(readConfig(childEnv));
  const messageId = await send(broken);
  try {
    expect((await submit(broken)).status).toBe(500);
    const message = await until(async () => {
      const [delivery] = await runtime.transport.receive();
      return delivery;
    }, delivery => delivery?.Body?.includes(messageId) === true, 9000);
    if (!message) throw new Error('Expected SQS delivery for the atomicity test');
    await expect(runtime.consumer.process(message)).rejects.toThrow();
    expect((await lookup(broken)).status).toBe(404);
    const [counts] = await em.execute<Array<{ inbox: string; outbox: string }>>(
      `SELECT (SELECT count(*) FROM inbox WHERE message_id = ?)::text AS inbox,
              (SELECT count(*) FROM outbox WHERE aggregate_id = ?)::text AS outbox`,
      [messageId, wallet.id],
    );
    expect(counts).toEqual({ inbox: '0', outbox: '6' });
    await consistent(wallet, '75.00', 3);
    await runtime.transport.retry(message, 0);
  } finally {
    await runtime.close();
    await em.execute(`ALTER TABLE outbox DROP CONSTRAINT "${constraint}"`);
  }
  const worker = await start(true);
  try {
    await until(() => lookup(broken), reply => reply.data.status === 'PROCESSED');
    await until(async () => {
      const [row] = await em.execute<Array<{ count: string }>>(
        'SELECT count(*)::text FROM inbox WHERE message_id = ? AND processed_at IS NOT NULL', [messageId],
      );
      return row?.count;
    }, count => count === '1');
  } finally {
    expect(await stop(worker.child)).toBe(0);
  }
  await consistent(wallet, '74.00', 4);
}, 35000);

test('loss, initial zero balance, currency conflict and rollback overdraw leave the ledger consistent', async () => {
  const wallet = await openWallet('0.00');
  const win = wager(wallet, '20.00', { kind: 'WIN' });
  const winResult = await submit(win);
  expect(winResult.status).toBe(201);
  await expect(database.em.fork().execute(
    `INSERT INTO wallet_ledger (id, wallet_id, transaction_id, currency, direction, amount,
                                balance_before, balance_after, wallet_version, created_at)
     VALUES (?, ?, ?, 'BRL', 'CREDIT', 1.00, 0.00, 1.00, 1, clock_timestamp())`,
    [randomUUID(), wallet.id, winResult.data.transactionId],
  )).rejects.toThrow('Ledger entry version must advance');
  expect((await submit(wager(wallet, '0.00', { kind: 'LOSS' }))).status).toBe(201);
  expect((await submit(wager(wallet, '10.00'))).status).toBe(201);
  const wrong = wager(wallet, '1.00', { money: { amount: '1.00', currency: 'USD' } });
  expect((await submit(wrong)).data.failureCode).toBe('CURRENCY_MISMATCH');
  const rollback = wager(wallet, '20.00', { kind: 'ROLLBACK', referenceExternalTransactionId: win.externalTransactionId });
  expect((await submit(rollback)).data.failureCode).toBe('REVERSAL_WOULD_OVERDRAW');
  const view = await http<WalletResponse>(instance(), `/wallets/${wallet.id}`);
  expect(view.data.version).toBe(3);
  await consistent(wallet, '10.00', 2);
});

test('a worker killed after commit recovers SQS ack and unpublished events through two live relays', async () => {
  const wallet = await openWallet();
  const input = wager(wallet, '25.00');
  const messageId = await send(input);
  const crashed = launch('./crash-before-ack.ts');
  const notice = await linesUntil(crashed, 'committed_before_ack');
  expect(notice.transactionId).toBeTruthy();
  await stop(crashed, 'SIGKILL');

  const em = database.em.fork();
  const [before] = await em.execute<Array<{ count: string }>>(
    `SELECT count(*)::text FROM outbox WHERE aggregate_id = ? AND published_at IS NULL`, [wallet.id],
  );
  expect(before?.count).toBe('4');
  const [inbox] = await em.execute<Array<{ count: string }>>(
    'SELECT count(*)::text FROM inbox WHERE message_id = ? AND processed_at IS NOT NULL', [messageId],
  );
  expect(inbox?.count).toBe('1');

  const workers = await Promise.all([start(true), start(true)]);
  try {
    await until(async () => {
      const metrics = await Promise.all(workers.map(async worker => (await fetch(worker.url + '/metrics')).text()));
      return metrics.join('\n');
    }, metrics => /wagering_duplicates_total\{source="inbox"\} 1/.test(metrics));
    await until(async () => {
      const [row] = await em.execute<Array<{ pending: string; attempts: number }>>(
        `SELECT count(*) FILTER (WHERE published_at IS NULL)::text AS pending,
                max(attempts)::int AS attempts FROM outbox WHERE aggregate_id = ?`, [wallet.id],
      );
      return row;
    }, row => row?.pending === '0' && row.attempts === 1);

    const received: EventEnvelope[] = [];
    for (let batch = 0; batch < 40 && received.length < 4; batch++) {
      const result = await client.send(new ReceiveMessageCommand({
        QueueUrl: eventsQueue, MaxNumberOfMessages: 10, WaitTimeSeconds: 1,
      }));
      for (const message of result.Messages ?? []) {
        const event = JSON.parse(message.Body ?? '') as EventEnvelope;
        if (event.aggregateId === wallet.id) received.push(event);
        await client.send(new DeleteMessageCommand({ QueueUrl: eventsQueue, ReceiptHandle: message.ReceiptHandle }));
      }
    }
    expect(received.map(message => message.eventType)).toEqual([
      'WagerTransactionProcessed', 'WalletBalanceChanged', 'WagerTransactionProcessed', 'WalletBalanceChanged',
    ]);
    expect(new Set(received.map(message => message.eventId)).size).toBe(4);
    await until(async () => {
      const result = await client.send(new GetQueueAttributesCommand({
        QueueUrl: requestQueue, AttributeNames: ['ApproximateNumberOfMessages', 'ApproximateNumberOfMessagesNotVisible'],
      }));
      return result.Attributes;
    }, attributes => attributes?.ApproximateNumberOfMessages === '0' &&
      attributes?.ApproximateNumberOfMessagesNotVisible === '0');
    await consistent(wallet, '75.00', 2);
  } finally {
    const exits = await Promise.all(workers.map(worker => stop(worker.child)));
    expect(exits).toEqual([0, 0]);
  }
}, 55000);

test('event queue failure leaves SQS input running and publishes committed outbox events after recovery', async () => {
  const wallet = await openWallet('10.00');
  const input = wager(wallet, '1.00');
  const queueName = 'wager-relay-retry-' + tag + '.fifo';
  const worker = await start(true, { SQS_EVENTS_QUEUE: queueName });
  let retryQueue: string | undefined;
  const em = database.em.fork();
  const counts = async () => {
    const [row] = await em.execute<Array<{ pending: string; retries: string; retriedPublished: string }>>(
      `SELECT count(*) FILTER (WHERE published_at IS NULL)::text AS pending,
              count(*) FILTER (WHERE published_at IS NULL AND attempts > 0 AND next_attempt_at > occurred_at)::text AS retries,
              count(*) FILTER (WHERE published_at IS NOT NULL AND attempts > 1)::text AS "retriedPublished"
         FROM outbox WHERE aggregate_id = ?`, [wallet.id],
    );
    return row;
  };
  try {
    await send(input);
    await until(() => lookup(input), reply => reply.data.status === 'PROCESSED');
    await until(counts, row => row?.pending === '4' && row.retries === '1');
    expect((await http(worker.url, '/health/ready')).status).toBe(503);
    retryQueue = await createQueue(queueName);
    await until(counts, row => row?.pending === '0' && Number(row.retriedPublished) >= 1);
    expect((await http(worker.url, '/health/ready')).status).toBe(200);
    await consistent(wallet, '9.00', 2);
  } finally {
    expect(await stop(worker.child)).toBe(0);
    if (retryQueue) await client.send(new DeleteQueueCommand({ QueueUrl: retryQueue }));
  }
}, 30000);

test('transient PostgreSQL lock conflict retries SQS and a malformed message ends in the real DLQ', async () => {
  const wallet = await openWallet();
  const input = wager(wallet, '5.00');
  const blocker = database.em.fork();
  const worker = await start(true, { SQS_VISIBILITY_SECONDS: '12' });
  try {
    await blocker.begin();
    await blocker.execute('SELECT id FROM wallets WHERE id = ? FOR UPDATE', [wallet.id]);
    await send(input);
    await until(async () => (await fetch(worker.url + '/metrics')).text(),
      metrics => /wagering_retries_total\{source="sqs"\} 1/.test(metrics), 12000);
    await blocker.commit();
    await until(() => lookup(input), result => result.data.status === 'PROCESSED');
    await client.send(new SendMessageCommand({
      QueueUrl: requestQueue, MessageBody: 'invalid-json', MessageGroupId: wallet.id,
      MessageDeduplicationId: randomUUID(),
    }));
    const message = await until(async () => {
      const reply = await client.send(new ReceiveMessageCommand({
        QueueUrl: dlq, MaxNumberOfMessages: 1, WaitTimeSeconds: 1, MessageAttributeNames: ['All'],
      }));
      return reply.Messages?.[0];
    }, row => row?.Body === 'invalid-json');
    expect(message?.MessageAttributes?.failureCode?.StringValue).toBe('INVALID_REQUEST');
    await client.send(new DeleteMessageCommand({ QueueUrl: dlq, ReceiptHandle: message?.ReceiptHandle }));
    await consistent(wallet, '95.00', 2);
  } finally {
    if (blocker.isInTransaction()) await blocker.rollback();
    expect(await stop(worker.child)).toBe(0);
  }
}, 35000);

test('a reused SQS message ID with a different business key goes to DLQ without a second debit', async () => {
  const wallet = await openWallet();
  const input = wager(wallet, '5.00');
  const worker = await start(true);
  try {
    const messageId = await send(input);
    await until(() => lookup(input), reply => reply.data.status === 'PROCESSED');
    await send(input, messageId, 'changed-key-' + messageId);
    const delivery = await until(async () => {
      const result = await client.send(new ReceiveMessageCommand({
        QueueUrl: dlq, MaxNumberOfMessages: 1, WaitTimeSeconds: 1, MessageAttributeNames: ['All'],
      }));
      return result.Messages?.[0];
    }, message => message?.Body?.includes(messageId) === true);
    expect(delivery?.MessageAttributes?.failureCode?.StringValue).toBe('INBOX_CONFLICT');
    await client.send(new DeleteMessageCommand({ QueueUrl: dlq, ReceiptHandle: delivery?.ReceiptHandle }));
    await consistent(wallet, '95.00', 2);
  } finally {
    expect(await stop(worker.child)).toBe(0);
  }
}, 30000);

test('SQS redrives a delivery that repeatedly dies without acknowledging', async () => {
  const deadQueue = await createQueue('wager-native-dlq-' + tag + '.fifo');
  let sourceQueue: string | undefined;
  try {
    const attributes = await client.send(new GetQueueAttributesCommand({
      QueueUrl: deadQueue, AttributeNames: ['QueueArn'],
    }));
    sourceQueue = await createQueue('wager-native-source-' + tag + '.fifo', {
      VisibilityTimeout: '2',
      RedrivePolicy: JSON.stringify({ deadLetterTargetArn: attributes.Attributes?.QueueArn, maxReceiveCount: 2 }),
    });
    const token = randomUUID();
    await client.send(new SendMessageCommand({
      QueueUrl: sourceQueue, MessageBody: token, MessageGroupId: token, MessageDeduplicationId: token,
    }));

    for (let attempt = 1; attempt <= 2; attempt++) {
      const message = await until(async () => {
        const delivery = await client.send(new ReceiveMessageCommand({
          QueueUrl: sourceQueue, WaitTimeSeconds: 0, MessageSystemAttributeNames: ['ApproximateReceiveCount'],
        }));
        return delivery.Messages?.[0];
      }, row => row?.Body === token, 12000);
      expect(message?.Attributes?.ApproximateReceiveCount).toBe(String(attempt));
      await client.send(new ChangeMessageVisibilityCommand({
        QueueUrl: sourceQueue, ReceiptHandle: message?.ReceiptHandle, VisibilityTimeout: 0,
      }));
    }
    const redriven = await until(async () => {
      await client.send(new ReceiveMessageCommand({ QueueUrl: sourceQueue, WaitTimeSeconds: 0 }));
      const reply = await client.send(new ReceiveMessageCommand({ QueueUrl: deadQueue, WaitTimeSeconds: 0 }));
      return reply.Messages?.[0];
    }, row => row?.Body === token, 12000);
    expect(redriven?.Body).toBe(token);
  } finally {
    if (sourceQueue) await client.send(new DeleteQueueCommand({ QueueUrl: sourceQueue }));
    await client.send(new DeleteQueueCommand({ QueueUrl: deadQueue }));
  }
}, 45000);
