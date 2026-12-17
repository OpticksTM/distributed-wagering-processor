import type { EntityManager } from '@mikro-orm/postgresql';
import type { EventEnvelope } from '../domain/events';
import { InboxMessage, OutboxMessage } from '../domain/messages';
import { Money } from '../domain/money';
import {
  Wallet, WalletLedgerEntry, WagerTransaction, type Direction, type FailureCode, type Kind, type Status,
} from '../domain/wagering';
import type {
  DueReference, LedgerPage, Reconciliation, StoredWager, Telemetry,
  WageringStore, WageringTransaction, WagerResult,
} from '../application/ports';
import type { Database } from './database';
import { WalletRow } from './database';

interface WagerRow {
  id: string;
  wallet_id: string;
  player_id: string;
  provider_id: string;
  external_transaction_id: string;
  idempotency_key: string;
  payload_hash: string;
  game_id: string;
  round_id: string;
  kind: Kind;
  amount: string;
  currency: string;
  reference_external_id: string | null;
  reference_transaction_id: string | null;
  status: Status;
  failure_code: FailureCode | null;
  correlation_id: string;
  causation_id: string | null;
  created_at: string;
  processed_at: string | null;
  next_attempt_at: string | null;
  attempts: number;
  receipt: WagerResult | null;
  result: WagerResult | null;
}

interface LedgerRow {
  id: string;
  wallet_id: string;
  transaction_id: string;
  direction: Direction;
  amount: string;
  balance_before: string;
  balance_after: string;
  currency: string;
  wallet_version: number;
  created_at: string;
}

interface OutboxRow {
  id: string;
  payload: EventEnvelope;
  attempts: number;
  next_attempt_at: string;
}

function asWallet(row: WalletRow): Wallet {
  return Wallet.rehydrate({
    id: row.id, playerId: row.playerId, balance: Money.from({ amount: row.balance, currency: row.currency }),
    version: row.version, createdAt: row.createdAt, updatedAt: row.updatedAt,
  });
}

function asWager(row: WagerRow): StoredWager {
  return {
    receipt: row.receipt ?? undefined,
    result: row.result ?? undefined,
    nextAttemptAt: row.next_attempt_at ? new Date(row.next_attempt_at) : undefined,
    attempts: row.attempts,
    transaction: WagerTransaction.rehydrate({
      id: row.id, walletId: row.wallet_id, playerId: row.player_id, providerId: row.provider_id,
      externalTransactionId: row.external_transaction_id, idempotencyKey: row.idempotency_key,
      payloadHash: row.payload_hash, gameId: row.game_id, roundId: row.round_id, kind: row.kind,
      money: Money.from({ amount: row.amount, currency: row.currency }), status: row.status,
      referenceExternalTransactionId: row.reference_external_id ?? undefined,
      referenceTransactionId: row.reference_transaction_id ?? undefined,
      failureCode: row.failure_code ?? undefined, createdAt: new Date(row.created_at),
      processedAt: row.processed_at ? new Date(row.processed_at) : undefined, correlationId: row.correlation_id,
      causationId: row.causation_id ?? undefined,
    }),
  };
}

function asLedger(row: LedgerRow): WalletLedgerEntry {
  return WalletLedgerEntry.rehydrate({
    id: row.id, walletId: row.wallet_id, transactionId: row.transaction_id, direction: row.direction,
    money: Money.from({ amount: row.amount, currency: row.currency }),
    balanceBefore: Money.from({ amount: row.balance_before, currency: row.currency }),
    balanceAfter: Money.from({ amount: row.balance_after, currency: row.currency }),
    walletVersion: row.wallet_version, createdAt: new Date(row.created_at),
  });
}

export function sqlState(error: unknown): string | undefined {
  if (typeof error !== 'object' || !error) return undefined;
  const details = error as { code?: unknown; cause?: unknown };
  return typeof details.code === 'string' ? details.code : sqlState(details.cause);
}

export function transientDatabaseError(error: unknown): boolean {
  const code = sqlState(error);
  return code !== undefined && (code.startsWith('08') || [
    '55P03', '57014', '40001', '40P01', '57P01', '57P02', '57P03', '53300',
    'ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'EPIPE', 'ENOTFOUND', 'EAI_AGAIN',
  ].includes(code)) || error instanceof Error &&
    /Connection terminated|Timeout acquiring a connection|timeout exceeded/i.test(error.message);
}

class PostgresTransaction implements WageringTransaction {
  constructor(private readonly em: EntityManager) {}

  rows<T>(sql: string, params: unknown[] = []): Promise<T[]> {
    return this.em.execute<T[]>(sql, params, 'all');
  }

  async insertWallet(wallet: Wallet): Promise<boolean> {
    const { id, playerId, balance, version, createdAt, updatedAt } = wallet.state;
    const rows = await this.rows<{ id: string }>(
      `INSERT INTO wallets (id, player_id, currency, balance, version, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (player_id, currency) DO NOTHING RETURNING id`,
      [id, playerId, balance.currency, balance.toString(), version, createdAt, updatedAt],
    );
    return rows.length > 0;
  }

  async lockWallet(id: string, skipLocked = false): Promise<Wallet | undefined> {
    const [row] = await this.rows<Omit<WalletRow, 'createdAt' | 'updatedAt'> & {
      createdAt: string; updatedAt: string;
    }>(
      `SELECT id, player_id AS "playerId", currency, balance::text, version,
              created_at AS "createdAt", updated_at AS "updatedAt"
         FROM wallets WHERE id = ? FOR UPDATE ${skipLocked ? 'SKIP LOCKED' : ''}`, [id],
    );
    return row && asWallet({ ...row, createdAt: new Date(row.createdAt), updatedAt: new Date(row.updatedAt) });
  }

  async saveWallet(wallet: Wallet): Promise<void> {
    const { id, balance, version, updatedAt } = wallet.state;
    await this.em.nativeUpdate(WalletRow, { id }, { balance: balance.toString(), version, updatedAt });
  }

  async appendLedger(entry: WalletLedgerEntry): Promise<void> {
    await this.rows(
      `INSERT INTO wallet_ledger (id, wallet_id, transaction_id, currency, direction, amount,
                                 balance_before, balance_after, wallet_version, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [entry.id, entry.walletId, entry.transactionId, entry.money.currency, entry.direction,
        entry.money.toString(), entry.balanceBefore.toString(), entry.balanceAfter.toString(),
        entry.walletVersion, entry.createdAt],
    );
  }

  async reserveWager(transaction: WagerTransaction): Promise<boolean> {
    const state = transaction.state;
    const rows = await this.rows<{ id: string }>(
      `INSERT INTO wagers (id, provider_id, external_transaction_id, idempotency_key, payload_hash,
                           wallet_id, player_id, round_id, game_id, kind, amount, currency, reference_external_id,
                           status, correlation_id, causation_id, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT DO NOTHING RETURNING id`,
      [state.id, state.providerId, state.externalTransactionId, state.idempotencyKey, state.payloadHash,
        state.walletId, state.playerId, state.roundId, state.gameId, state.kind, state.money.toString(),
        state.money.currency, state.referenceExternalTransactionId ?? null, state.status,
        state.correlationId, state.causationId ?? null, state.createdAt],
    );
    return rows.length > 0;
  }

  async findCollisions(providerId: string, externalId: string, key: string): Promise<StoredWager[]> {
    return (await this.rows<WagerRow>(
      `SELECT * FROM wagers WHERE (provider_id = ? AND external_transaction_id = ?)
                                  OR (kind <> 'OPENING' AND idempotency_key = ?)`,
      [providerId, externalId, key],
    )).map(asWager);
  }

  async findWager(id: string): Promise<StoredWager | undefined> {
    const [row] = await this.rows<WagerRow>('SELECT * FROM wagers WHERE id = ?', [id]);
    return row && asWager(row);
  }

  async findByExternal(providerId: string, externalId: string): Promise<StoredWager | undefined> {
    const [row] = await this.rows<WagerRow>(
      'SELECT * FROM wagers WHERE provider_id = ? AND external_transaction_id = ?', [providerId, externalId],
    );
    return row && asWager(row);
  }

  async alreadyReversed(referenceId: string, kind: 'REFUND' | 'ROLLBACK'): Promise<boolean> {
    const [row] = await this.rows<{ found: boolean }>(
      `SELECT EXISTS (SELECT 1 FROM wagers WHERE reference_transaction_id = ? AND kind = ?
                        AND status = 'PROCESSED' AND kind IN ('REFUND','ROLLBACK')) AS found`,
      [referenceId, kind],
    );
    return row?.found === true;
  }

  async saveOutcome(
    transaction: WagerTransaction,
    result: WagerResult,
    attempts: number,
    nextAttemptAt?: Date,
  ): Promise<void> {
    const state = transaction.state;
    const json = JSON.stringify(result);
    const updated = await this.rows<{ id: string }>(
      `UPDATE wagers SET status = ?, reference_transaction_id = ?, failure_code = ?, processed_at = ?,
                         attempts = ?, next_attempt_at = ?, receipt = coalesce(receipt, ?::jsonb), result = ?::jsonb
        WHERE id = ? AND status IN ('PENDING','PENDING_REFERENCE') RETURNING id`,
      [state.status, state.referenceTransactionId ?? null, state.failureCode ?? null, state.processedAt ?? null,
        attempts, nextAttemptAt ?? null, json, json, state.id],
    );
    if (updated.length !== 1) throw new Error('Wager state change was not persisted');
  }

  async reserveInbox(message: InboxMessage): Promise<'new' | 'duplicate' | 'conflict'> {
    const { consumerName, messageId, payloadHash, receivedAt } = message.state;
    const rows = await this.rows<{ message_id: string }>(
      `INSERT INTO inbox (consumer_name, message_id, payload_hash, received_at) VALUES (?, ?, ?, ?)
       ON CONFLICT (consumer_name, message_id) DO NOTHING RETURNING message_id`,
      [consumerName, messageId, payloadHash, receivedAt],
    );
    if (rows.length) return 'new';
    const [row] = await this.rows<{ payload_hash: string; received_at: string; processed_at: string | null }>(
      'SELECT payload_hash, received_at, processed_at FROM inbox WHERE consumer_name = ? AND message_id = ?',
      [consumerName, messageId],
    );
    if (!row) throw new Error('Conflicting inbox message disappeared');
    const existing = InboxMessage.rehydrate({
      consumerName, messageId, payloadHash: row.payload_hash, receivedAt: new Date(row.received_at),
      processedAt: row.processed_at ? new Date(row.processed_at) : undefined,
    });
    return existing.matchesPayload(payloadHash) && existing.isProcessed() ? 'duplicate' : 'conflict';
  }

  async completeInbox(message: InboxMessage): Promise<void> {
    const { consumerName, messageId, processedAt } = message.state;
    if (!processedAt) throw new Error('Cannot complete an unprocessed inbox message');
    await this.rows('UPDATE inbox SET processed_at = ? WHERE consumer_name = ? AND message_id = ?',
      [processedAt, consumerName, messageId]);
  }

  async enqueue(event: EventEnvelope): Promise<void> {
    const { attempts } = OutboxMessage.enqueue(event).state;
    await this.rows(
      'INSERT INTO outbox (id, aggregate_id, event_type, payload, occurred_at, attempts) VALUES (?, ?, ?, ?::jsonb, ?, ?)',
      [event.eventId, event.aggregateId, event.eventType, JSON.stringify(event), event.occurredAt, attempts],
    );
  }
}

export class PostgresStore implements WageringStore {
  constructor(private readonly database: Database, private readonly telemetry: Telemetry) {}

  private get session() {
    return new PostgresTransaction(this.database.em.fork());
  }

  async transaction<T>(work: (tx: PostgresTransaction) => Promise<T>): Promise<T> {
    try {
      return await this.database.em.fork().transactional(async em => {
        const tx = new PostgresTransaction(em);
        await tx.rows("SET LOCAL lock_timeout = '4s'");
        await tx.rows("SET LOCAL statement_timeout = '8s'");
        return work(tx);
      });
    } catch (error) {
      if (['55P03', '40P01', '40001'].includes(sqlState(error) ?? '')) this.telemetry.lockConflict();
      throw error;
    }
  }

  async ping(): Promise<void> {
    await this.session.rows('SELECT 1');
  }

  async wallet(id: string): Promise<Wallet | undefined> {
    const row = await this.database.em.fork().findOne(WalletRow, { id });
    return row ? asWallet(row) : undefined;
  }

  wager(id: string): Promise<StoredWager | undefined> {
    return this.session.findWager(id);
  }

  externalWager(providerId: string, externalId: string): Promise<StoredWager | undefined> {
    return this.session.findByExternal(providerId, externalId);
  }

  async ledger(walletId: string, beforeVersion: number | undefined, limit: number): Promise<LedgerPage> {
    const rows = await this.session.rows<LedgerRow>(
      `SELECT * FROM wallet_ledger WHERE wallet_id = ? ${beforeVersion === undefined ? '' : 'AND wallet_version < ?'}
        ORDER BY wallet_version DESC LIMIT ?`,
      beforeVersion === undefined ? [walletId, limit + 1] : [walletId, beforeVersion, limit + 1],
    );
    return { entries: rows.slice(0, limit).map(asLedger), hasMore: rows.length > limit };
  }

  async reconcile(walletId: string): Promise<Reconciliation | undefined> {
    const [row] = await this.session.rows<{
      currency: string; stored: string; calculated: string; difference: string; count: string;
    }>(
      `SELECT w.currency, w.balance::text AS stored, agg.total::text AS calculated,
              (w.balance - agg.total)::text AS difference, agg.count::text
         FROM wallets w CROSS JOIN LATERAL (
           SELECT coalesce(sum(CASE direction WHEN 'CREDIT' THEN amount ELSE -amount END), 0.00) AS total, count(*) AS count
             FROM wallet_ledger WHERE wallet_id = w.id
         ) agg WHERE w.id = ?`, [walletId],
    );
    if (!row) return undefined;
    return {
      walletId, storedBalance: { amount: row.stored, currency: row.currency },
      calculatedBalance: { amount: row.calculated, currency: row.currency },
      difference: { amount: row.difference, currency: row.currency },
      consistent: row.stored === row.calculated, checkedEntries: Number(row.count),
    };
  }

  async dueReferences(limit: number): Promise<DueReference[]> {
    return this.session.rows<DueReference>(
      `SELECT id, wallet_id AS "walletId" FROM (
         SELECT DISTINCT ON (wallet_id) id, wallet_id, next_attempt_at FROM wagers
          WHERE status = 'PENDING_REFERENCE' AND next_attempt_at <= clock_timestamp()
          ORDER BY wallet_id, next_attempt_at, id
       ) next_per_wallet ORDER BY next_attempt_at, id LIMIT ?`, [limit],
    );
  }

  async relayOne(publish: (event: EventEnvelope) => Promise<void>): Promise<'idle' | 'published' | 'retry'> {
    return this.transaction(async tx => {
      const [row] = await tx.rows<OutboxRow>(
        `SELECT o.id, o.payload, o.attempts, o.next_attempt_at FROM outbox o
          WHERE o.published_at IS NULL AND o.next_attempt_at <= clock_timestamp()
            AND NOT EXISTS (
              SELECT 1 FROM outbox p WHERE p.aggregate_id = o.aggregate_id
               AND p.published_at IS NULL AND p.position < o.position
            )
          ORDER BY o.next_attempt_at, o.position LIMIT 1 FOR UPDATE OF o SKIP LOCKED`,
      );
      if (!row) return 'idle';
      const message = OutboxMessage.rehydrate({
        event: row.payload, attempts: row.attempts, nextAttemptAt: new Date(row.next_attempt_at),
      });
      try {
        await publish(message.state.event);
      } catch {
        const nextAttemptAt = message.scheduleRetry(new Date());
        await tx.rows('UPDATE outbox SET attempts = ?, next_attempt_at = ? WHERE id = ?',
          [message.state.attempts, nextAttemptAt, row.id]);
        return 'retry';
      }
      message.markPublished(new Date());
      await tx.rows('UPDATE outbox SET attempts = ?, published_at = ? WHERE id = ?',
        [message.state.attempts, message.state.publishedAt, row.id]);
      return 'published';
    });
  }

  async outboxLagSeconds(): Promise<number> {
    const [row] = await this.session.rows<{ lag: string }>(
      `SELECT coalesce(extract(epoch FROM clock_timestamp() - min(occurred_at)), 0)::text AS lag
         FROM outbox WHERE published_at IS NULL`,
    );
    return Math.max(0, Number(row?.lag ?? 0));
  }
}
