import { randomUUID } from 'node:crypto';
import {
  WagerTransactionFailed, WagerTransactionPendingReference, WagerTransactionProcessed,
  WagerTransactionRejected, WalletBalanceChanged,
} from '../domain/events';
import { Money } from '../domain/money';
import { InboxMessage } from '../domain/messages';
import {
  decideWager, Wallet, WalletLedgerEntry, WagerTransaction, type WagerDecision,
} from '../domain/wagering';
import { ApplicationError, businessHash, openingInput, type Submission, type Trace } from './contracts';
import type {
  DueReference, StoredWager, Telemetry, WageringStore, WageringTransaction, WagerResult,
} from './ports';

interface ReferencePolicy {
  readonly initialDelayMs: number;
  readonly maxDelayMs: number;
  readonly ttlMs: number;
}

interface ProcessingResult {
  readonly result: WagerResult;
  readonly replay: boolean;
  readonly inboxDuplicate: boolean;
}

export class WageringService {
  constructor(
    private readonly store: WageringStore,
    private readonly telemetry: Telemetry,
    private readonly referencePolicy: ReferencePolicy,
  ) {}

  async openWallet(playerId: string, balance: Money, correlationId: string) {
    const at = new Date();
    const wallet = Wallet.open(randomUUID(), playerId, balance, at);
    await this.store.transaction(async tx => {
      if (!await tx.insertWallet(wallet)) {
        throw new ApplicationError('CONFLICT', 'A wallet already exists for this player and currency');
      }
      if (balance.isZero()) return;
      const input = openingInput(wallet.state.id, playerId, balance);
      const transaction = WagerTransaction.create({
        ...input, id: randomUUID(), idempotencyKey: wallet.state.id, payloadHash: businessHash(input),
        createdAt: at, correlationId,
      });
      if (!await tx.reserveWager(transaction)) throw new Error('Opening transaction collision');
      transaction.markProcessed(undefined, at);
      const entry = WalletLedgerEntry.create({
        id: randomUUID(), walletId: wallet.state.id, transactionId: transaction.state.id,
        direction: 'CREDIT', money: balance, balanceBefore: Money.zero(balance.currency),
        balanceAfter: balance, walletVersion: 1, createdAt: at,
      });
      await tx.appendLedger(entry);
      await tx.saveOutcome(transaction, this.snapshot(transaction, wallet), 0);
      await tx.enqueue(WagerTransactionProcessed.from(transaction.state, at).toJSON());
      await tx.enqueue(WalletBalanceChanged.from(transaction.state, entry, at).toJSON());
    });
    if (balance.isPositive()) this.telemetry.transaction('PROCESSED');
    return this.walletView(wallet);
  }

  async submit(submission: Submission, fail = false) {
    const started = performance.now();
    const { input, idempotencyKey, trace, message } = submission;
    const payloadHash = businessHash(input);
    try {
      const outcome = await this.store.transaction(async tx => {
        const delivery = message
          ? InboxMessage.receive({ ...message, payloadHash, receivedAt: new Date() })
          : undefined;
        const inbox = delivery ? await tx.reserveInbox(delivery) : 'new';
        if (inbox === 'conflict') throw new ApplicationError('INBOX_CONFLICT', 'Message ID reused with different content');
        const existing = await this.replay(
          tx, input.providerId, input.externalTransactionId, idempotencyKey, payloadHash,
          inbox === 'duplicate' ? 'INBOX_CONFLICT' : 'CONFLICT',
        );
        let result: ProcessingResult;
        if (existing) {
          result = { result: existing, replay: true, inboxDuplicate: inbox === 'duplicate' };
        } else {
          if (inbox === 'duplicate') throw new ApplicationError('INBOX_CONFLICT', 'Message ID reused with different key');
          const wallet = await tx.lockWallet(input.walletId);
          if (!wallet) throw new ApplicationError('NOT_FOUND', 'Wallet not found');

          const at = new Date();
          const transaction = WagerTransaction.create({
            ...input, idempotencyKey, payloadHash, id: randomUUID(), createdAt: at,
            correlationId: trace.correlationId, causationId: message?.messageId,
          });
          if (await tx.reserveWager(transaction)) {
            const stored = { transaction, attempts: 0 };
            const processed = fail
              ? await this.fail(tx, stored, wallet, at)
              : await this.apply(tx, stored, wallet, at);
            result = { result: processed, replay: false, inboxDuplicate: false };
          } else {
            const raced = await this.replay(tx, input.providerId, input.externalTransactionId, idempotencyKey, payloadHash);
            if (!raced) throw new Error('Conflicting wager disappeared');
            result = { result: raced, replay: true, inboxDuplicate: false };
          }
        }
        if (delivery && inbox === 'new') {
          delivery.markProcessed(new Date());
          await tx.completeInbox(delivery);
        }
        return result;
      });
      if (outcome.inboxDuplicate) this.telemetry.duplicate('inbox');
      if (outcome.replay) this.telemetry.duplicate('wager');
      else this.telemetry.transaction(outcome.result.status);
      this.telemetry.log('info', outcome.replay ? 'wager_replay' : 'wager_committed',
        { ...trace, transactionId: outcome.result.transactionId }, outcome.result.status);
      return { ...outcome.result, idempotentReplay: outcome.replay };
    } finally {
      this.telemetry.observe('submit', (performance.now() - started) / 1000);
    }
  }

  async reprocess(due: DueReference): Promise<void> {
    const outcome = await this.store.transaction(async tx => {
      const wallet = await tx.lockWallet(due.walletId, true);
      if (!wallet) return undefined;
      const stored = await tx.findWager(due.id);
      const at = new Date();
      if (!stored || stored.transaction.state.status !== 'PENDING_REFERENCE' ||
          !stored.nextAttemptAt || stored.nextAttemptAt > at) return undefined;
      const result = await this.apply(tx, stored, wallet, at);
      return { result, state: stored.transaction.state };
    });
    if (!outcome) return;
    const { result, state } = outcome;
    this.telemetry.retry('reference');
    if (result.status !== 'PENDING_REFERENCE') this.telemetry.transaction(result.status);
    this.telemetry.log('info', 'reference_reprocessed', {
      correlationId: state.correlationId, messageId: state.causationId,
      transactionId: state.id, walletId: state.walletId, providerId: state.providerId,
    }, result.status);
  }

  async wallet(id: string) {
    const wallet = await this.store.wallet(id);
    if (!wallet) throw new ApplicationError('NOT_FOUND', 'Wallet not found');
    return this.walletView(wallet);
  }

  async ledger(id: string, cursor: string | undefined, limit: number) {
    const before = cursor ? this.decodeCursor(id, cursor) : undefined;
    await this.wallet(id);
    const page = await this.store.ledger(id, before, limit);
    const last = page.entries.at(-1);
    return {
      entries: page.entries,
      nextCursor: page.hasMore && last ? Buffer.from(`${id}:${last.walletVersion}`).toString('base64url') : null,
    };
  }

  async wager(id: string) {
    return this.wagerView(await this.store.wager(id));
  }

  async providerWager(providerId: string, externalId: string) {
    return this.wagerView(await this.store.externalWager(providerId, externalId));
  }

  async reconcile(id: string, trace: Trace) {
    const result = await this.store.reconcile(id);
    if (!result) throw new ApplicationError('NOT_FOUND', 'Wallet not found');
    if (!result.consistent) {
      this.telemetry.reconciliationMismatch();
      this.telemetry.log('warn', 'reconciliation_mismatch', { ...trace, walletId: id });
    }
    return result;
  }

  private async replay(
    tx: WageringTransaction, provider: string, external: string, key: string, hash: string,
    conflict: 'CONFLICT' | 'INBOX_CONFLICT' = 'CONFLICT',
  ) {
    const conflicts = await tx.findCollisions(provider, external, key);
    if (!conflicts.length) return undefined;
    const existing = conflicts[0];
    if (conflicts.length !== 1 || !existing || existing.transaction.state.idempotencyKey !== key ||
        !existing.transaction.matchesPayload(hash)) {
      const message = conflict === 'INBOX_CONFLICT'
        ? 'Message ID reused with a different idempotency key'
        : 'Idempotency key or provider transaction already used';
      throw new ApplicationError(conflict, message);
    }
    if (!existing.receipt) throw new Error('Committed wager is missing its original response');
    return existing.receipt;
  }

  private async apply(tx: WageringTransaction, stored: StoredWager, wallet: Wallet, at: Date): Promise<WagerResult> {
    const transaction = stored.transaction;
    const original = transaction.state;
    const expiry = original.createdAt.getTime() + this.referencePolicy.ttlMs;
    let decision: WagerDecision;
    if (original.status === 'PENDING_REFERENCE' && at.getTime() >= expiry) {
      decision = { type: 'reject', code: 'REFERENCE_NOT_FOUND' };
    } else {
      const reference = original.referenceExternalTransactionId === undefined
        ? undefined
        : (await tx.findByExternal(original.providerId, original.referenceExternalTransactionId))?.transaction;
      const reversal = original.kind === 'REFUND' || original.kind === 'ROLLBACK';
      const alreadyReversed = reversal && reference
        ? await tx.alreadyReversed(reference.state.id, original.kind)
        : false;
      decision = decideWager(transaction, wallet, reference, alreadyReversed);
    }

    let nextAttemptAt: Date | undefined;
    switch (decision.type) {
      case 'wait': {
        transaction.markPendingReference();
        const delay = Math.min(this.referencePolicy.maxDelayMs, this.referencePolicy.initialDelayMs * 2 ** Math.min(stored.attempts, 30));
        nextAttemptAt = new Date(Math.min(expiry, at.getTime() + delay));
        if (original.status !== 'PENDING_REFERENCE') {
          await tx.enqueue(WagerTransactionPendingReference.from(transaction.state, at).toJSON());
        }
        break;
      }
      case 'reject':
        transaction.reject(decision.code, at);
        await tx.enqueue(WagerTransactionRejected.from(transaction.state, at).toJSON());
        break;
      case 'apply': {
        transaction.markProcessed(decision.reference?.state.id, at);
        await tx.enqueue(WagerTransactionProcessed.from(transaction.state, at).toJSON());
        if (transaction.affectsBalance()) {
          const direction = transaction.ledgerDirectionFor(decision.reference);
          const movement = direction === 'DEBIT' ? wallet.debit(original.money, at) : wallet.credit(original.money, at);
          const entry = WalletLedgerEntry.create({
            ...movement, id: randomUUID(), walletId: original.walletId, transactionId: original.id,
            walletVersion: wallet.state.version, createdAt: at,
          });
          await tx.saveWallet(wallet);
          await tx.appendLedger(entry);
          await tx.enqueue(WalletBalanceChanged.from(transaction.state, entry, at).toJSON());
        }
        break;
      }
    }
    const result = this.snapshot(transaction, wallet);
    await tx.saveOutcome(transaction, result, stored.attempts + (decision.type === 'wait' ? 1 : 0), nextAttemptAt);
    return result;
  }

  private async fail(tx: WageringTransaction, stored: StoredWager, wallet: Wallet, at: Date): Promise<WagerResult> {
    stored.transaction.fail(at);
    const result = this.snapshot(stored.transaction, wallet);
    await tx.enqueue(WagerTransactionFailed.from(stored.transaction.state, at).toJSON());
    await tx.saveOutcome(stored.transaction, result, stored.attempts);
    return result;
  }

  private snapshot(transaction: WagerTransaction, wallet: Wallet): WagerResult {
    const { id, status, failureCode } = transaction.state;
    return { transactionId: id, status, failureCode, balance: wallet.state.balance.toJSON() };
  }

  private walletView(wallet: Wallet) {
    return { ...wallet.state, currency: wallet.state.balance.currency, balance: wallet.state.balance.toJSON() };
  }

  private wagerView(stored: StoredWager | undefined) {
    if (!stored) throw new ApplicationError('NOT_FOUND', 'Transaction not found');
    const { payloadHash, idempotencyKey, correlationId, causationId, ...state } = stored.transaction.state;
    return { ...state, balance: stored.result?.balance, nextAttemptAt: stored.nextAttemptAt };
  }

  private decodeCursor(walletId: string, cursor: string): number {
    if (!/^[a-zA-Z0-9_-]{1,80}$/.test(cursor)) throw new ApplicationError('INVALID_REQUEST', 'Invalid ledger cursor');
    const raw = Buffer.from(cursor, 'base64url').toString('utf8');
    const [id, version, extra] = raw.split(':');
    if (id !== walletId || !version || !/^\d{1,10}$/.test(version) || extra !== undefined ||
        Buffer.from(raw).toString('base64url') !== cursor || +version < 1 || +version > 2147483647) {
      throw new ApplicationError('INVALID_REQUEST', 'Invalid ledger cursor');
    }
    return +version;
  }
}
