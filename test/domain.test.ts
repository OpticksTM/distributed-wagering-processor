import { describe, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { businessHash, canonicalJson, wagerInput } from '../src/application/contracts';
import { InboxMessage, OutboxMessage } from '../src/domain/messages';
import { Money } from '../src/domain/money';
import { decideWager, Wallet, WalletLedgerEntry, WagerTransaction, type Kind } from '../src/domain/wagering';

const at = new Date('2026-01-01T00:00:00.000Z');
const walletId = randomUUID();
const playerId = randomUUID();
const money = (amount: string, currency = 'BRL') => Money.from({ amount, currency });
const wallet = (amount = '100.00') => Wallet.open(walletId, playerId, money(amount), at);

function wager(kind: Kind, amount: string, referenceExternalTransactionId?: string, currency = 'BRL') {
  const id = randomUUID();
  return WagerTransaction.create({
    id, providerId: 'provider', externalTransactionId: id, idempotencyKey: id, payloadHash: 'hash',
    walletId, playerId, roundId: 'round', gameId: 'game', kind, money: money(amount, currency),
    referenceExternalTransactionId, createdAt: at, correlationId: id,
  });
}

describe('Money and ledger', () => {
  test('does exact decimal arithmetic, including amounts beyond safe integers', () => {
    expect(money('0.10').add(money('0.20')).toJSON()).toEqual({ amount: '0.30', currency: 'BRL' });
    expect(money('900719925474099300000000000000000000.01').add(money('0.02')).toString())
      .toBe('900719925474099300000000000000000000.03');
    expect(money('0.01').negate().toString()).toBe('-0.01');
    expect(money('0001.2').toString()).toBe('1.20');
  });

  test('rejects invalid input and conflicting currencies', () => {
    for (const value of ['', ' ', 'NaN', 'Infinity', '1e2', '1.001', '-1.00', '0.3050', '1\n', '.5', '+1', ' 1', '1.']) {
      expect(() => money(value)).toThrow();
    }
    expect(() => money('1', 'ZZZ')).toThrow();
    expect(() => money('1').add(money('1', 'USD'))).toThrow('Currency mismatch');
    expect(() => money('1000000000000000000000000000000000000')).toThrow();
  });

  test('increments versions only for movements, disallows negative balance and validates immutable entries', () => {
    const account = wallet();
    const debit = account.debit(money('80'), at);
    expect(account.state.version).toBe(2);
    expect(account.state.balance.toString()).toBe('20.00');
    expect(() => account.debit(money('20.01'), at)).toThrow();
    expect(() => account.credit(money('0'), at)).toThrow();
    expect(account.state.version).toBe(2);
    const entry = WalletLedgerEntry.create({
      ...debit, id: randomUUID(), walletId, transactionId: randomUUID(), walletVersion: 2, createdAt: at,
    });
    expect(entry.isBalanced()).toBe(true);
    expect(Object.isFrozen(entry)).toBe(true);
    entry.createdAt.setTime(0);
    expect(entry.createdAt).toEqual(at);
    expect(() => WalletLedgerEntry.create({ ...entry.toJSON(), balanceAfter: money('19.99') })).toThrow();
  });
});

describe('Wager rules', () => {
  test('distinguishes bets, wins, losses, opening and terminal transactions', () => {
    const bet = wager('BET', '80');
    const loss = wager('LOSS', '0');
    expect(bet.ledgerDirectionFor()).toBe('DEBIT');
    expect(wager('WIN', '5').ledgerDirectionFor()).toBe('CREDIT');
    expect(wager('OPENING', '5').ledgerDirectionFor()).toBe('CREDIT');
    expect(loss.affectsBalance()).toBe(false);
    expect(() => loss.ledgerDirectionFor()).toThrow();
    expect(decideWager(bet, wallet('50'), undefined, false)).toEqual({ type: 'reject', code: 'INSUFFICIENT_FUNDS' });
    expect(decideWager(wager('WIN', '1', undefined, 'USD'), wallet(), undefined, false))
      .toEqual({ type: 'reject', code: 'CURRENCY_MISMATCH' });
    bet.markProcessed(undefined, at);
    expect(() => bet.reject('INSUFFICIENT_FUNDS', at)).toThrow();
    const failed = wager('BET', '5');
    failed.fail(at);
    expect(failed.state.failureCode).toBe('PROCESSING_FAILED');
    expect(() => failed.markProcessed(undefined, at)).toThrow();
    expect(() => wager('REFUND', '80')).toThrow();
  });

  test('validates reversal state, scope, amount, uniqueness and debit direction', () => {
    const bet = wager('BET', '80');
    const refund = wager('REFUND', '80', bet.state.externalTransactionId);
    expect(decideWager(refund, wallet(), undefined, false)).toEqual({ type: 'wait' });
    expect(decideWager(refund, wallet(), bet, false)).toEqual({ type: 'wait' });
    bet.markProcessed(undefined, at);
    expect(decideWager(refund, wallet(), bet, false)).toEqual({ type: 'apply', reference: bet });
    expect(decideWager(refund, wallet(), bet, true)).toEqual({ type: 'reject', code: 'REFERENCE_ALREADY_REVERSED' });
    expect(decideWager(refund, wallet(), WagerTransaction.rehydrate({ ...bet.state, roundId: 'different' }), false))
      .toEqual({ type: 'reject', code: 'REFERENCE_SCOPE_MISMATCH' });
    expect(decideWager(wager('REFUND', '0.01', bet.state.externalTransactionId), wallet(), bet, false))
      .toEqual({ type: 'reject', code: 'REFERENCE_AMOUNT_MISMATCH' });
    const win = wager('WIN', '80');
    win.markProcessed(undefined, at);
    const rollback = wager('ROLLBACK', '80', win.state.externalTransactionId);
    expect(rollback.ledgerDirectionFor(win)).toBe('DEBIT');
    expect(decideWager(rollback, wallet('50'), win, false))
      .toEqual({ type: 'reject', code: 'REVERSAL_WOULD_OVERDRAW' });
  });

  test('compares the idempotency key and canonical payload when deciding a replay', () => {
    const a = {
      walletId, playerId, kind: 'BET', providerId: 'provider', externalTransactionId: 'tx',
      roundId: 'r', gameId: 'g', money: { currency: 'BRL', amount: '1' },
    };
    const b = { ...a, money: { amount: '1.00', currency: 'BRL' }, ignoredTransportField: 'ignored' };
    const original = businessHash(wagerInput(a));
    const transaction = WagerTransaction.rehydrate({
      ...wager('BET', '1').state, idempotencyKey: 'provider:tx', payloadHash: original,
    });
    expect(transaction.matchesRequest('provider:tx', businessHash(wagerInput(b)))).toBe(true);
    expect(transaction.matchesRequest('provider:tx', businessHash(wagerInput({ ...b, gameId: 'other' })))).toBe(false);
    expect(transaction.matchesRequest('provider:another-key', original)).toBe(false);
    expect(businessHash(wagerInput({ ...b, gameId: 'other' }))).not.toBe(businessHash(wagerInput(b)));
    expect(canonicalJson({ b: 1, a: { d: 2, c: 'x' } })).toBe('{"a":{"c":"x","d":2},"b":1}');
    expect(() => wagerInput({ ...a, kind: 'OPENING' })).toThrow();
  });
});

describe('Inbox and outbox lifecycle', () => {
  test('an inbox message is completed once and preserves its payload hash', () => {
    const message = InboxMessage.receive({
      consumerName: 'wager-transactions', messageId: 'delivery-1', payloadHash: 'abc', receivedAt: at,
    });
    expect(message.matchesPayload('abc')).toBe(true);
    expect(message.matchesPayload('different')).toBe(false);
    expect(message.isProcessed()).toBe(false);
    message.markProcessed(at);
    const restored = InboxMessage.rehydrate(message.state);
    expect(restored.isProcessed()).toBe(true);
    expect(() => restored.markProcessed(at)).toThrow();
  });

  test('an outbox retry preserves the event ID and increases its delay until publication', () => {
    const event = {
      eventId: 'event-1', aggregateId: walletId, eventType: 'WalletBalanceChanged',
      version: 1, correlationId: 'trace-1', occurredAt: at.toISOString(), data: {},
    };
    const message = OutboxMessage.enqueue(event);
    const firstRetry = message.scheduleRetry(at);
    expect(firstRetry.getTime() - at.getTime()).toBe(1000);
    const restored = OutboxMessage.rehydrate(message.state);
    const secondRetry = restored.scheduleRetry(firstRetry);
    expect(secondRetry.getTime() - firstRetry.getTime()).toBe(2000);
    restored.markPublished(secondRetry);
    expect(restored.state.attempts).toBe(3);
    expect(restored.state.event.eventId).toBe('event-1');
    expect(restored.state.publishedAt).toEqual(secondRetry);
    expect(() => restored.scheduleRetry(secondRetry)).toThrow();
  });
});
