import { createHash } from 'node:crypto';
import { Money } from '../domain/money';
import { publicKinds, type PublicKind, type WagerInput } from '../domain/wagering';

export type ErrorKind = 'INVALID_REQUEST' | 'CONFLICT' | 'NOT_FOUND' | 'INBOX_CONFLICT';

export class ApplicationError extends Error {
  constructor(readonly kind: ErrorKind, message: string) {
    super(message);
  }
}

export interface Trace {
  readonly correlationId: string;
  readonly messageId?: string;
  readonly transactionId?: string;
  readonly walletId?: string;
  readonly providerId?: string;
}

export interface IncomingMessage {
  readonly consumerName: string;
  readonly messageId: string;
}

export interface Submission {
  readonly input: WagerInput;
  readonly idempotencyKey: string;
  readonly trace: Trace;
  readonly message?: IncomingMessage;
}

export interface ProviderIdentityPort {
  authorize(providerId: string | undefined): boolean | Promise<boolean>;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const INTERNAL_PROVIDER = '__opening__';

export function record(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new ApplicationError('INVALID_REQUEST', 'Expected a JSON object');
  }
  return value as Record<string, unknown>;
}

export function identifier(value: unknown, name: string): string {
  if (typeof value !== 'string' || !value.length || value.length > 200 ||
      value !== value.trim() || /[\u0000-\u001f\u007f]/.test(value)) {
    throw new ApplicationError('INVALID_REQUEST', `Invalid ${name}`);
  }
  return value;
}

export function uuid(value: unknown, name: string): string {
  if (typeof value !== 'string' || !UUID.test(value)) {
    throw new ApplicationError('INVALID_REQUEST', `Invalid ${name}`);
  }
  return value.toLowerCase();
}

export function providerIdentifier(value: unknown): string {
  const providerId = identifier(value, 'providerId');
  if (providerId === INTERNAL_PROVIDER) throw new ApplicationError('INVALID_REQUEST', 'Reserved providerId');
  return providerId;
}

export function moneyInput(value: unknown): Money {
  const input = record(value);
  if (typeof input.amount !== 'string' || typeof input.currency !== 'string' || input.amount.length > 128) {
    throw new ApplicationError('INVALID_REQUEST', 'Money must contain a decimal string and a currency');
  }
  try {
    return Money.from({ amount: input.amount, currency: input.currency });
  } catch {
    throw new ApplicationError('INVALID_REQUEST', 'Invalid amount or ISO 4217 currency');
  }
}

export function wagerInput(value: unknown): WagerInput {
  const input = record(value);
  const kind = input.kind as PublicKind;
  if (!publicKinds.includes(kind)) throw new ApplicationError('INVALID_REQUEST', 'Invalid transaction kind');

  const reference = input.referenceExternalTransactionId === undefined
    ? undefined
    : identifier(input.referenceExternalTransactionId, 'referenceExternalTransactionId');
  if ((kind === 'REFUND' || kind === 'ROLLBACK') && !reference) {
    throw new ApplicationError('INVALID_REQUEST', 'Reversal requires referenceExternalTransactionId');
  }
  if ((kind === 'BET' || kind === 'LOSS') && reference) {
    throw new ApplicationError('INVALID_REQUEST', 'This transaction kind does not accept a reference');
  }

  return {
    kind,
    providerId: providerIdentifier(input.providerId),
    externalTransactionId: identifier(input.externalTransactionId, 'externalTransactionId'),
    playerId: uuid(input.playerId, 'playerId'),
    walletId: uuid(input.walletId, 'walletId'),
    roundId: identifier(input.roundId, 'roundId'),
    gameId: identifier(input.gameId, 'gameId'),
    money: moneyInput(input.money),
    referenceExternalTransactionId: reference,
  };
}

export function openingInput(walletId: string, playerId: string, money: Money): WagerInput {
  return {
    walletId, playerId, money, providerId: INTERNAL_PROVIDER,
    externalTransactionId: walletId, roundId: walletId, gameId: 'opening', kind: 'OPENING',
  };
}

export function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return '[' + value.map(canonicalJson).join(',') + ']';
  if (value !== null && typeof value === 'object') {
    const fields = value as Record<string, unknown>;
    const entries = Object.keys(fields).sort().filter(key => fields[key] !== undefined);
    return '{' + entries.map(key => JSON.stringify(key) + ':' + canonicalJson(fields[key])).join(',') + '}';
  }
  return JSON.stringify(value) ?? 'null';
}

export function businessHash(input: WagerInput): string {
  const businessFields = { ...input, money: input.money.toJSON() };
  return createHash('sha256').update(canonicalJson(businessFields)).digest('hex');
}
