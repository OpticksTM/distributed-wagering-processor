import { Money } from './money';

export const publicKinds = ['BET', 'WIN', 'LOSS', 'REFUND', 'ROLLBACK'] as const;
export type PublicKind = (typeof publicKinds)[number];
export type Kind = PublicKind | 'OPENING';
export type Status = 'PENDING' | 'PENDING_REFERENCE' | 'PROCESSED' | 'REJECTED' | 'FAILED';
export type Direction = 'DEBIT' | 'CREDIT';
export type FailureCode =
  | 'PLAYER_MISMATCH'
  | 'CURRENCY_MISMATCH'
  | 'INVALID_AMOUNT'
  | 'INSUFFICIENT_FUNDS'
  | 'REVERSAL_WOULD_OVERDRAW'
  | 'BALANCE_LIMIT_EXCEEDED'
  | 'REFERENCE_NOT_FOUND'
  | 'REFERENCE_SCOPE_MISMATCH'
  | 'REFERENCE_KIND_INVALID'
  | 'REFERENCE_NOT_PROCESSED'
  | 'REFERENCE_AMOUNT_MISMATCH'
  | 'REFERENCE_ALREADY_REVERSED'
  | 'PROCESSING_FAILED';

export interface WagerInput {
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly playerId: string;
  readonly walletId: string;
  readonly roundId: string;
  readonly gameId: string;
  readonly kind: Kind;
  readonly money: Money;
  readonly referenceExternalTransactionId?: string;
}

export interface WagerState extends WagerInput {
  readonly id: string;
  readonly idempotencyKey: string;
  readonly payloadHash: string;
  readonly createdAt: Date;
  readonly correlationId: string;
  readonly causationId?: string;
  readonly status: Status;
  readonly referenceTransactionId?: string;
  readonly failureCode?: FailureCode;
  readonly processedAt?: Date;
}

export class WagerTransaction {
  private constructor(private current: WagerState) {}

  static create(props: Omit<WagerState, 'status' | 'processedAt' | 'failureCode' | 'referenceTransactionId'>): WagerTransaction {
    if ((props.kind === 'REFUND' || props.kind === 'ROLLBACK') && !props.referenceExternalTransactionId) {
      throw new RangeError('Reversal requires a transaction reference');
    }
    return new WagerTransaction({ ...props, status: 'PENDING' });
  }

  static rehydrate(state: WagerState): WagerTransaction {
    return new WagerTransaction({ ...state });
  }

  get state(): WagerState {
    return this.current;
  }

  isTerminal(): boolean {
    return this.current.status === 'PROCESSED' || this.current.status === 'REJECTED' || this.current.status === 'FAILED';
  }

  requiresReference(): boolean {
    return this.current.kind === 'REFUND' || this.current.kind === 'ROLLBACK';
  }

  affectsBalance(): boolean {
    return this.current.kind !== 'LOSS';
  }

  matchesRequest(key: string, hash: string): boolean {
    return this.current.idempotencyKey === key && this.current.payloadHash === hash;
  }

  markPendingReference(): void {
    this.assertActive();
    if (!this.current.referenceExternalTransactionId) throw new Error('Missing external reference');
    this.current = { ...this.current, status: 'PENDING_REFERENCE' };
  }

  markProcessed(referenceTransactionId: string | undefined, at: Date): void {
    this.assertActive();
    this.current = { ...this.current, referenceTransactionId, status: 'PROCESSED', processedAt: at };
  }

  reject(failureCode: FailureCode, at: Date): void {
    this.assertActive();
    this.current = { ...this.current, failureCode, status: 'REJECTED', processedAt: at };
  }

  fail(at: Date): void {
    this.assertActive();
    this.current = { ...this.current, failureCode: 'PROCESSING_FAILED', status: 'FAILED', processedAt: at };
  }

  ledgerDirectionFor(reference?: WagerTransaction): Direction {
    switch (this.current.kind) {
      case 'BET': return 'DEBIT';
      case 'OPENING':
      case 'WIN':
      case 'REFUND': return 'CREDIT';
      case 'ROLLBACK':
        if (reference?.state.kind === 'BET') return 'CREDIT';
        if (reference?.state.kind === 'WIN' || reference?.state.kind === 'REFUND') return 'DEBIT';
        throw new Error('Unsupported rollback reference');
      case 'LOSS': throw new Error('Loss has no ledger direction');
    }
  }

  private assertActive(): void {
    if (this.isTerminal()) throw new Error('Invalid transaction state transition');
  }
}

export interface WalletState {
  readonly id: string;
  readonly playerId: string;
  readonly balance: Money;
  readonly version: number;
  readonly createdAt: Date;
  readonly updatedAt: Date;
}

type Movement = Pick<LedgerState, 'direction' | 'money' | 'balanceBefore' | 'balanceAfter'>;

export class Wallet {
  private constructor(private current: WalletState) {}

  static open(id: string, playerId: string, initialBalance: Money, at: Date): Wallet {
    if (initialBalance.isNegative() || initialBalance.exceedsStorageLimit()) {
      throw new RangeError('Invalid opening balance');
    }
    return new Wallet({ id, playerId, balance: initialBalance, version: 1, createdAt: at, updatedAt: at });
  }

  static rehydrate(state: WalletState): Wallet {
    return new Wallet({ ...state });
  }

  get state(): WalletState {
    return this.current;
  }

  debit(money: Money, at: Date): Movement {
    return this.move('DEBIT', money, at);
  }

  credit(money: Money, at: Date): Movement {
    return this.move('CREDIT', money, at);
  }

  private move(direction: Direction, money: Money, at: Date): Movement {
    if (!money.isPositive()) throw new RangeError('Movement amount must be positive');
    const balanceBefore = this.current.balance;
    const balanceAfter = direction === 'DEBIT' ? balanceBefore.subtract(money) : balanceBefore.add(money);
    if (balanceAfter.isNegative() || balanceAfter.exceedsStorageLimit()) throw new RangeError('Invalid wallet balance');
    this.current = { ...this.current, balance: balanceAfter, version: this.current.version + 1, updatedAt: at };
    return { direction, money, balanceBefore, balanceAfter };
  }
}

export interface LedgerState {
  readonly id: string;
  readonly walletId: string;
  readonly transactionId: string;
  readonly direction: Direction;
  readonly money: Money;
  readonly balanceBefore: Money;
  readonly balanceAfter: Money;
  readonly walletVersion: number;
  readonly createdAt: Date;
}

export class WalletLedgerEntry implements LedgerState {
  readonly id: string;
  readonly walletId: string;
  readonly transactionId: string;
  readonly direction: Direction;
  readonly money: Money;
  readonly balanceBefore: Money;
  readonly balanceAfter: Money;
  readonly walletVersion: number;
  readonly #createdAtMillis: number;

  private constructor(state: LedgerState) {
    this.id = state.id;
    this.walletId = state.walletId;
    this.transactionId = state.transactionId;
    this.direction = state.direction;
    this.money = state.money;
    this.balanceBefore = state.balanceBefore;
    this.balanceAfter = state.balanceAfter;
    this.walletVersion = state.walletVersion;
    this.#createdAtMillis = state.createdAt.getTime();
    Object.freeze(this);
  }

  static create(state: LedgerState): WalletLedgerEntry {
    const entry = new WalletLedgerEntry(state);
    if (!state.money.isPositive() || state.balanceBefore.isNegative() || state.balanceAfter.isNegative() ||
        !entry.isBalanced()) throw new RangeError('Invalid ledger entry');
    return entry;
  }

  static rehydrate(state: LedgerState): WalletLedgerEntry {
    return new WalletLedgerEntry(state);
  }

  get createdAt(): Date {
    return new Date(this.#createdAtMillis);
  }

  toJSON(): LedgerState {
    return { ...this, createdAt: this.createdAt };
  }

  isBalanced(): boolean {
    const expected = this.direction === 'DEBIT'
      ? this.balanceBefore.subtract(this.money)
      : this.balanceBefore.add(this.money);
    return expected.equals(this.balanceAfter);
  }
}

export type WagerDecision =
  | { readonly type: 'apply'; readonly reference?: WagerTransaction }
  | { readonly type: 'wait' }
  | { readonly type: 'reject'; readonly code: FailureCode };

export function decideWager(
  transaction: WagerTransaction,
  wallet: Wallet,
  reference: WagerTransaction | undefined,
  alreadyReversed: boolean,
): WagerDecision {
  const { money, kind, playerId, walletId, providerId, roundId } = transaction.state;
  const reject = (code: FailureCode): WagerDecision => ({ type: 'reject', code });

  if (playerId !== wallet.state.playerId) return reject('PLAYER_MISMATCH');
  if (money.currency !== wallet.state.balance.currency) return reject('CURRENCY_MISMATCH');
  if (transaction.affectsBalance() && !money.isPositive()) return reject('INVALID_AMOUNT');
  // WIN's optional reference is validated when supplied, as are mandatory reversal references.
  if (transaction.state.referenceExternalTransactionId) {
    if (!reference) return { type: 'wait' };
    const original = reference.state;
    if (original.providerId !== providerId || original.playerId !== playerId ||
        original.walletId !== walletId || original.money.currency !== money.currency ||
        original.roundId !== roundId) return reject('REFERENCE_SCOPE_MISMATCH');
    const allowedKinds: readonly Kind[] = kind === 'ROLLBACK' ? ['BET', 'WIN', 'REFUND'] : ['BET'];
    if (!allowedKinds.includes(original.kind)) return reject('REFERENCE_KIND_INVALID');
    if (!reference.isTerminal()) return { type: 'wait' };
    if (original.status !== 'PROCESSED') return reject('REFERENCE_NOT_PROCESSED');
    if (transaction.requiresReference() && !original.money.equals(money)) return reject('REFERENCE_AMOUNT_MISMATCH');
    if (alreadyReversed) return reject('REFERENCE_ALREADY_REVERSED');
  }

  if (transaction.affectsBalance()) {
    const direction = transaction.ledgerDirectionFor(reference);
    if (direction === 'DEBIT' && wallet.state.balance.isLessThan(money)) {
      return reject(kind === 'BET' ? 'INSUFFICIENT_FUNDS' : 'REVERSAL_WOULD_OVERDRAW');
    }
    if (direction === 'CREDIT' && wallet.state.balance.add(money).exceedsStorageLimit()) {
      return reject('BALANCE_LIMIT_EXCEEDED');
    }
  }
  return { type: 'apply', reference };
}
