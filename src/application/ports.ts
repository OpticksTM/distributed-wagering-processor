import type { EventEnvelope } from '../domain/events';
import type { InboxMessage } from '../domain/messages';
import type { MoneyProps } from '../domain/money';
import type { FailureCode, Status, Wallet, WalletLedgerEntry, WagerTransaction } from '../domain/wagering';
import type { Trace } from './contracts';

export interface WagerResult {
  readonly transactionId: string;
  readonly status: Status;
  readonly balance: MoneyProps;
  readonly failureCode?: FailureCode;
}

export interface StoredWager {
  readonly transaction: WagerTransaction;
  readonly receipt?: WagerResult;
  readonly result?: WagerResult;
  readonly nextAttemptAt?: Date;
  readonly attempts: number;
}

export interface DueReference {
  readonly id: string;
  readonly walletId: string;
}

export interface LedgerPage {
  readonly entries: readonly WalletLedgerEntry[];
  readonly hasMore: boolean;
}

export interface Reconciliation {
  readonly walletId: string;
  readonly storedBalance: MoneyProps;
  readonly calculatedBalance: MoneyProps;
  readonly difference: MoneyProps;
  readonly consistent: boolean;
  readonly checkedEntries: number;
}

export interface WageringTransaction {
  insertWallet(wallet: Wallet): Promise<boolean>;
  lockWallet(id: string, skipLocked?: boolean): Promise<Wallet | undefined>;
  saveWallet(wallet: Wallet): Promise<void>;
  appendLedger(entry: WalletLedgerEntry): Promise<void>;
  reserveWager(transaction: WagerTransaction): Promise<boolean>;
  findCollisions(providerId: string, externalId: string, key: string): Promise<StoredWager[]>;
  findWager(id: string): Promise<StoredWager | undefined>;
  findByExternal(providerId: string, externalId: string): Promise<StoredWager | undefined>;
  alreadyReversed(referenceId: string, kind: 'REFUND' | 'ROLLBACK'): Promise<boolean>;
  saveOutcome(transaction: WagerTransaction, result: WagerResult, attempts: number, nextAttemptAt?: Date): Promise<void>;
  reserveInbox(message: InboxMessage): Promise<'new' | 'duplicate' | 'conflict'>;
  completeInbox(message: InboxMessage): Promise<void>;
  enqueue(event: EventEnvelope): Promise<void>;
}

export interface WageringStore {
  transaction<T>(work: (tx: WageringTransaction) => Promise<T>): Promise<T>;
  wallet(id: string): Promise<Wallet | undefined>;
  wager(id: string): Promise<StoredWager | undefined>;
  externalWager(providerId: string, externalId: string): Promise<StoredWager | undefined>;
  ledger(walletId: string, beforeVersion: number | undefined, limit: number): Promise<LedgerPage>;
  reconcile(walletId: string): Promise<Reconciliation | undefined>;
  dueReferences(limit: number): Promise<DueReference[]>;
}

export interface Telemetry {
  log(level: 'info' | 'warn' | 'error', event: string, trace?: Partial<Trace>, code?: string): void;
  transaction(status: Status): void;
  duplicate(source: 'inbox' | 'wager'): void;
  observe(operation: string, seconds: number): void;
  lockConflict(): void;
  reconciliationMismatch(): void;
  retry(source: 'sqs' | 'outbox' | 'reference'): void;
}
