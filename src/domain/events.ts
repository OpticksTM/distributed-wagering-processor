import { randomUUID } from 'node:crypto';
import type { MoneyProps } from './money';
import type { Direction, FailureCode, WalletLedgerEntry, WagerState } from './wagering';

type WagerEventData = {
  readonly transactionId: string;
  readonly walletId: string;
  readonly providerId: string;
  readonly externalTransactionId: string;
  readonly kind: WagerState['kind'];
  readonly status: WagerState['status'];
  readonly money: MoneyProps;
  readonly failureCode?: FailureCode;
  readonly referenceExternalTransactionId?: string;
  readonly referenceTransactionId?: string;
};

function wagerData(state: WagerState): WagerEventData {
  const { id, walletId, providerId, externalTransactionId, kind, status, money,
    failureCode, referenceExternalTransactionId, referenceTransactionId } = state;
  return { transactionId: id, walletId, providerId, externalTransactionId, kind, status,
    money: money.toJSON(), failureCode, referenceExternalTransactionId, referenceTransactionId };
}

interface BalanceEventData {
  readonly walletId: string;
  readonly transactionId: string;
  readonly direction: Direction;
  readonly money: MoneyProps;
  readonly balanceBefore: MoneyProps;
  readonly balanceAfter: MoneyProps;
  readonly walletVersion: number;
}

export interface EventEnvelope {
  readonly eventId: string;
  readonly eventType: string;
  readonly version: number;
  readonly aggregateId: string;
  readonly correlationId: string;
  readonly causationId?: string;
  readonly occurredAt: string;
  readonly data: Readonly<object>;
}

export abstract class IntegrationEvent<T extends object> {
  abstract readonly eventType: string;
  readonly version = 1;
  readonly eventId = randomUUID();

  protected constructor(
    protected readonly aggregateId: string,
    protected readonly context: Pick<WagerState, 'correlationId' | 'causationId'>,
    protected readonly occurredAt: Date,
    protected readonly data: Readonly<T>,
  ) {}

  toJSON(): EventEnvelope {
    return {
      eventId: this.eventId, eventType: this.eventType, version: this.version,
      aggregateId: this.aggregateId, correlationId: this.context.correlationId,
      causationId: this.context.causationId, occurredAt: this.occurredAt.toISOString(), data: this.data,
    };
  }
}

export class WagerTransactionProcessed extends IntegrationEvent<WagerEventData> {
  readonly eventType = 'WagerTransactionProcessed';

  static from(state: WagerState, at: Date): WagerTransactionProcessed {
    return new WagerTransactionProcessed(state.walletId, state, at, wagerData(state));
  }
}

export class WagerTransactionRejected extends IntegrationEvent<WagerEventData> {
  readonly eventType = 'WagerTransactionRejected';

  static from(state: WagerState, at: Date): WagerTransactionRejected {
    return new WagerTransactionRejected(state.walletId, state, at, wagerData(state));
  }
}

export class WagerTransactionPendingReference extends IntegrationEvent<WagerEventData> {
  readonly eventType = 'WagerTransactionPendingReference';

  static from(state: WagerState, at: Date): WagerTransactionPendingReference {
    return new WagerTransactionPendingReference(state.walletId, state, at, wagerData(state));
  }
}

export class WagerTransactionFailed extends IntegrationEvent<WagerEventData> {
  readonly eventType = 'WagerTransactionFailed';

  static from(state: WagerState, at: Date): WagerTransactionFailed {
    return new WagerTransactionFailed(state.walletId, state, at, wagerData(state));
  }
}

export class WalletBalanceChanged extends IntegrationEvent<BalanceEventData> {
  readonly eventType = 'WalletBalanceChanged';

  static from(state: WagerState, entry: WalletLedgerEntry, at: Date): WalletBalanceChanged {
    return new WalletBalanceChanged(state.walletId, state, at, {
      walletId: entry.walletId, transactionId: entry.transactionId, direction: entry.direction,
      money: entry.money.toJSON(), balanceBefore: entry.balanceBefore.toJSON(),
      balanceAfter: entry.balanceAfter.toJSON(), walletVersion: entry.walletVersion,
    });
  }
}
