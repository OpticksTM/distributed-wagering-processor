import type { EventEnvelope } from './events';

interface InboxState {
  readonly consumerName: string;
  readonly messageId: string;
  readonly payloadHash: string;
  readonly receivedAt: Date;
  readonly processedAt?: Date;
}

export class InboxMessage {
  private constructor(private current: InboxState) {}

  static receive(state: Omit<InboxState, 'processedAt'>): InboxMessage {
    return new InboxMessage({ ...state });
  }

  static rehydrate(state: InboxState): InboxMessage {
    return new InboxMessage({ ...state });
  }

  get state(): InboxState {
    return this.current;
  }

  isProcessed(): boolean {
    return this.current.processedAt !== undefined;
  }

  matchesPayload(hash: string): boolean {
    return this.current.payloadHash === hash;
  }

  markProcessed(at: Date): void {
    if (this.isProcessed()) throw new Error('Inbox message already processed');
    this.current = { ...this.current, processedAt: at };
  }
}

interface OutboxState {
  readonly event: EventEnvelope;
  readonly attempts: number;
  readonly nextAttemptAt?: Date;
  readonly publishedAt?: Date;
}

export class OutboxMessage {
  private constructor(private current: OutboxState) {}

  static enqueue(event: EventEnvelope): OutboxMessage {
    return new OutboxMessage({ event, attempts: 0 });
  }

  static rehydrate(state: OutboxState): OutboxMessage {
    return new OutboxMessage({ ...state });
  }

  get state(): OutboxState {
    return this.current;
  }

  markPublished(at: Date): void {
    this.assertPending();
    this.current = { ...this.current, attempts: this.current.attempts + 1, publishedAt: at };
  }

  scheduleRetry(at: Date): Date {
    this.assertPending();
    const delaySeconds = Math.min(300, 2 ** Math.min(this.current.attempts, 9));
    const nextAttemptAt = new Date(at.getTime() + delaySeconds * 1000);
    this.current = { ...this.current, attempts: this.current.attempts + 1, nextAttemptAt };
    return nextAttemptAt;
  }

  private assertPending(): void {
    if (this.current.publishedAt) throw new Error('Outbox message already published');
  }
}
