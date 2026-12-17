import { Counter, Gauge, Histogram, Registry } from 'prom-client';
import type { Trace } from '../application/contracts';
import type { Telemetry } from '../application/ports';
import type { Status } from '../domain/wagering';

export class Metrics implements Telemetry {
  readonly registry = new Registry();

  private readonly transactions = new Counter({
    name: 'wagering_transactions_total', help: 'Committed wager outcomes', labelNames: ['status'],
    registers: [this.registry],
  });

  private readonly duplicates = new Counter({
    name: 'wagering_duplicates_total', help: 'Persistent duplicates detected', labelNames: ['source'],
    registers: [this.registry],
  });

  private readonly retries = new Counter({
    name: 'wagering_retries_total', help: 'Retries by source', labelNames: ['source'],
    registers: [this.registry],
  });

  private readonly conflicts = new Counter({
    name: 'wagering_lock_conflicts_total', help: 'PostgreSQL lock timeouts, deadlocks and serialization conflicts',
    registers: [this.registry],
  });

  private readonly mismatch = new Counter({
    name: 'wagering_reconciliation_mismatches_total', help: 'Reconciliation requests with a balance mismatch',
    registers: [this.registry],
  });

  private readonly dlqDepth = new Gauge({
    name: 'wagering_dlq_visible_messages', help: 'Approximate number of visible messages in the input DLQ',
    registers: [this.registry],
  });

  private readonly deadLetters = new Counter({
    name: 'wagering_explicit_dead_letters_total', help: 'Messages explicitly sent to the input DLQ',
    registers: [this.registry],
  });

  private readonly lag = new Gauge({
    name: 'wagering_outbox_lag_seconds', help: 'Age of oldest unpublished committed event',
    registers: [this.registry],
  });

  private readonly latency = new Histogram({
    name: 'wagering_processing_seconds', help: 'Processing latency in seconds', labelNames: ['operation'],
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10],
    registers: [this.registry],
  });

  log(level: 'info' | 'warn' | 'error', event: string, trace?: Partial<Trace>, code?: string): void {
    const line = JSON.stringify({
      timestamp: new Date().toISOString(), level, event,
      correlationId: trace?.correlationId ?? null, messageId: trace?.messageId ?? null,
      transactionId: trace?.transactionId ?? null, walletId: trace?.walletId ?? null,
      providerId: trace?.providerId ?? null, code,
    });
    if (level === 'error') console.error(line);
    else console.log(line);
  }

  transaction(status: Status): void { this.transactions.inc({ status }); }
  duplicate(source: 'inbox' | 'wager'): void { this.duplicates.inc({ source }); }
  retry(source: 'sqs' | 'outbox' | 'reference'): void { this.retries.inc({ source }); }
  lockConflict(): void { this.conflicts.inc(); }
  reconciliationMismatch(): void { this.mismatch.inc(); }
  observe(operation: string, seconds: number): void { this.latency.observe({ operation }, seconds); }
  outboxLag(seconds: number): void { this.lag.set(seconds); }
  dlqVisible(count: number): void { this.dlqDepth.set(count); }
  deadLetter(): void { this.deadLetters.inc(); }
}
