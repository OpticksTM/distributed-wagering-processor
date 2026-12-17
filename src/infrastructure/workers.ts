import { setTimeout as sleep } from 'node:timers/promises';
import type { WageringService } from '../application/wagering-service';
import type { Config } from './config';
import { sqlState, type PostgresStore } from './postgres-store';
import type { Metrics } from './telemetry';
import type { SqsConsumer, SqsTransport } from './sqs';

export class Workers {
  private readonly shutdown = new AbortController();
  private tasks: Promise<void>[] = [];

  constructor(
    private readonly store: PostgresStore,
    private readonly service: WageringService,
    private readonly transport: SqsTransport,
    private readonly consumer: SqsConsumer,
    private readonly metrics: Metrics,
    private readonly config: Config,
  ) {}

  start(): void {
    this.tasks = [
      this.run('sqs', () => this.consume(), 0),
      this.run('reference', () => this.references(), this.config.pollMs),
      this.run('outbox', () => this.relay(), this.config.pollMs),
      this.run('metrics', () => this.sampleMetrics(), 3000),
    ];
  }

  async stop(): Promise<void> {
    this.shutdown.abort();
    await Promise.all(this.tasks);
  }

  private async run(name: string, task: () => Promise<void>, interval: number): Promise<void> {
    const signal = this.shutdown.signal;
    while (!signal.aborted) {
      let delay = interval;
      try {
        await task();
      } catch (error) {
        if (signal.aborted) return;
        this.metrics.log('error', `worker_${name}_error`, undefined, sqlState(error));
        delay = Math.max(500, interval);
      }
      if (delay) {
        try {
          await sleep(delay, undefined, { signal });
        } catch (error) {
          if (!signal.aborted) throw error;
        }
      }
    }
  }

  private async consume(): Promise<void> {
    const messages = await this.transport.receive();
    for (const message of messages) {
      if (this.shutdown.signal.aborted) await this.transport.retry(message, 0);
      else await this.consumer.handle(message);
    }
  }

  private async references(): Promise<void> {
    for (const due of await this.store.dueReferences(32)) {
      if (this.shutdown.signal.aborted) break;
      try {
        await this.service.reprocess(due);
      } catch (error) {
        this.metrics.log('error', 'reference_attempt_failed', { transactionId: due.id, walletId: due.walletId }, sqlState(error));
      }
    }
  }

  private async relay(): Promise<void> {
    for (let index = 0; index < 16 && !this.shutdown.signal.aborted; index++) {
      const outcome = await this.store.relayOne(async event => {
        try {
          await this.transport.publish(event);
        } catch (error) {
          this.metrics.log('warn', 'outbox_publish_failed', {
            walletId: event.aggregateId, correlationId: event.correlationId,
          }, sqlState(error));
          throw error;
        }
      });
      if (outcome === 'idle') break;
      if (outcome === 'retry') this.metrics.retry('outbox');
    }
  }

  private async sampleMetrics(): Promise<void> {
    const results = await Promise.allSettled([
      this.store.outboxLagSeconds().then(value => this.metrics.outboxLag(value)),
      this.transport.dlqDepth().then(value => this.metrics.dlqVisible(value)),
    ]);
    if (results.some(result => result.status === 'rejected')) throw new Error('Metrics sampling failed');
  }
}
