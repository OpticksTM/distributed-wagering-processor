import { createHash } from 'node:crypto';
import {
  ChangeMessageVisibilityCommand, DeleteMessageCommand, GetQueueAttributesCommand, GetQueueUrlCommand,
  ReceiveMessageCommand, SendMessageCommand, SQSClient, type Message,
} from '@aws-sdk/client-sqs';
import type { EventEnvelope } from '../domain/events';
import { ApplicationError, identifier, record, wagerInput, type Submission } from '../application/contracts';
import type { WageringService } from '../application/wagering-service';
import type { Config } from './config';
import { sqlState, transientDatabaseError } from './postgres-store';
import type { Metrics } from './telemetry';

export function createSqsClient(config: Config): SQSClient {
  return new SQSClient({
    region: config.awsRegion,
    endpoint: config.sqsEndpoint,
    credentials: { accessKeyId: config.awsAccessKeyId, secretAccessKey: config.awsSecretAccessKey },
    maxAttempts: 1,
  });
}

export class SqsTransport {
  private readonly queueUrls = new Map<string, string>();

  constructor(readonly client: SQSClient, private readonly config: Config) {}

  private async queueUrl(name: string): Promise<string> {
    const cached = this.queueUrls.get(name);
    if (cached) return cached;
    const response = await this.client.send(new GetQueueUrlCommand({ QueueName: name }),
      { abortSignal: AbortSignal.timeout(3000) });
    if (!response.QueueUrl) throw new Error('SQS returned no queue URL');
    this.queueUrls.set(name, response.QueueUrl);
    return response.QueueUrl;
  }

  async ping(): Promise<void> {
    const names = [this.config.requestQueue, this.config.deadLetterQueue, this.config.eventsQueue];
    await Promise.all(names.map(async name => {
      const QueueUrl = await this.queueUrl(name);
      await this.client.send(new GetQueueAttributesCommand({ QueueUrl, AttributeNames: ['QueueArn'] }),
        { abortSignal: AbortSignal.timeout(3000) });
    }));
  }

  async dlqDepth(): Promise<number> {
    const deadLetter = await this.queueUrl(this.config.deadLetterQueue);
    const result = await this.client.send(new GetQueueAttributesCommand({
      QueueUrl: deadLetter, AttributeNames: ['ApproximateNumberOfMessages'],
    }), { abortSignal: AbortSignal.timeout(3000) });
    return Number(result.Attributes?.ApproximateNumberOfMessages ?? 0);
  }

  async receive(): Promise<Message[]> {
    const request = await this.queueUrl(this.config.requestQueue);
    const response = await this.client.send(new ReceiveMessageCommand({
      QueueUrl: request, WaitTimeSeconds: this.config.sqsWaitSeconds,
      VisibilityTimeout: this.config.sqsVisibilitySeconds, MaxNumberOfMessages: 1,
      MessageSystemAttributeNames: ['ApproximateReceiveCount', 'MessageGroupId'],
    }), { abortSignal: AbortSignal.timeout((this.config.sqsWaitSeconds + 5) * 1000) });
    return response.Messages ?? [];
  }

  async acknowledge(message: Message): Promise<void> {
    const request = await this.queueUrl(this.config.requestQueue);
    await this.client.send(new DeleteMessageCommand({ QueueUrl: request, ReceiptHandle: message.ReceiptHandle }),
      { abortSignal: AbortSignal.timeout(5000) });
  }

  async retry(message: Message, seconds: number): Promise<void> {
    const request = await this.queueUrl(this.config.requestQueue);
    await this.client.send(new ChangeMessageVisibilityCommand({
      QueueUrl: request, ReceiptHandle: message.ReceiptHandle, VisibilityTimeout: seconds,
    }), { abortSignal: AbortSignal.timeout(5000) });
  }

  async deadLetter(message: Message, code: string): Promise<void> {
    const deadLetter = await this.queueUrl(this.config.deadLetterQueue);
    const messageId = message.MessageId ?? message.Body ?? '';
    const digest = createHash('sha256').update(messageId).digest('hex');
    await this.client.send(new SendMessageCommand({
      QueueUrl: deadLetter, MessageBody: message.Body ?? '{}',
      MessageGroupId: message.Attributes?.MessageGroupId ?? digest, MessageDeduplicationId: digest,
      MessageAttributes: { failureCode: { DataType: 'String', StringValue: code } },
    }), { abortSignal: AbortSignal.timeout(5000) });
    await this.acknowledge(message);
  }

  async publish(event: EventEnvelope): Promise<void> {
    const events = await this.queueUrl(this.config.eventsQueue);
    await this.client.send(new SendMessageCommand({
      QueueUrl: events, MessageGroupId: event.aggregateId, MessageDeduplicationId: event.eventId,
      MessageBody: JSON.stringify(event),
    }), { abortSignal: AbortSignal.timeout(5000) });
  }
}

function decodeMessage(message: Message): Submission {
  let raw: unknown;
  try {
    raw = JSON.parse(message.Body ?? '');
  } catch {
    throw new ApplicationError('INVALID_REQUEST', 'Invalid SQS JSON');
  }
  const envelope = record(raw);
  if (envelope.type !== 'WagerTransactionRequested' || typeof envelope.occurredAt !== 'string' ||
      !Number.isFinite(Date.parse(envelope.occurredAt))) {
    throw new ApplicationError('INVALID_REQUEST', 'Invalid SQS envelope');
  }
  const messageId = identifier(envelope.messageId, 'messageId');
  const correlationId = envelope.correlationId === undefined
    ? messageId : identifier(envelope.correlationId, 'correlationId');
  const data = record(envelope.data);
  const input = wagerInput(data);
  return {
    input,
    idempotencyKey: identifier(data.idempotencyKey, 'idempotencyKey'),
    message: { consumerName: 'wager-transactions', messageId },
    trace: { messageId, correlationId, walletId: input.walletId, providerId: input.providerId },
  };
}

export class SqsConsumer {
  constructor(
    private readonly service: WageringService,
    private readonly transport: SqsTransport,
    private readonly metrics: Metrics,
    private readonly config: Config,
  ) {}

  // The transport acknowledges separately, only after the service's transaction has committed.
  process(message: Message) {
    return this.service.submit(decodeMessage(message));
  }

  async handle(message: Message): Promise<void> {
    const attempt = Number(message.Attributes?.ApproximateReceiveCount ?? 1);
    let submission: Submission | undefined;
    let outcome: Awaited<ReturnType<WageringService['submit']>> | undefined;
    try {
      submission = decodeMessage(message);
      outcome = await this.service.submit(submission);
    } catch (error) {
      if (error instanceof ApplicationError) {
        if (error.kind === 'CONFLICT') {
          this.metrics.log('warn', 'sqs_business_conflict', submission?.trace, error.kind);
          await this.transport.acknowledge(message);
        } else {
          await this.deadLetter(message, error.kind, submission);
        }
        return;
      }

      const transient = transientDatabaseError(error);
      if ((!transient || attempt >= this.config.maxReceives) && submission) {
        try {
          const result = await this.service.submit(submission, true);
          if (result.status === 'FAILED') await this.deadLetter(message, 'PROCESSING_FAILED', submission);
          else await this.transport.acknowledge(message);
          return;
        } catch (failure) {
          this.metrics.log('error', 'sqs_failure_audit_unavailable', submission.trace, sqlState(failure));
        }
      }

      this.metrics.retry('sqs');
      this.metrics.log('warn', 'sqs_processing_retry', submission?.trace, sqlState(error));
      const backoff = Math.min(60, this.config.sqsRetryBase * 2 ** Math.min(attempt - 1, 6));
      await this.transport.retry(message, backoff);
      return;
    }

    if (outcome.status === 'FAILED') await this.deadLetter(message, 'PROCESSING_FAILED', submission);
    else await this.transport.acknowledge(message);
  }

  private async deadLetter(message: Message, code: string, submission?: Submission) {
    await this.transport.deadLetter(message, code);
    this.metrics.deadLetter();
    this.metrics.log('warn', 'sqs_dead_lettered', submission?.trace ?? { messageId: message.MessageId }, code);
  }
}
