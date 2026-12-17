import 'reflect-metadata';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { ProviderIdentityPort } from './application/contracts';
import { WageringService } from './application/wagering-service';
import { HttpErrorFilter, OperationsController, PROVIDER_IDENTITY, ProviderIdentityGuard, WageringController } from './http/api';
import { readConfig, type Config } from './infrastructure/config';
import { openDatabase } from './infrastructure/database';
import { PostgresStore } from './infrastructure/postgres-store';
import { createSqsClient, SqsConsumer, SqsTransport } from './infrastructure/sqs';
import { Metrics } from './infrastructure/telemetry';
import { Workers } from './infrastructure/workers';

@Module({})
class WageringModule {}

const localIdentity: ProviderIdentityPort = { authorize: () => true };

export async function createRuntime(config: Config = readConfig()) {
  const database = await openDatabase(config);
  const metrics = new Metrics();
  const store = new PostgresStore(database, metrics);
  const transport = new SqsTransport(createSqsClient(config), config);
  const service = new WageringService(store, metrics, config.referencePolicy);
  const consumer = new SqsConsumer(service, transport, metrics, config);
  const workers = new Workers(store, service, transport, consumer, metrics, config);

  async function close() {
    await workers.stop();
    transport.client.destroy();
    await database.close(true);
  }

  return { database, metrics, store, transport, service, consumer, workers, close };
}

export async function startApp(config: Config = readConfig(), identity = localIdentity) {
  const runtime = await createRuntime(config);
  try {
    const app = await NestFactory.create({
      module: WageringModule,
      controllers: [WageringController, OperationsController],
      providers: [
        ProviderIdentityGuard,
        { provide: PROVIDER_IDENTITY, useValue: identity },
        { provide: WageringService, useValue: runtime.service },
        { provide: PostgresStore, useValue: runtime.store },
        { provide: SqsTransport, useValue: runtime.transport },
        { provide: Metrics, useValue: runtime.metrics },
      ],
    }, { logger: false, abortOnError: false });
    app.useGlobalFilters(new HttpErrorFilter(runtime.metrics));
    await app.listen(config.port, config.host);
    if (config.workersEnabled) runtime.workers.start();
    return {
      url: await app.getUrl(), metrics: runtime.metrics,
      async close() {
        await runtime.workers.stop();
        try {
          await app.close();
        } finally {
          await runtime.close();
        }
      },
    };
  } catch (error) {
    await runtime.close();
    throw error;
  }
}
