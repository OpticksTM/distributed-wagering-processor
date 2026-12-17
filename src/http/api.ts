import {
  Body, Catch, Controller, Get, Header, Headers, HttpException, HttpStatus, Inject, Injectable,
  Param, Post, Query, Req, Res, UseGuards, type ArgumentsHost, type CanActivate,
  type ExecutionContext, type ExceptionFilter,
} from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import {
  ApplicationError, identifier, moneyInput, providerIdentifier, record, uuid, wagerInput,
  type ProviderIdentityPort, type Trace,
} from '../application/contracts';
import { WageringService } from '../application/wagering-service';
import { PostgresStore, sqlState, transientDatabaseError } from '../infrastructure/postgres-store';
import { SqsTransport } from '../infrastructure/sqs';
import { Metrics } from '../infrastructure/telemetry';

export const PROVIDER_IDENTITY = Symbol('ProviderIdentityPort');

interface Request {
  readonly headers: Record<string, string | string[] | undefined>;
  readonly params: Record<string, string | undefined>;
  readonly body: unknown;
  trace?: Trace;
}

interface Response {
  status(code: number): Response;
  json(body: unknown): void;
  header(name: string, value: string): void;
}

function requestTrace(request: Request): Trace {
  if (request.trace) return request.trace;
  const external = request.headers['x-correlation-id'];
  const correlationId = external === undefined ? randomUUID() : identifier(external, 'X-Correlation-Id');
  request.trace = { correlationId };
  return request.trace;
}

@Injectable()
export class ProviderIdentityGuard implements CanActivate {
  constructor(@Inject(PROVIDER_IDENTITY) private readonly identity: ProviderIdentityPort) {}

  canActivate(context: ExecutionContext): boolean | Promise<boolean> {
    const request = context.switchToHttp().getRequest<Request>();
    const body = request.body as Record<string, unknown> | undefined;
    const providerId = request.params.providerId ?? body?.providerId;
    return this.identity.authorize(typeof providerId === 'string' ? providerId : undefined);
  }
}

@Controller()
@UseGuards(ProviderIdentityGuard)
export class WageringController {
  constructor(@Inject(WageringService) private readonly service: WageringService) {}

  @Post('wallets')
  createWallet(@Body() body: unknown, @Req() request: Request) {
    const data = record(body);
    const trace = requestTrace(request);
    return this.service.openWallet(uuid(data.playerId, 'playerId'), moneyInput(data.initialBalance), trace.correlationId);
  }

  @Get('wallets/:walletId')
  wallet(@Param('walletId') id: string) {
    return this.service.wallet(uuid(id, 'walletId'));
  }

  @Get('wallets/:walletId/ledger')
  ledger(@Param('walletId') id: string, @Query('cursor') cursor: unknown, @Query('limit') limit: unknown) {
    if (cursor !== undefined && (typeof cursor !== 'string' || cursor.length === 0)) {
      throw new ApplicationError('INVALID_REQUEST', 'Invalid ledger cursor');
    }
    if (limit !== undefined && (typeof limit !== 'string' || !/^(?:[1-9][0-9]?|100)$/.test(limit))) {
      throw new ApplicationError('INVALID_REQUEST', 'Ledger limit must be between 1 and 100');
    }
    return this.service.ledger(uuid(id, 'walletId'), cursor, limit === undefined ? 50 : +limit);
  }

  @Get('wagering/transactions/:transactionId')
  wager(@Param('transactionId') id: string) {
    return this.service.wager(uuid(id, 'transactionId'));
  }

  @Get('providers/:providerId/wagering/transactions/:externalTransactionId')
  providerWager(@Param('providerId') providerId: string, @Param('externalTransactionId') external: string) {
    return this.service.providerWager(providerIdentifier(providerId), identifier(external, 'externalTransactionId'));
  }

  @Post('wagering/transactions')
  async wagerSubmit(
    @Body() body: unknown,
    @Headers('idempotency-key') header: unknown,
    @Req() request: Request,
    @Res({ passthrough: true }) response: Response,
  ) {
    const idempotencyKey = identifier(header, 'Idempotency-Key');
    const input = wagerInput(body);
    const trace = { ...requestTrace(request), walletId: input.walletId, providerId: input.providerId };
    request.trace = trace;
    const outcome = await this.service.submit({ input, idempotencyKey, trace });
    const status = {
      PENDING: HttpStatus.ACCEPTED,
      PENDING_REFERENCE: HttpStatus.ACCEPTED,
      PROCESSED: outcome.idempotentReplay ? HttpStatus.OK : HttpStatus.CREATED,
      REJECTED: HttpStatus.UNPROCESSABLE_ENTITY,
      FAILED: HttpStatus.SERVICE_UNAVAILABLE,
    }[outcome.status];
    response.header('X-Correlation-Id', trace.correlationId);
    response.status(status);
    return outcome;
  }

  @Post('wallets/:walletId/reconciliation')
  async reconcile(@Param('walletId') id: string, @Req() request: Request, @Res({ passthrough: true }) response: Response) {
    response.status(HttpStatus.OK);
    return this.service.reconcile(uuid(id, 'walletId'), requestTrace(request));
  }
}

@Controller()
export class OperationsController {
  constructor(
    @Inject(PostgresStore) private readonly store: PostgresStore,
    @Inject(SqsTransport) private readonly transport: SqsTransport,
    @Inject(Metrics) private readonly metrics: Metrics,
  ) {}

  @Get('health/live')
  live() {
    return { status: 'ok' };
  }

  @Get('health/ready')
  async ready() {
    const status = await Promise.allSettled([this.store.ping(), this.transport.ping()]);
    if (status.some(dependency => dependency.status === 'rejected')) {
      throw new HttpException('Dependencies unavailable', HttpStatus.SERVICE_UNAVAILABLE);
    }
    return { status: 'ok' };
  }

  @Get('metrics')
  @Header('Content-Type', 'text/plain; version=0.0.4; charset=utf-8')
  scrape() {
    return this.metrics.registry.metrics();
  }
}

@Catch()
export class HttpErrorFilter implements ExceptionFilter {
  constructor(private readonly metrics: Metrics) {}

  catch(exception: unknown, host: ArgumentsHost): void {
    const http = host.switchToHttp();
    const request = http.getRequest<Request>();
    const response = http.getResponse<Response>();
    if (exception instanceof ApplicationError) {
      const status = {
        INVALID_REQUEST: 400, NOT_FOUND: 404, CONFLICT: 409, INBOX_CONFLICT: 409,
      }[exception.kind];
      response.status(status).json({ code: exception.kind, message: exception.message });
      return;
    }
    if (exception instanceof HttpException) {
      const status = exception.getStatus();
      response.status(status).json({ code: `HTTP_${status}`, message: exception.message });
      return;
    }
    this.metrics.log('error', 'http_processing_error', request.trace, sqlState(exception));
    if (transientDatabaseError(exception)) {
      response.header('Retry-After', '1');
      response.status(503).json({ code: 'DEPENDENCY_UNAVAILABLE', message: 'Try again with the same idempotency key' });
    } else {
      response.status(500).json({ code: 'INTERNAL_ERROR', message: 'Processing failed' });
    }
  }
}
