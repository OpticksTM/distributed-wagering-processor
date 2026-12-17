import { EntitySchema } from '@mikro-orm/core';
import { MikroORM } from '@mikro-orm/postgresql';
import { Migrator } from '@mikro-orm/migrations';
import type { Config } from './config';
import { Migration20261216000100 } from './migrations/Migration20261216000100';
import { Migration20261217000100 } from './migrations/Migration20261217000100';

export class WalletRow {
  declare id: string;
  declare playerId: string;
  declare currency: string;
  declare balance: string;
  declare version: number;
  declare createdAt: Date;
  declare updatedAt: Date;
}

const walletMapping = new EntitySchema<WalletRow>({
  class: WalletRow,
  tableName: 'wallets',
  properties: {
    id: { type: 'uuid', primary: true },
    playerId: { type: 'uuid', fieldName: 'player_id' },
    currency: { type: 'string', length: 3 },
    balance: { type: 'decimal', runtimeType: 'string', precision: 38, scale: 2 },
    version: { type: 'integer' },
    createdAt: { type: 'Date', fieldName: 'created_at' },
    updatedAt: { type: 'Date', fieldName: 'updated_at' },
  },
});

export function openDatabase(config: Config) {
  return MikroORM.init({
    clientUrl: config.databaseUrl,
    entities: [walletMapping],
    pool: { min: 0, max: config.databasePool, acquireTimeoutMillis: 5000 },
    driverOptions: {
      connection: {
        connectionTimeoutMillis: 3000,
        statement_timeout: 8000,
        idle_in_transaction_session_timeout: 15000,
      },
    },
    extensions: [Migrator],
    migrations: {
      migrationsList: [Migration20261216000100, Migration20261217000100],
      transactional: true,
      allOrNothing: true,
    },
  });
}

export type Database = Awaited<ReturnType<typeof openDatabase>>;
