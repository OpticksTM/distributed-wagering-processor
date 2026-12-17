import { Migration } from '@mikro-orm/migrations';

export class Migration20261216000100 extends Migration {
  override async up(): Promise<void> {
    this.addSql(`
      CREATE TABLE wallets (
        id uuid PRIMARY KEY,
        player_id uuid NOT NULL,
        currency varchar(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
        balance numeric(38,2) NOT NULL CHECK (balance >= 0 AND balance <> 'NaN'),
        version integer NOT NULL CHECK (version >= 1),
        created_at timestamptz NOT NULL,
        updated_at timestamptz NOT NULL,
        CONSTRAINT one_wallet_per_currency UNIQUE (player_id, currency),
        UNIQUE (id, currency)
      );

      CREATE TABLE wagers (
        id uuid PRIMARY KEY,
        provider_id varchar(200) NOT NULL,
        external_transaction_id varchar(200) NOT NULL,
        idempotency_key varchar(200) NOT NULL,
        payload_hash char(64) NOT NULL CHECK (payload_hash ~ '^[a-f0-9]{64}$'),
        wallet_id uuid NOT NULL REFERENCES wallets (id),
        player_id uuid NOT NULL,
        round_id varchar(200) NOT NULL,
        game_id varchar(200) NOT NULL,
        kind text NOT NULL CHECK (kind IN ('OPENING','BET','WIN','LOSS','REFUND','ROLLBACK')),
        amount numeric(38,2) NOT NULL CHECK (amount >= 0 AND amount <> 'NaN'),
        currency varchar(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
        reference_external_id varchar(200),
        reference_transaction_id uuid REFERENCES wagers (id),
        status text NOT NULL CHECK (status IN ('PENDING','PENDING_REFERENCE','PROCESSED','REJECTED','FAILED')),
        failure_code text,
        receipt jsonb,
        result jsonb,
        attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
        next_attempt_at timestamptz,
        correlation_id varchar(200) NOT NULL,
        causation_id varchar(200),
        created_at timestamptz NOT NULL,
        processed_at timestamptz,
        UNIQUE (provider_id, external_transaction_id),
        UNIQUE (id, wallet_id, currency),
        CHECK ((kind = 'OPENING') = (provider_id = '__opening__')),
        CHECK (kind NOT IN ('REFUND','ROLLBACK') OR reference_external_id IS NOT NULL),
        CHECK (kind NOT IN ('REFUND','ROLLBACK') OR status <> 'PROCESSED' OR reference_transaction_id IS NOT NULL),
        CHECK ((status IN ('REJECTED','FAILED')) = (failure_code IS NOT NULL)),
        CHECK ((status IN ('PROCESSED','REJECTED','FAILED')) = (processed_at IS NOT NULL)),
        CHECK ((status = 'PENDING_REFERENCE') = (next_attempt_at IS NOT NULL)),
        CHECK ((status = 'PENDING') = (receipt IS NULL AND result IS NULL)),
        CHECK (status = 'PENDING' OR (receipt IS NOT NULL AND result IS NOT NULL))
      );
      CREATE UNIQUE INDEX wager_idempotency_key ON wagers (idempotency_key) WHERE kind <> 'OPENING';
      CREATE UNIQUE INDEX wager_one_reversal_per_kind
        ON wagers (reference_transaction_id, kind)
        WHERE status = 'PROCESSED' AND kind IN ('REFUND','ROLLBACK');
      CREATE INDEX wagers_pending_reference ON wagers (next_attempt_at, id) WHERE status = 'PENDING_REFERENCE';

      CREATE TABLE wallet_ledger (
        id uuid PRIMARY KEY,
        wallet_id uuid NOT NULL,
        transaction_id uuid NOT NULL,
        currency varchar(3) NOT NULL,
        direction text NOT NULL CHECK (direction IN ('DEBIT','CREDIT')),
        amount numeric(38,2) NOT NULL CHECK (amount > 0 AND amount <> 'NaN'),
        balance_before numeric(38,2) NOT NULL CHECK (balance_before >= 0 AND balance_before <> 'NaN'),
        balance_after numeric(38,2) NOT NULL CHECK (balance_after >= 0 AND balance_after <> 'NaN'),
        wallet_version integer NOT NULL CHECK (wallet_version >= 1),
        created_at timestamptz NOT NULL,
        FOREIGN KEY (wallet_id, currency) REFERENCES wallets (id, currency),
        FOREIGN KEY (transaction_id, wallet_id, currency) REFERENCES wagers (id, wallet_id, currency),
        UNIQUE (wallet_id, transaction_id),
        UNIQUE (wallet_id, wallet_version),
        CHECK (balance_after = balance_before + CASE direction WHEN 'CREDIT' THEN amount ELSE -amount END)
      );

      CREATE FUNCTION reject_ledger_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        RAISE EXCEPTION 'wallet_ledger is append-only' USING ERRCODE = '23514';
      END $$;
      CREATE TRIGGER ledger_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON wallet_ledger
        FOR EACH STATEMENT EXECUTE FUNCTION reject_ledger_mutation();

      CREATE FUNCTION check_wallet_ledger() RETURNS trigger LANGUAGE plpgsql AS $$
      DECLARE
        target_id uuid;
        stored wallets%ROWTYPE;
        latest wallet_ledger%ROWTYPE;
        previous numeric;
      BEGIN
        IF TG_TABLE_NAME = 'wallet_ledger' THEN
          target_id := NEW.wallet_id;
          SELECT balance_after INTO previous FROM wallet_ledger
            WHERE wallet_id = target_id AND wallet_version = NEW.wallet_version - 1;
          IF (previous IS NULL AND NEW.wallet_version > 2)
            OR NEW.balance_before <> coalesce(previous, 0)
            OR (NEW.wallet_version = 1 AND NEW.direction <> 'CREDIT') THEN
            RAISE EXCEPTION 'Invalid wallet ledger chain' USING ERRCODE = '23514';
          END IF;
        ELSE
          target_id := NEW.id;
        END IF;
        SELECT * INTO stored FROM wallets WHERE id = target_id;
        SELECT * INTO latest FROM wallet_ledger WHERE wallet_id = target_id ORDER BY wallet_version DESC LIMIT 1;
        IF stored.balance <> coalesce(latest.balance_after, 0)
          OR stored.version <> coalesce(latest.wallet_version, 1) THEN
          RAISE EXCEPTION 'Wallet and ledger do not match' USING ERRCODE = '23514';
        END IF;
        RETURN NULL;
      END $$;
      CREATE CONSTRAINT TRIGGER wallet_matches_ledger AFTER INSERT OR UPDATE ON wallets
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_wallet_ledger();
      CREATE CONSTRAINT TRIGGER ledger_matches_wallet AFTER INSERT ON wallet_ledger
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_wallet_ledger();

      CREATE FUNCTION check_wager_ledger() RETURNS trigger LANGUAGE plpgsql AS $$
      DECLARE
        target_id uuid;
        target wagers%ROWTYPE;
        entry wallet_ledger%ROWTYPE;
      BEGIN
        IF TG_TABLE_NAME = 'wagers' THEN target_id := NEW.id;
        ELSE target_id := NEW.transaction_id;
        END IF;
        SELECT * INTO target FROM wagers WHERE id = target_id;
        SELECT * INTO entry FROM wallet_ledger WHERE wallet_id = target.wallet_id AND transaction_id = target_id;
        IF target.status = 'PROCESSED' AND target.kind <> 'LOSS' THEN
          IF entry.id IS NULL OR entry.amount <> target.amount
            OR (target.kind = 'OPENING') <> (entry.wallet_version = 1) THEN
            RAISE EXCEPTION 'Processed money movement must match its ledger entry' USING ERRCODE = '23514';
          END IF;
        ELSIF entry.id IS NOT NULL THEN
          RAISE EXCEPTION 'Wager without a financial movement cannot have a ledger entry' USING ERRCODE = '23514';
        END IF;
        RETURN NULL;
      END $$;
      CREATE CONSTRAINT TRIGGER wager_matches_ledger AFTER INSERT OR UPDATE ON wagers
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_wager_ledger();
      CREATE CONSTRAINT TRIGGER ledger_matches_wager AFTER INSERT ON wallet_ledger
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_wager_ledger();

      CREATE TABLE inbox (
        consumer_name varchar(200) NOT NULL,
        message_id varchar(200) NOT NULL,
        payload_hash char(64) NOT NULL,
        received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        processed_at timestamptz,
        PRIMARY KEY (consumer_name, message_id)
      );
      CREATE TABLE outbox (
        id uuid PRIMARY KEY,
        position bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
        aggregate_id uuid NOT NULL REFERENCES wallets (id),
        event_type text NOT NULL,
        payload jsonb NOT NULL,
        occurred_at timestamptz NOT NULL,
        attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
        next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        published_at timestamptz
      );
      CREATE INDEX outbox_due ON outbox (next_attempt_at, position) WHERE published_at IS NULL;
      CREATE INDEX outbox_aggregate_order ON outbox (aggregate_id, position) WHERE published_at IS NULL;
    `);
  }

  override async down(): Promise<void> {
    this.addSql(`
      DROP TABLE outbox, inbox, wallet_ledger, wagers, wallets;
      DROP FUNCTION check_wager_ledger(), check_wallet_ledger(), reject_ledger_mutation();
    `);
  }
}
