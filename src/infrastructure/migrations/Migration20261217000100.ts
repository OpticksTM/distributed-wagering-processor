import { Migration } from '@mikro-orm/migrations';

export class Migration20261217000100 extends Migration {
  override async up(): Promise<void> {
    this.addSql(`
      CREATE FUNCTION enforce_ledger_append_order() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        PERFORM id FROM wallets WHERE id = NEW.wallet_id FOR UPDATE;
        IF EXISTS (
          SELECT 1 FROM wallet_ledger
           WHERE wallet_id = NEW.wallet_id AND wallet_version > NEW.wallet_version
        ) THEN
          RAISE EXCEPTION 'Ledger entry version must advance' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
      END $$;
      CREATE TRIGGER ledger_append_in_order BEFORE INSERT ON wallet_ledger
        FOR EACH ROW EXECUTE FUNCTION enforce_ledger_append_order();
    `);
  }

  override async down(): Promise<void> {
    this.addSql(`
      DROP TRIGGER ledger_append_in_order ON wallet_ledger;
      DROP FUNCTION enforce_ledger_append_order();
    `);
  }
}
