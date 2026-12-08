/**
 * Balance Tracker Core Application Schema
 * =======================================
 *
 * This file defines the core Balance Tracker HAF application, including:
 * - HAF context registration and synchronization stages
 * - All database tables for tracking balances and related data
 * - Control functions for application lifecycle
 * - Block processing dispatch functions
 * - Index creation for API performance
 *
 * Table Groups:
 * -------------
 * 1. CONTROL TABLES
 *    - btracker_app_status: Processing control flag
 *    - version: Schema version tracking
 *    - asset_table: Supported assets (HIVE, HBD, VESTS)
 *
 * 2. ACCOUNT BALANCES
 *    - current_account_balances: Current liquid balances (latest state)
 *    - balance_totals: Per-NAI holder count and balance sum of current_account_balances
 *    - account_balance_history: Complete history of all balance changes
 *    - balance_history_by_day/month: Aggregated balance snapshots
 *
 * 3. REWARDS
 *    - account_rewards: Pending unclaimed rewards
 *    - account_info_rewards: Lifetime posting/curation rewards
 *
 * 4. DELEGATIONS (VESTS)
 *    - current_accounts_delegations: Active delegation pairs
 *    - account_delegations: Summary per account (total received/delegated)
 *    - account_delegation_history: account_delegations after every change
 *
 * 5. RC DELEGATIONS (Resource Credits)
 *    - current_rc_delegations: Active RC delegation pairs
 *    - account_rc_delegations: Summary per account (total received/delegated RC)
 *
 * 6. RECURRENT TRANSFERS
 *    - recurrent_transfers: Active scheduled recurring transfers
 *
 * 7. WITHDRAWALS (Power-down)
 *    - account_withdraws: Power-down state per account
 *    - account_withdraw_history: power-down state after every change
 *    - withdraw_delayed_vests: delayed VESTS each payout took (db/withdraw_delayed_vests.sql)
 *    - account_routes: Vesting withdrawal routing rules
 *
 * 8. SAVINGS
 *    - account_savings: Current savings balances
 *    - account_savings_history: Complete savings history
 *    - transfer_saving_id: Pending savings withdrawal requests
 *    - saving_history_by_day/month: Aggregated savings snapshots
 *
 * 9. TRANSFER STATISTICS
 *    - transfer_stats_by_hour/day/month: Aggregated transfer volumes
 *
 * 10. MARKET & CONVERSIONS
 *    - convert_state: Pending HBD↔HIVE conversions
 *    - order_state: Open market limit orders
 *    - order_lifecycle: Every limit order with its outcome (filled, cancelled or open)
 *    - order_stats_by_block/_block_group: order_lifecycle counted per creation block and block group (db/order_stats_rollups.sql)
 *
 * 11. ESCROWS
 *    - escrow_state: Active escrow agreements
 *    - escrow_fees: Pending escrow agent fees
 *
 * 12. DHF PROPOSAL PAYMENTS
 *    - proposal_payment_totals: Total paid, payment count, first/last payment per proposal
 *    - proposal_payments: Every proposal_pay_operation, numbered per proposal
 *
 * HAF Synchronization Stages:
 * ---------------------------
 * - MASSIVE_PROCESSING: Initial sync, processes blocks in batches of 10000
 * - LIVE: Real-time sync, processes blocks one at a time
 *
 * Processing Flow:
 * ----------------
 * 1. main() starts the application loop
 * 2. btracker_process_blocks() dispatches based on current stage
 * 3. btracker_massive_processing() or btracker_single_processing() calls
 *    individual process_* functions for each data type
 *
 * @see builtin_roles.sql for database role definitions
 * @see process_*.sql files for individual processing logic
 */

SET ROLE btracker_owner;

/**
 * set_history_tables_insert_only_reloptions()
 * -------------------------------------------
 * Autovacuum settings for the insert-only history tables. After sync
 * account_balance_history is rewritten in key order (order_history_table_by_key_step)
 * and left without a visibility map, and the default insert trigger (1000 + 0.2 * reltuples) is then never reached by live sync:
 * a fixed insert threshold makes autovacuum visit them every day or two,
 * freeze_min_age = 0 freezes each page on that first visit (so the
 * anti-wraparound pass can skip it), and a fixed analyze threshold keeps the
 * planner statistics current.
 *
 * Idempotent and metadata-only (ShareUpdateExclusiveLock); the reloptions live
 * in pg_class and survive CLUSTER, VACUUM FULL and TRUNCATE rewrites.
 */
CREATE OR REPLACE FUNCTION set_history_tables_insert_only_reloptions()
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
BEGIN
  ALTER TABLE account_balance_history SET (
    autovacuum_vacuum_insert_scale_factor = 0,
    autovacuum_vacuum_insert_threshold = 100000,
    autovacuum_freeze_min_age = 0,
    autovacuum_analyze_scale_factor = 0,
    autovacuum_analyze_threshold = 1000000
  );
  ALTER TABLE account_vesting_history SET (
    autovacuum_vacuum_insert_scale_factor = 0,
    autovacuum_vacuum_insert_threshold = 10000,
    autovacuum_freeze_min_age = 0,
    autovacuum_analyze_scale_factor = 0,
    autovacuum_analyze_threshold = 100000
  );
END
$$;

DO $$
  DECLARE __schema_name VARCHAR;
  DECLARE __context_table VARCHAR:='hive.';
  synchronization_stages hive.application_stages;
  v_is_forking BOOLEAN;
BEGIN
  SHOW SEARCH_PATH INTO __schema_name;
  __context_table:=__context_table || __schema_name;

  v_is_forking := current_setting('custom.is_forking', true)::BOOLEAN;
  IF v_is_forking IS NULL THEN
    v_is_forking := TRUE;
  END IF;

  synchronization_stages := ARRAY[hive.stage( 'MASSIVE_PROCESSING', 101, 10000, '20 seconds' ), hive.live_stage()]::hive.application_stages;

  RAISE NOTICE 'balance_tracker will be installed in schema % with context %', __schema_name, __schema_name;

  IF hive.app_context_exists(__schema_name) THEN
      RAISE NOTICE 'Context % already exists, it means all tables are already created and data installing is skipped', __schema_name;
      RETURN;
  END IF;

  PERFORM hive.app_create_context(
     _name =>__schema_name,
     _schema => __schema_name,
     _is_forking => v_is_forking,
     _stages => synchronization_stages
  );

  RAISE NOTICE 'Attempting to create an application schema tables...';
  -- Indicates whether the application should continue processing blocks
  -- stopped using stopProcessing() function
  CREATE TABLE IF NOT EXISTS btracker_app_status (continue_processing BOOLEAN NOT NULL);
  INSERT INTO btracker_app_status (continue_processing) VALUES (True);

  -- version table
  CREATE TABLE IF NOT EXISTS version(git_hash TEXT);
  INSERT INTO version VALUES('unspecified (generate and apply set_version_in_sql.pgsql)');

  -- table of supported assets (HIVE, HBD, VESTS)
  CREATE TABLE IF NOT EXISTS asset_table
  (
    asset_symbol_nai SMALLINT NOT NULL, -- Type of asset symbol used in the operation
    asset_precision  INT      NOT NULL, -- Precision of assets
    nai_string       TEXT     NOT NULL, -- NAI string representation
    asset_name       TEXT     NOT NULL, -- readable asset name (e.g., HIVE, HBD)

    CONSTRAINT pk_asset_table PRIMARY KEY (asset_symbol_nai),
    CONSTRAINT uq_asset_table_nai_string UNIQUE (nai_string),
    CONSTRAINT uq_asset_table_asset_name UNIQUE (asset_name)
  );
  --- Prepopulate asset table with HIVE, HBD and VESTS
  INSERT INTO asset_table(asset_symbol_nai, asset_precision, nai_string, asset_name)
  VALUES (13,3,'@@000000013','HBD'),(21,3,'@@000000021','HIVE'),(37,6,'@@000000037','VESTS');

  ------------- CURRENT ACCOUNT BALANCES ----------------
  CREATE TABLE IF NOT EXISTS current_account_balances
  (
    account              INT      NOT NULL, -- Balance owner account id
    nai                  SMALLINT NOT NULL, -- Balance type (currency)
    balance              BIGINT   NOT NULL, -- Balance value (amount of held tokens)
    balance_change_count INT      NOT NULL, -- Number of balance changes (for pagination)
    source_op            BIGINT   NOT NULL, -- The operation triggered last balance change

    CONSTRAINT pk_current_account_balances PRIMARY KEY (account, nai)
  );
  PERFORM hive.app_register_table( __schema_name, 'current_account_balances', __schema_name );

  -- Per-NAI aggregates of current_account_balances, maintained by process_balances
  -- in the statement that upserts it, so readers need not scan ~1.2M rows.
  CREATE TABLE IF NOT EXISTS balance_totals
  (
    nai     SMALLINT NOT NULL, -- Balance type (currency)
    holders BIGINT   NOT NULL, -- Accounts with balance > 0
    total   NUMERIC  NOT NULL, -- Sum of balance over all accounts

    CONSTRAINT pk_balance_totals PRIMARY KEY (nai)
  );
  PERFORM hive.app_register_table( __schema_name, 'balance_totals', __schema_name );
  -- Seeded after registration: rows present when HAF registers a table all get
  -- hive_rowid 0, and a fork rollback then reverts every row as one.
  INSERT INTO balance_totals(nai, holders, total)
  SELECT asset_symbol_nai, 0, 0 FROM asset_table;

  ------------- ACCOUNT BALANCE HISTORY ----------------
  CREATE TABLE IF NOT EXISTS account_balance_history
  (
    account        INT      NOT NULL, -- Balance owner account id
    nai            SMALLINT NOT NULL, -- Balance type (currency)
    -- Type of source_op, kept here so readers need not probe hafd.operations.
    -- Placed after nai it fills the 2-byte pad before the BIGINT: no extra width.
    op_type_id     SMALLINT NOT NULL,
    balance        BIGINT   NOT NULL, -- Balance value after a change
    balance_seq_no INT      NOT NULL, -- Sequence number of the balance change
    source_op      BIGINT   NOT NULL  -- The operation triggered given balance change

    /** source_op_block removed to reduce table size,
        can be extracted using hafd.operation_id_to_block_num.
    */
    --source_op_block INT NOT NULL, -- Block containing the source operation

    /** Because of bugs in blockchain at very begin, it was possible to make a transfer to self. See summon transfer in block 118570,
        like also `register` transfer in block 818601
        That's why constraint has been eliminated.
    */
    --CONSTRAINT pk_account_balance_history PRIMARY KEY (account, source_op_block, nai, source_op)
  );
  PERFORM hive.app_register_table( __schema_name, 'account_balance_history', __schema_name );

  CREATE TABLE IF NOT EXISTS balance_history_by_month
  (
    account     INT       NOT NULL, -- Balance owner account id
    nai         SMALLINT  NOT NULL, -- Balance type (currency)
    updated_at  TIMESTAMP NOT NULL, -- Period end time

    balance     BIGINT    NOT NULL, -- Balance value after a period
    min_balance BIGINT    NOT NULL, -- Minimum balance during the period
    max_balance BIGINT    NOT NULL, -- Maximum balance during the period

    source_op   BIGINT    NOT NULL, -- The operation triggered last balance change

    CONSTRAINT pk_balance_history_by_month PRIMARY KEY (account, nai, updated_at)
  );
  PERFORM hive.app_register_table( __schema_name, 'balance_history_by_month', __schema_name );

  CREATE TABLE IF NOT EXISTS balance_history_by_day
  (
    account     INT       NOT NULL, -- Balance owner account id
    nai         SMALLINT  NOT NULL, -- Balance type (currency)
    updated_at  TIMESTAMP NOT NULL, -- Period end time

    balance     BIGINT    NOT NULL, -- Balance value after a period
    min_balance BIGINT    NOT NULL, -- Minimum balance during the period
    max_balance BIGINT    NOT NULL, -- Maximum balance during the period

    source_op   BIGINT    NOT NULL, -- The operation triggered last balance change

    CONSTRAINT pk_balance_history_by_day PRIMARY KEY (account, nai, updated_at)
  );
  PERFORM hive.app_register_table( __schema_name, 'balance_history_by_day', __schema_name );

  ------------- CURRENT ACCOUNT REWARDS ----------------
  CREATE TABLE IF NOT EXISTS account_rewards
  (
    account   INT      NOT NULL, -- Balance owner account id
    nai       SMALLINT NOT NULL, -- Balance type (currency)
    balance   BIGINT   NOT NULL, -- Balance value (amount of held tokens)
    source_op BIGINT   NOT NULL, -- The operation triggered last balance change

    CONSTRAINT pk_account_rewards PRIMARY KEY (account, nai)
  );
  PERFORM hive.app_register_table( __schema_name, 'account_rewards', __schema_name );

  -- summarized rewards info
  CREATE TABLE IF NOT EXISTS account_info_rewards
  (
    account          INT    NOT NULL,  -- Balance owner account id
    posting_rewards  BIGINT DEFAULT 0, -- Total posting rewards
    curation_rewards BIGINT DEFAULT 0, -- Total curation rewards

    CONSTRAINT pk_account_info_rewards PRIMARY KEY (account)
  );
  PERFORM hive.app_register_table( __schema_name, 'account_info_rewards', __schema_name );

  ------------- CURRENT ACCOUNT DELEGATIONS ----------------
  CREATE TABLE IF NOT EXISTS current_accounts_delegations
  (
    delegator INT    NOT NULL, -- ID of the delegator account
    delegatee INT    NOT NULL, -- ID of the delegatee account
    balance   BIGINT NOT NULL, -- Amount of delegated vests
    source_op BIGINT NOT NULL, -- The operation triggered last balance change

    CONSTRAINT pk_current_accounts_delegations PRIMARY KEY (delegator, delegatee)
  );
  PERFORM hive.app_register_table( __schema_name, 'current_accounts_delegations', __schema_name );

  -- summarized delegated vests info
  CREATE TABLE IF NOT EXISTS account_delegations
  (
    account         INT    NOT NULL,  -- Balance owner account id
    received_vests  BIGINT DEFAULT 0, -- Total received vests
    delegated_vests BIGINT DEFAULT 0, -- Total delegated vests

    CONSTRAINT pk_temp_vests PRIMARY KEY (account)
  );
  PERFORM hive.app_register_table( __schema_name, 'account_delegations', __schema_name );

  ------------- RECURRENT TRANSFERS ----------------
  CREATE TABLE IF NOT EXISTS recurrent_transfers
  (
    from_account         INT      NOT NULL, -- ID of the account transfering
    to_account           INT      NOT NULL, -- ID of the account receiving

    /** In hf28 there is added functionality of pair_id for recurrent transfers,
        extracted from extensions object using extract_pair_id function.

        It allows to have multiple recurrent transfers between same accounts.
    */
    transfer_id          INT      NOT NULL, -- pair_id of the recurrent transfer
    nai                  SMALLINT NOT NULL, -- Type of asset symbol used in the operation
    amount               BIGINT   NOT NULL, -- Amount of asset to be transfered
    consecutive_failures INT      NOT NULL, -- Number of consecutive failures (fail_recurrent_transfer_operation)
    remaining_executions INT      NOT NULL, -- Number of remaining executions (after each execution decreased by 1)
    recurrence           INT      NOT NULL, -- Recurrence in number of hours
    memo                 TEXT     NOT NULL, -- Memo attached to the recurrent transfer
    source_op            BIGINT   NOT NULL, -- The operation triggered last change

    CONSTRAINT pk_recurrent_transfers PRIMARY KEY (from_account, to_account, transfer_id)
  );
  PERFORM hive.app_register_table( __schema_name, 'recurrent_transfers', __schema_name );

  ------------- ACCOUNT WITHDRAWS ----------------
  CREATE TABLE IF NOT EXISTS account_withdraws
  (
    account               INT    NOT NULL,  -- Account ID
    vesting_withdraw_rate BIGINT DEFAULT 0, -- Amount of VESTS to withdraw per interval
    to_withdraw           BIGINT DEFAULT 0, -- Amount of VESTS left to withdraw
    withdrawn             BIGINT DEFAULT 0, -- Amount of VESTS already withdrawn
    withdraw_routes       BIGINT DEFAULT 0, -- Number of withdraw routes (routes are accounts to which vesting is withdrawn)
    delayed_vests         BIGINT DEFAULT 0, -- Amount of VESTS in delayed withdraw ()
    source_op             BIGINT,           -- The operation triggered last change

    CONSTRAINT pk_account_withdraws PRIMARY KEY (account)
  );
  PERFORM hive.app_register_table( __schema_name, 'account_withdraws', __schema_name );

  CREATE TABLE IF NOT EXISTS account_routes
  (
    account    INT    NOT NULL, -- Account ID
    to_account INT    NOT NULL, -- Route account ID
    percent    INT    NOT NULL, -- Percentage of the withdraw routed to the to_account
    source_op  BIGINT NOT NULL, -- The operation triggered last change

    CONSTRAINT pk_account_routes PRIMARY KEY (account, to_account)
  );
  PERFORM hive.app_register_table( __schema_name, 'account_routes', __schema_name );

  ------------- CURRENT ACCOUNT SAVING BALANCE ----------------
  CREATE TABLE IF NOT EXISTS account_savings
  (
    account                   INT      NOT NULL,  -- Balance owner account id
    nai                       SMALLINT NOT NULL,  -- Balance type (currency)
    balance                   BIGINT   DEFAULT 0, -- Balance value (amount of held tokens)
    balance_change_count      INT      NOT NULL,  -- Number of balance changes (for pagination)
    source_op                 BIGINT   NOT NULL,  -- The operation triggered last balance change
    savings_withdraw_requests INT      DEFAULT 0, -- Number of active withdraw requests (see transfer_saving_id table)

    CONSTRAINT pk_account_savings PRIMARY KEY (account, nai)
  );
  PERFORM hive.app_register_table( __schema_name, 'account_savings', __schema_name );

  -- Tracks transfer saving requests
  CREATE TABLE IF NOT EXISTS transfer_saving_id
  (
    account     INT      NOT NULL, -- ID of an account transfering from savings
    nai         SMALLINT NOT NULL, -- NAI of the saving balance
    balance     BIGINT   NOT NULL, -- Amount being transfered from savings
    request_id  BIGINT   NOT NULL, -- Unique per account request id

    CONSTRAINT pk_transfer_saving_id PRIMARY KEY (account, request_id)
  );
  PERFORM hive.app_register_table( __schema_name, 'transfer_saving_id', __schema_name );

  ------------- ACCOUNT SAVING BALANCE HISTORY ----------------
  CREATE TABLE IF NOT EXISTS account_savings_history
  (
    account        INT      NOT NULL, -- Balance owner account id
    nai            SMALLINT NOT NULL, -- Balance type (currency)
    op_type_id     SMALLINT NOT NULL, -- Type of source_op (see account_balance_history)
    balance        BIGINT   NOT NULL, -- Balance value after a change
    balance_seq_no INT      NOT NULL, -- Sequence number of the balance change
    source_op      BIGINT   NOT NULL  -- The operation triggered given balance change
  );
  PERFORM hive.app_register_table( __schema_name, 'account_savings_history', __schema_name );

  CREATE TABLE IF NOT EXISTS saving_history_by_month
  (
    account     INT       NOT NULL, -- Balance owner account id
    nai         SMALLINT  NOT NULL, -- Balance type (currency)
    updated_at  TIMESTAMP NOT NULL, -- Period end time

    balance     BIGINT    NOT NULL, -- Balance value after a period
    min_balance BIGINT    NOT NULL, -- Minimum balance during the period
    max_balance BIGINT    NOT NULL, -- Maximum balance during the period

    source_op   BIGINT    NOT NULL, -- The operation triggered last balance change

    CONSTRAINT pk_saving_history_by_month PRIMARY KEY (account, nai, updated_at)
  );
  PERFORM hive.app_register_table( __schema_name, 'saving_history_by_month', __schema_name );

  CREATE TABLE IF NOT EXISTS saving_history_by_day
  (
    account     INT       NOT NULL, -- Balance owner account id
    nai         SMALLINT  NOT NULL, -- Balance type (currency)
    updated_at  TIMESTAMP NOT NULL, -- Period end time

    balance     BIGINT    NOT NULL, -- Balance value after a period
    min_balance BIGINT    NOT NULL, -- Minimum balance during the period
    max_balance BIGINT    NOT NULL, -- Maximum balance during the period

    source_op   BIGINT    NOT NULL, -- The operation triggered last balance change

    CONSTRAINT pk_saving_history_by_day PRIMARY KEY (account, nai, updated_at)
  );
  PERFORM hive.app_register_table( __schema_name, 'saving_history_by_day', __schema_name );

  ------------- LIQUID HBD INTEREST STATE ----------------
  -- Per-account accumulator for liquid HBD interest, mirroring the chain's account_object
  -- fields (hived database.cpp adjust_hbd_balance). Frozen from HF25 onward. Consumers
  -- (e.g. HAFBE get_account) compute pending interest from this state and the witness rate.
  CREATE TABLE IF NOT EXISTS account_hbd_interest
  (
    account                   INT       NOT NULL,                -- HAF account id (hive.accounts_view.id)
    hbd_seconds               NUMERIC   NOT NULL DEFAULT 0,      -- Σ(liquid HBD balance × seconds) since the last interest payment; reset to 0 on payment
    hbd_seconds_last_update   TIMESTAMP NOT NULL,                -- effective_ts of the latest liquid HBD balance change (anchor for the next accrual)
    last_balance              BIGINT    NOT NULL DEFAULT 0,      -- liquid HBD balance (satoshis) immediately after hbd_seconds_last_update
    hbd_last_interest_payment TIMESTAMP NOT NULL,                -- effective_ts of the latest liquid HBD interest payment (30-day compound anchor)
    CONSTRAINT pk_account_hbd_interest PRIMARY KEY (account)
  );
  PERFORM hive.app_register_table( __schema_name, 'account_hbd_interest', __schema_name );

  ------------- TRANSFER STATISTICS ----------------
  CREATE TABLE IF NOT EXISTS transfer_stats_by_month
  (
    nai                 SMALLINT  NOT NULL, -- NAI of the transfer
    updated_at          TIMESTAMP NOT NULL, -- Period start (bucket, date_trunc of created_at)
    sum_transfer_amount BIGINT    NOT NULL, -- Total amount of transfered tokens
    max_transfer_amount BIGINT    NOT NULL, -- Maximum single transfer amount
    min_transfer_amount BIGINT    NOT NULL, -- Minimum single transfer amount
    transfer_count      INT       NOT NULL, -- Number of transfers during the period
    last_block_num      INT       NOT NULL, -- Last block number included in the statistics

    CONSTRAINT pk_transfer_stats_by_month PRIMARY KEY (nai, updated_at)
  );
  PERFORM hive.app_register_table( __schema_name, 'transfer_stats_by_month', __schema_name );

  CREATE TABLE IF NOT EXISTS transfer_stats_by_day
  (
    nai                 SMALLINT  NOT NULL, -- NAI of the transfer
    updated_at          TIMESTAMP NOT NULL, -- Period start (bucket, date_trunc of created_at)
    sum_transfer_amount BIGINT    NOT NULL, -- Total amount of transfers
    max_transfer_amount BIGINT    NOT NULL, -- Maximum single transfer amount
    min_transfer_amount BIGINT    NOT NULL, -- Minimum single transfer amount
    transfer_count      INT       NOT NULL, -- Number of transfers during the period
    last_block_num      INT       NOT NULL, -- Last block number included in the statistics

    CONSTRAINT pk_transfer_stats_by_day PRIMARY KEY (nai, updated_at)
  );
  PERFORM hive.app_register_table( __schema_name, 'transfer_stats_by_day', __schema_name );

  CREATE TABLE IF NOT EXISTS transfer_stats_by_hour
  (
    nai                 SMALLINT  NOT NULL, -- NAI of the transfer
    updated_at          TIMESTAMP NOT NULL, -- Period start (bucket, date_trunc of created_at)
    sum_transfer_amount BIGINT    NOT NULL, -- Total amount of transfers
    max_transfer_amount BIGINT    NOT NULL, -- Maximum single transfer amount
    min_transfer_amount BIGINT    NOT NULL, -- Minimum single transfer amount
    transfer_count      INT       NOT NULL, -- Number of transfers during the period
    last_block_num      INT       NOT NULL, -- Last block number included in the statistics

    CONSTRAINT pk_transfer_stats_by_hour PRIMARY KEY (nai, updated_at)
  );
  PERFORM hive.app_register_table( __schema_name, 'transfer_stats_by_hour', __schema_name );

  ------------- VESTING (POWER-UP / POWER-DOWN) STATISTICS ----------------
  -- Pre-aggregated vesting activity stored TALL: one row per (kind[, account], period)
  -- instead of a column per kind. Adding a new event kind = new rows, no schema change.
  -- The API reconstructs the wide per-period shape with a pivot
  -- (SUM(<col>) FILTER (WHERE kind = N)) at read time.
  --   kind 1 = power_up                  (transfer_to_vesting; HIVE moved into VESTS)
  --   kind 2 = power_down_init           (withdraw_vesting; amount=0 cancellations excluded)
  --   kind 3 = power_down_fill           (fill_vesting_withdraw, the account's OWN power-down)
  --   kind 4 = power_down_route_received (routed fill received from another account, to<>from;
  --                                       PER-ACCOUNT ONLY — never written to the global tables)
  -- op_count    = number of ops in the bucket.
  -- hive_amount = HIVE satoshi (×1000); vests_amount = VESTS satoshi (×1e6 post-HF1), NUMERIC
  --   (sum-of-period VESTS routinely overflows BIGINT; total VESTS supply ~10^14 satoshi).
  -- Per kind the amounts carry what THAT side actually moved (kind 3 hive = realised HIVE of an
  -- own power-down; kind 4 hive/vests = the routed deposit the recipient received). See issue #54.
  CREATE TABLE IF NOT EXISTS vesting_stats_by_month
  (
    kind           SMALLINT  NOT NULL, -- 1=power_up, 2=power_down_init, 3=power_down_fill (global has no kind 4)
    updated_at     TIMESTAMP NOT NULL, -- Period start (month bucket, date_trunc of created_at)
    op_count       INT       NOT NULL DEFAULT 0,
    hive_amount    BIGINT    NOT NULL DEFAULT 0, -- HIVE satoshi (×1000)
    vests_amount   NUMERIC   NOT NULL DEFAULT 0, -- VESTS satoshi (×1e6 post-HF1)
    last_block_num INT       NOT NULL,

    CONSTRAINT pk_vesting_stats_by_month PRIMARY KEY (updated_at, kind)
  );
  PERFORM hive.app_register_table( __schema_name, 'vesting_stats_by_month', __schema_name );

  CREATE TABLE IF NOT EXISTS vesting_stats_by_day
  (
    kind           SMALLINT  NOT NULL,
    updated_at     TIMESTAMP NOT NULL, -- Period start (day bucket, date_trunc of created_at)
    op_count       INT       NOT NULL DEFAULT 0,
    hive_amount    BIGINT    NOT NULL DEFAULT 0,
    vests_amount   NUMERIC   NOT NULL DEFAULT 0,
    last_block_num INT       NOT NULL,

    CONSTRAINT pk_vesting_stats_by_day PRIMARY KEY (updated_at, kind)
  );
  PERFORM hive.app_register_table( __schema_name, 'vesting_stats_by_day', __schema_name );

  -- Per-account vesting event history (one row per impacted account per op).
  -- Mirrors account_balance_history: append-only, no PK during massive sync,
  -- composite indexes built post-sync. Backs /accounts/{name}/vesting-history.
  CREATE TABLE IF NOT EXISTS account_vesting_history
  (
    account        INT      NOT NULL, -- impacted account id (from or to)
    vesting_seq_no INT      NOT NULL, -- per (account), monotonic across all kinds (filter='all' pagination)
    kind_seq_no    INT      NOT NULL, -- per (account, kind), monotonic (filter=specific pagination)
    kind           SMALLINT NOT NULL, -- 1=power_up, 2=power_down_init, 3=power_down_fill, 4=power_down_route_received
    hive_amount    BIGINT   NOT NULL DEFAULT 0, -- HIVE satoshi (×1000), 0 when n/a
    vests_amount   NUMERIC  NOT NULL DEFAULT 0, -- VESTS satoshi (×1e6 post-HF1), 0 when n/a
    source_op      BIGINT   NOT NULL  -- hafd.operations.id; block_num via hafd.operation_id_to_block_num
  );
  PERFORM hive.app_register_table( __schema_name, 'account_vesting_history', __schema_name );
  PERFORM set_history_tables_insert_only_reloptions();

  -- Per-account vesting stats aggregated daily / monthly. Same TALL shape as the
  -- global vesting_stats_by_day/_month but with `account` as part of the PK, so each
  -- (account, kind, day|month) gets its own row. Backs /accounts/{name}/vesting-stats;
  -- the endpoint pivots kinds into the wide response. Covers kinds 1-3 only; kind=4
  -- (power_down_route_received) is history-only and intentionally excluded from these
  -- aggregates (a route recipient is not powering down). Yearly granularity is rolled up
  -- on the fly from the monthly table at query time.
  CREATE TABLE IF NOT EXISTS account_vesting_by_month
  (
    account        INT       NOT NULL,
    kind           SMALLINT  NOT NULL, -- 1=power_up, 2=power_down_init, 3=power_down_fill (kind=4 route_received is history-only, excluded from these aggregates)
    updated_at     TIMESTAMP NOT NULL, -- Period start (month bucket, date_trunc of created_at)
    op_count       INT       NOT NULL DEFAULT 0,
    hive_amount    BIGINT    NOT NULL DEFAULT 0, -- HIVE satoshi (×1000)
    vests_amount   NUMERIC   NOT NULL DEFAULT 0, -- VESTS satoshi (×1e6 post-HF1)
    last_block_num INT       NOT NULL,

    CONSTRAINT pk_account_vesting_by_month PRIMARY KEY (account, updated_at, kind)
  );
  PERFORM hive.app_register_table( __schema_name, 'account_vesting_by_month', __schema_name );

  CREATE TABLE IF NOT EXISTS account_vesting_by_day
  (
    account        INT       NOT NULL,
    kind           SMALLINT  NOT NULL,
    updated_at     TIMESTAMP NOT NULL, -- Period start (day bucket, date_trunc of created_at)
    op_count       INT       NOT NULL DEFAULT 0,
    hive_amount    BIGINT    NOT NULL DEFAULT 0,
    vests_amount   NUMERIC   NOT NULL DEFAULT 0,
    last_block_num INT       NOT NULL,

    CONSTRAINT pk_account_vesting_by_day PRIMARY KEY (account, updated_at, kind)
  );
  PERFORM hive.app_register_table( __schema_name, 'account_vesting_by_day', __schema_name );

  ------------- CONVERTS STATE ----------------
  CREATE TABLE IF NOT EXISTS convert_state
  (
    owner_id      INT      NOT NULL, -- hive.accounts_view.id
    request_id    BIGINT   NOT NULL, -- unique per owner
    nai           SMALLINT NOT NULL, -- 13=HBD, 21=HIVE
    remaining     BIGINT   NOT NULL, -- satoshis (HIVE/HBD ×1000)
    request_block INT      NOT NULL, -- block when convert was requested

    CONSTRAINT pk_convert_state PRIMARY KEY (owner_id, request_id, nai)
  );
  PERFORM hive.app_register_table(__schema_name, 'convert_state', __schema_name);

  ------------- ORDER STATE ----------------
  CREATE TABLE IF NOT EXISTS order_state
  (
    owner_id      INT      NOT NULL, -- hive.accounts_view.id
    order_id      BIGINT   NOT NULL, -- per-owner unique
    nai           SMALLINT NOT NULL, -- 13=HBD, 21=HIVE
    remaining     BIGINT   NOT NULL, -- satoshis (HIVE/HBD ×1000)
    block_created INT      NOT NULL, -- block when order was created

    CONSTRAINT pk_order_state PRIMARY KEY (owner_id, order_id)
  );
  PERFORM hive.app_register_table(__schema_name, 'order_state', __schema_name);

  ------------- ESCROW STATE ----------------
  CREATE TABLE IF NOT EXISTS escrow_state
  (
    from_id        INT      NOT NULL, -- hive.accounts_view.id
    escrow_id      BIGINT   NOT NULL, -- unique per "from"
    hive_nai       SMALLINT NOT NULL, -- 13=HBD, 21=HIVE
    hive_amount    BIGINT   NOT NULL, -- satoshis (×1000)
    hbd_nai        SMALLINT NOT NULL, -- 13=HBD, 21=HIVE
    hbd_amount     BIGINT   NOT NULL, -- satoshis (×1000)
    source_op      BIGINT   NOT NULL, -- last operation affecting escrow
    to_approved    BOOLEAN  NOT NULL DEFAULT FALSE, -- true if escrow_approved_operation was processed
    disputed       BOOLEAN  NOT NULL DEFAULT FALSE, -- true if escrow_dispute_operation was processed

    CONSTRAINT pk_escrow_state PRIMARY KEY (from_id, escrow_id)
  );
  PERFORM hive.app_register_table(__schema_name, 'escrow_state', __schema_name);

  CREATE TABLE IF NOT EXISTS escrow_fees
  (
    from_id        INT      NOT NULL, -- hive.accounts_view.id
    escrow_id      BIGINT   NOT NULL, -- unique per "from"
    nai            SMALLINT NOT NULL, -- 13=HBD, 21=HIVE
    fee_amount     BIGINT   NOT NULL, -- satoshis (×1000)

    CONSTRAINT pk_escrow_fee PRIMARY KEY (from_id, escrow_id)
  );
  PERFORM hive.app_register_table(__schema_name, 'escrow_fees', __schema_name);

  ------------- RC DELEGATIONS ----------------
  -- Current state of each RC delegation pair
  CREATE TABLE IF NOT EXISTS current_rc_delegations
  (
    delegator INT    NOT NULL, -- Account ID (FK to hive.accounts)
    delegatee INT    NOT NULL, -- Account ID (FK to hive.accounts)
    max_rc    BIGINT NOT NULL, -- Amount of RC delegated
    source_op BIGINT NOT NULL, -- Operation ID of last change

    CONSTRAINT pk_current_rc_delegations PRIMARY KEY (delegator, delegatee)
  );
  PERFORM hive.app_register_table(__schema_name, 'current_rc_delegations', __schema_name);

  -- Aggregated RC delegation totals per account
  CREATE TABLE IF NOT EXISTS account_rc_delegations
  (
    account      INT    NOT NULL,     -- Account ID
    received_rc  BIGINT DEFAULT 0,    -- Total RC received from all delegators
    delegated_rc BIGINT DEFAULT 0,    -- Total RC delegated to all delegatees

    CONSTRAINT pk_account_rc_delegations PRIMARY KEY (account)
  );
  PERFORM hive.app_register_table(__schema_name, 'account_rc_delegations', __schema_name);

  ------------- DHF PROPOSAL PAYMENTS ----------------
  -- One row per proposal paid at least once. payment_count is also the highest
  -- payment_seq_no in proposal_payments, so processing numbers new payments from it
  -- and the history endpoint pages without counting. A proposal's receiver is fixed
  -- when it is created.
  CREATE TABLE IF NOT EXISTS proposal_payment_totals
  (
    proposal_id         INT       NOT NULL,
    receiver            INT       NOT NULL, -- hive.accounts_view.id
    total_paid          BIGINT    NOT NULL, -- HBD satoshis (×1000)
    payment_count       INT       NOT NULL,
    first_payment_block INT       NOT NULL,
    first_payment_at    TIMESTAMP NOT NULL,
    last_payment_block  INT       NOT NULL,
    last_payment_at     TIMESTAMP NOT NULL,

    CONSTRAINT pk_proposal_payment_totals PRIMARY KEY (proposal_id)
  );
  PERFORM hive.app_register_table(__schema_name, 'proposal_payment_totals', __schema_name);

  -- Every proposal_pay_operation, numbered 1..payment_count per proposal in operation
  -- order. Kept rather than read back from HAF: the operations carry proposal_id
  -- only in their body, so the history of one proposal would scan every payment.
  CREATE TABLE IF NOT EXISTS proposal_payments
  (
    proposal_id    INT    NOT NULL,
    payment_seq_no INT    NOT NULL,
    amount         BIGINT NOT NULL, -- HBD satoshis (×1000)
    source_op      BIGINT NOT NULL, -- hafd.operations.id; block_num via hafd.operation_id_to_block_num

    CONSTRAINT pk_proposal_payments PRIMARY KEY (proposal_id, payment_seq_no)
  );
  PERFORM hive.app_register_table(__schema_name, 'proposal_payments', __schema_name);

  ------------- SWITCH TO NON-FORKING FOR MASSIVE SYNC ----------------
  -- Non-forking avoids hive_rowid indexes during massive sync.
  -- Also required to match hafbe_app.sql's post-creation sequence so that
  -- hafbe_app and hafbe_bal are synchronized (same events_id,
  -- is_attached, is_forking). Without this, app_check_contexts_synchronized
  -- fails when hafbe_app.main() calls app_next_iteration on both contexts.
  -- set_non_forking reattaches at the irreversible block, so we must
  -- detach and reset position to 0 afterward.
  PERFORM hive.app_context_set_non_forking(__schema_name);
  PERFORM hive.app_context_detach(__schema_name);
  PERFORM hive.app_set_current_block_num(__schema_name, 0);

  ------------- INDEX REGISTRATION AND MASSIVE SYNC OPTIMIZATION ----------------
  -- Register app indexes with HAF for drop/restore lifecycle.
  -- Indexes are dropped during massive sync (no reads) and restored at LIVE transition.
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE UNIQUE INDEX IF NOT EXISTS idx_account_balance_history_account_seq_num_idx ON ' || __schema_name || '.account_balance_history(account, nai, balance_seq_no)');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE UNIQUE INDEX IF NOT EXISTS idx_account_savings_history_account_seq_num_idx ON ' || __schema_name || '.account_savings_history(account, nai, balance_seq_no)');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE INDEX IF NOT EXISTS idx_account_balance_history_account_block_num_idx ON ' || __schema_name || '.account_balance_history(account, nai, hafd.operation_id_to_block_num(source_op))');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE INDEX IF NOT EXISTS idx_account_savings_history_account_block_num_idx ON ' || __schema_name || '.account_savings_history(account, nai, hafd.operation_id_to_block_num(source_op))');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE INDEX IF NOT EXISTS idx_account_balance_nai_balance_idx ON ' || __schema_name || '.current_account_balances(nai, balance DESC)');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE INDEX IF NOT EXISTS idx_account_savings_nai_balance_idx ON ' || __schema_name || '.account_savings(nai, balance DESC)');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE INDEX IF NOT EXISTS idx_current_accounts_delegations_delegatee_idx ON ' || __schema_name || '.current_accounts_delegations(delegatee)');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE INDEX IF NOT EXISTS idx_current_rc_delegations_delegatee ON ' || __schema_name || '.current_rc_delegations(delegatee)');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE INDEX IF NOT EXISTS idx_recurrent_transfers_to_account_idx ON ' || __schema_name || '.recurrent_transfers(to_account)');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE UNIQUE INDEX IF NOT EXISTS idx_account_vesting_history_account_seq_no ON ' || __schema_name || '.account_vesting_history(account, vesting_seq_no)');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE UNIQUE INDEX IF NOT EXISTS idx_account_vesting_history_kind_seq_no ON ' || __schema_name || '.account_vesting_history(account, kind, kind_seq_no)');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE INDEX IF NOT EXISTS idx_account_vesting_history_block_num ON ' || __schema_name || '.account_vesting_history(account, hafd.operation_id_to_block_num(source_op))');
  PERFORM hive.app_register_index_dependency(__schema_name,
    'CREATE INDEX IF NOT EXISTS idx_account_vesting_history_kind_block_num ON ' || __schema_name || '.account_vesting_history(account, kind, hafd.operation_id_to_block_num(source_op))');

  -- Drop app indexes for massive sync (will be restored at LIVE transition)
  PERFORM hive.app_save_and_drop_indexes(__schema_name);

END
$$;

-- Installs that predate the reloptions return early above.
SELECT set_history_tables_insert_only_reloptions();

-- Early block processing: hive.app_next_iteration delivers irreversible blocks
-- while hived still replays with psql-massive-index-policy=keep-monotonic, before
-- HAF has rebuilt the core indexes it defers to the end of the replay. Block
-- processing reads operations only by block range and looks accounts up by name
-- (indexes HAF keeps, hive/haf#381); finalization waits for HAF, see
-- haf_massive_sync_finished(). Outside the "context already exists" early return
-- so a reinstall opts in too. An embedding application's group starts early only
-- once all its contexts opted in.
DO $$
DECLARE
  __schema_name TEXT;
BEGIN
  SHOW SEARCH_PATH INTO __schema_name;
  IF to_regproc('hive.app_context_set_early_block_processing') IS NULL THEN
    RAISE NOTICE 'btracker: HAF has no early block processing (hive/haf#379); context % waits for hive.is_instance_ready()', __schema_name;
    RETURN;
  END IF;
  PERFORM hive.app_context_set_early_block_processing(ARRAY[__schema_name]::hive.contexts_group);
END
$$;

-- ============================================================================
-- CONTROL FUNCTIONS
-- ============================================================================
-- These functions manage the application processing lifecycle.
-- Used by scripts/process_blocks.sh to control block processing.

/**
 * continueProcessing()
 * --------------------
 * Check if the application should continue processing blocks.
 * Called in the main loop to allow graceful shutdown.
 *
 * @returns TRUE if processing should continue, FALSE to stop
 */
CREATE OR REPLACE FUNCTION continueProcessing()
RETURNS BOOLEAN
LANGUAGE 'plpgsql' STABLE
AS
$$
BEGIN
  RETURN continue_processing FROM btracker_app_status LIMIT 1;
END
$$;

/**
 * allowProcessing()
 * -----------------
 * Enable block processing. Called at application startup
 * to reset the processing flag after a previous stop.
 */
CREATE OR REPLACE FUNCTION allowProcessing()
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
BEGIN
  UPDATE btracker_app_status SET continue_processing = True;
END
$$;

/**
 * stopProcessing()
 * ----------------
 * Signal the application to stop processing after the current block.
 * Must be called from a separate session and committed to take effect.
 * The main loop will exit gracefully on next iteration check.
 *
 * Usage: Call from psql or separate connection, then COMMIT.
 */
CREATE OR REPLACE FUNCTION stopProcessing()
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
BEGIN
  UPDATE btracker_app_status SET continue_processing = False;
END
$$;

/**
 * isIndexesCreated()
 * ------------------
 * Check if performance indexes have been created.
 * Used to determine if we're transitioning from MASSIVE to LIVE stage.
 * Indexes are created once before entering LIVE processing.
 *
 * Answers for the schema the function is installed in, which it names itself:
 * one database may hold several balance tracker schemas (a standalone one and
 * haf_block_explorer's embedded hafbe_bal), each finalized on its own, and the
 * callers' search_path need not start with the schema.
 *
 * @returns TRUE if indexes exist, FALSE otherwise
 */
DO $$
DECLARE
  __schema_name TEXT;
BEGIN
  SHOW SEARCH_PATH INTO __schema_name;

  EXECUTE format(
    $BODY$
      CREATE OR REPLACE FUNCTION %I.isIndexesCreated()
      RETURNS BOOLEAN
      LANGUAGE 'plpgsql' STABLE
      AS
      $f$
      BEGIN
        RETURN to_regclass(%L) IS NOT NULL;
      END
      $f$
    $BODY$, __schema_name, format('%I.idx_account_balance_nai_balance_idx', __schema_name));
END
$$;

/**
 * period_rollups_backfilled
 * -------------------------
 * One row once finalize_massive_sync_before_forking() has backfilled the
 * by-day/by-month balance and savings rollups, inserted in the transaction that
 * backfills them, so it commits and rolls back with them. Created outside the
 * context's creation so an upgraded install gets it. Not registered with the
 * context: a fork never rewinds the backfill, which covers irreversible blocks.
 */
CREATE TABLE IF NOT EXISTS period_rollups_backfilled
(
  backfilled_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

/**
 * period_rollups_maintained()
 * ---------------------------
 * Whether block processing maintains the by-day/by-month balance and savings
 * rollups incrementally: once the massive-sync backfill has committed
 * (period_rollups_backfilled), or once the app indexes exist (an install
 * finalized before that table existed). Until then massive sync defers them to
 * finalize_massive_sync_before_forking(). Names its schema as isIndexesCreated()
 * does.
 *
 * @returns TRUE when the rollups are current and kept so per batch
 */
DO $$
DECLARE
  __schema_name TEXT;
BEGIN
  SHOW SEARCH_PATH INTO __schema_name;

  EXECUTE format(
    $BODY$
      CREATE OR REPLACE FUNCTION %I.period_rollups_maintained()
      RETURNS BOOLEAN
      LANGUAGE 'plpgsql' STABLE
      AS
      $f$
      BEGIN
        RETURN EXISTS (SELECT FROM %I.period_rollups_backfilled) OR %I.isIndexesCreated();
      END
      $f$
    $BODY$, __schema_name, __schema_name, __schema_name);
END
$$;

/**
 * period_rollups_backfill_progress
 * --------------------------------
 * At most one row, while finalize_massive_sync_before_forking_step() is part way
 * through: the phase its next call runs and, per rollup kind, the highest
 * account whose rollups are backfilled (-1 for none). Also the day map the
 * rollup chunks group by: the first block of each day (day_first_blocks) and
 * that day (days), covering blocks up to days_through_block. While a history
 * table of an order_* phase is rewritten in key order
 * (order_history_table_by_key_step), the rewrite's progress: the table's heap
 * pages when it began (order_heap_pages, NULL before), the pages staged so far
 * and per staging step, the key ranges (order_parts), whether the table is
 * truncated and how many ranges are copied back into it, the rows staged and
 * copied back, and when the rewrite began. Each chunk
 * updates it in its own transaction; the chunk that inserts the
 * period_rollups_backfilled row deletes it. Not registered with the context, as
 * period_rollups_backfilled.
 */
CREATE TABLE IF NOT EXISTS period_rollups_backfill_progress
(
  phase                TEXT        NOT NULL CHECK (phase IN ('order_balance_history', 'order_savings_history', 'balance_rollups', 'saving_rollups', 'freeze')),
  balance_through      INT         NOT NULL DEFAULT -1,
  saving_through       INT         NOT NULL DEFAULT -1,
  day_first_blocks     INT[]       NOT NULL DEFAULT '{}',
  days                 TIMESTAMP[] NOT NULL DEFAULT '{}',
  days_through_block   INT         NOT NULL DEFAULT 0,
  order_heap_pages     BIGINT,
  order_pages_per_step BIGINT,
  order_staged_pages   BIGINT      NOT NULL DEFAULT 0,
  order_parts          INT,
  order_truncated      BOOLEAN     NOT NULL DEFAULT FALSE,
  order_copied_parts   INT         NOT NULL DEFAULT 0,
  order_staged_rows    BIGINT      NOT NULL DEFAULT 0,
  order_copied_rows    BIGINT      NOT NULL DEFAULT 0,
  order_started_at     TIMESTAMPTZ
);
-- An install upgraded part way through finalize has the table without them.
ALTER TABLE period_rollups_backfill_progress
  ADD COLUMN IF NOT EXISTS order_heap_pages     BIGINT,
  ADD COLUMN IF NOT EXISTS order_pages_per_step BIGINT,
  ADD COLUMN IF NOT EXISTS order_staged_pages   BIGINT      NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS order_parts          INT,
  ADD COLUMN IF NOT EXISTS order_truncated      BOOLEAN     NOT NULL DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS order_copied_parts   INT         NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS order_staged_rows    BIGINT      NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS order_copied_rows    BIGINT      NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS order_started_at     TIMESTAMPTZ;

/**
 * period_rollups_backfilled_through()
 * -----------------------------------
 * The highest account id whose by-day/by-month rollups of kind _kind
 * ('balance' or 'saving') block processing maintains per batch: every account
 * once period_rollups_maintained(), else the accounts the chunked backfill has
 * already done (period_rollups_backfill_progress), else none (-1). Accounts above
 * it are left to a later backfill chunk, which reads their whole history. Names
 * its schema as isIndexesCreated() does.
 *
 * @param _kind  'balance' or 'saving'
 * @returns the highest maintained account id, -1 when none is
 */
DO $$
DECLARE
  __schema_name TEXT;
BEGIN
  SHOW SEARCH_PATH INTO __schema_name;

  EXECUTE format(
    $BODY$
      CREATE OR REPLACE FUNCTION %I.period_rollups_backfilled_through(_kind TEXT)
      RETURNS INT
      LANGUAGE 'plpgsql' STABLE
      AS
      $f$
      BEGIN
        IF %I.period_rollups_maintained() THEN
          RETURN 2147483647;
        END IF;
        RETURN COALESCE(
          (SELECT CASE _kind WHEN 'balance' THEN p.balance_through WHEN 'saving' THEN p.saving_through END
           FROM %I.period_rollups_backfill_progress p),
          -1);
      END
      $f$
    $BODY$, __schema_name, __schema_name, __schema_name);
END
$$;

/**
 * haf_massive_sync_finished()
 * ---------------------------
 * Whether HAF has finished its own massive sync, i.e. rebuilt every core index
 * (hive.is_instance_ready()). With early block processing the context receives
 * blocks before that, and may even reach the LIVE stage while HAF is still
 * restoring its deferred indexes after the replay.
 *
 * @returns TRUE once HAF's massive sync is over
 */
CREATE OR REPLACE FUNCTION haf_massive_sync_finished()
RETURNS BOOLEAN
LANGUAGE 'plpgsql' STABLE
AS
$$
BEGIN
  RETURN hive.is_instance_ready();
END
$$;

/**
 * is_massive_sync_pending()
 * -------------------------
 * Whether a block range must still be processed massively, before
 * finalize_massive_sync(): in the MASSIVE_PROCESSING stage, and in the LIVE
 * stage while HAF's own massive sync has not finished and nobody has finalized
 * this context yet. The stage alone is not enough: app_next_iteration picks it
 * against the estimated chain head, so it stays massive while hived replays,
 * but the context can catch up within the live threshold near the end of the
 * replay, while HAF is still restoring its indexes. Finalizing then would
 * build the app indexes and rewrite the history long before HAF is done.
 *
 * A context already switched to forking was finalized (or, under an embedding
 * application, finalize_massive_sync_before_forking() already ran for it), so
 * finalization must not be held back any more. The app indexes are no sign of
 * it: an embedding application may restore them in a massive iteration
 * (finalize_massive_sync_restore_indexes), and switching the context to forking
 * is still finalize_massive_sync()'s.
 *
 * @param _context_name  HAF context name (typically schema name)
 * @returns TRUE to process massively, FALSE to finalize and process live
 */
CREATE OR REPLACE FUNCTION is_massive_sync_pending(_context_name hive.context_name)
RETURNS BOOLEAN
LANGUAGE 'plpgsql' STABLE
AS
$$
BEGIN
  IF hive.get_current_stage_name(_context_name) = 'MASSIVE_PROCESSING' THEN
    RETURN TRUE;
  END IF;

  RETURN NOT hive.app_is_forking(_context_name)
     AND NOT haf_massive_sync_finished();
END
$$;

-- ============================================================================
-- OPERATIONS PRE-FETCH
-- ============================================================================
-- Materializes operations_view into a temp table once per batch to avoid
-- redundant view scans across the 11 process_* functions.

/**
 * btracker_reset_batch_table()
 * ----------------------------
 * Empty the session temp table _table for the next batch, keeping it when
 * _keep allows. A kept table is emptied with DELETE, so it keeps its OID and
 * the cached plans of the process_* statements that read it stay valid:
 * DROP/CREATE, TRUNCATE and ANALYZE all invalidate them, and planning those
 * statements again cost about 22 ms of every live block (#118).
 *
 * DELETE leaves the dead rows in place (autovacuum skips temp tables and VACUUM
 * cannot run inside a block's transaction), so the heap of _btracker_ops_batch
 * grows by about a page per live block, and each of the ~20 scans of it a block
 * runs reads every page (about 0.8 us per dead page). A table over
 * __max_kept_pages is dropped instead: re-planning once per ~64 blocks costs
 * less than scanning a larger heap, and the bound still holds the largest live
 * blocks (~1,000 operations, ~35 pages).
 *
 * A temp view of that name (a batch read from HAF's operation stage,
 * btracker_prefetch_operations) is dropped and never kept. It outlives the
 * transaction that read it, and HAF dropping the stage chunk under it
 * (hive.operation_stage_release, DROP TABLE ... CASCADE in another session) drops
 * it too, also while this DROP waits for its lock: a view gone by then is not an
 * error.
 *
 * @param _table  Temp table name
 * @param _keep   Keep an existing table (live, single-block processing);
 *                FALSE drops it (massive sync, whose batches vary in size and
 *                need fresh statistics)
 * @returns TRUE when the table was kept and emptied, FALSE when it does not
 *          exist any more and the caller must create it
 */
CREATE OR REPLACE FUNCTION btracker_reset_batch_table(_table TEXT, _keep BOOLEAN)
RETURNS BOOLEAN
LANGUAGE plpgsql VOLATILE
AS
$$
DECLARE
  __max_kept_pages CONSTANT INT := 64;
  __table REGCLASS := to_regclass('pg_temp.' || quote_ident(_table));
BEGIN
  IF __table IS NOT NULL AND (SELECT c.relkind FROM pg_class c WHERE c.oid = __table) = 'v' THEN
    EXECUTE format('DROP VIEW IF EXISTS pg_temp.%I', _table);
    RETURN FALSE;
  END IF;

  IF _keep AND __table IS NOT NULL
     AND pg_relation_size(__table) <= __max_kept_pages * current_setting('block_size')::INT THEN
    EXECUTE format('DELETE FROM %s', __table);
    RETURN TRUE;
  END IF;

  EXECUTE format('DROP TABLE IF EXISTS pg_temp.%I', _table);
  RETURN FALSE;
END
$$;

/**
 * btracker_haf_staged_operations()
 * --------------------------------
 * The relation over HAF's shared operation stage (hive/haf#561,
 * hive.app_attach_staged_operations) holding the operations of _from.._to, to
 * be read in the calling transaction only; NULL when the stage does not cover
 * the range, and the caller then stages it from operations_view itself. NULL on
 * a HAF without the stage, when the stage leaves out a type of
 * btracker_backend.staged_op_types(), when a chunk of the range is not staged,
 * and when the context's row in hafd.contexts stays locked past
 * __lock_wait (100 ms): the first attach registers the context as a consumer of the
 * stage by updating that row, which the driver's transaction holds while it
 * waits for the worker connections of the concurrent sync (begin_parallel_range
 * registers it from the driver's transaction instead).
 *
 * Also NULL, with a NOTICE, when the attach fails with "cache lookup failed for
 * relation": HAF's attach replaces the session's previous staged_operations_<context>
 * view, and HAF releasing the chunk under it (DROP TABLE ... CASCADE in another
 * session) can drop that view after the attach resolved it by name. The callers
 * drop the view at the end of each batch (btracker_detach_haf_stage), so the
 * attach normally finds none to replace.
 */
CREATE OR REPLACE FUNCTION btracker_haf_staged_operations(_from INT, _to INT)
RETURNS REGCLASS
LANGUAGE plpgsql VOLATILE
AS
$$
DECLARE
  __lock_wait CONSTANT TEXT := '100ms';
  __lock_timeout TEXT := current_setting('lock_timeout');
  __covers_types BOOLEAN;
  __stage REGCLASS;
BEGIN
  IF NOT EXISTS (
    SELECT FROM pg_proc p
    WHERE p.pronamespace = 'hive'::REGNAMESPACE AND p.proname = 'app_attach_staged_operations'
  ) THEN
    RETURN NULL;
  END IF;

  EXECUTE 'SELECT $1 <@ hive.operation_stage_op_types()' INTO __covers_types USING btracker_backend.staged_op_types();
  IF NOT __covers_types THEN
    RETURN NULL;
  END IF;

  BEGIN
    PERFORM set_config('lock_timeout', __lock_wait, true);
    EXECUTE format('SELECT hive.app_attach_staged_operations(%L, $1, $2)', current_schema()) INTO __stage USING _from, _to;
    PERFORM set_config('lock_timeout', __lock_timeout, true);
  EXCEPTION
    WHEN lock_not_available THEN
      RAISE NOTICE 'btracker: the context row stayed locked, blocks %..% are staged without HAF''s operation stage', _from, _to;
      RETURN NULL;
    WHEN internal_error THEN
      IF SQLERRM NOT LIKE 'cache lookup failed for relation %' THEN
        RAISE;
      END IF;
      RAISE NOTICE 'btracker: a relation of HAF''s operation stage vanished during the attach (%), blocks %..% are staged without it', SQLERRM, _from, _to;
      RETURN NULL;
  END;
  RETURN __stage;
END
$$;

/**
 * btracker_detach_haf_stage()
 * ---------------------------
 * Ends this session's use of HAF's operation stage for the batch: drops
 * _btracker_ops_batch when it is a view (btracker_prefetch_operations over the
 * stage) and the view hive.app_attach_staged_operations made,
 * pg_temp.staged_operations_<context>. Left in place they would outlive the
 * transaction, and HAF releasing their chunk (DROP TABLE ... CASCADE in another
 * session) would drop them under the next batch's attach. A view already gone,
 * also while the DROP waits for that release's lock, is not an error.
 */
CREATE OR REPLACE FUNCTION btracker_detach_haf_stage()
RETURNS VOID
LANGUAGE plpgsql VOLATILE
AS
$$
DECLARE
  __stage TEXT := format('pg_temp.%I', 'staged_operations_' || current_schema());
BEGIN
  IF (SELECT c.relkind FROM pg_class c WHERE c.oid = to_regclass('pg_temp._btracker_ops_batch')) = 'v' THEN
    DROP VIEW IF EXISTS pg_temp._btracker_ops_batch;
  END IF;
  IF to_regclass(__stage) IS NOT NULL THEN
    EXECUTE format('DROP VIEW IF EXISTS %s', __stage);
  END IF;
END
$$;

/**
 * btracker_prefetch_operations()
 * ------------------------------
 * Pre-fetch the operations of a block range the processing reads into a
 * temporary table: those of btracker_backend.staged_op_types(), and of
 * custom_json only the id='rc' ones (votes, comments and most custom_json, the
 * bulk of a range, are left out). Called once per batch before the 11 process_*
 * functions, which then read from _btracker_ops_batch instead of scanning
 * operations_view independently (eliminating 10+ redundant view traversals per
 * batch).
 * Also resolves the batch's balance-clearing ops into _btracker_clears_batch
 * (btracker_backend.prefetch_account_clears).
 *
 * A single-block batch (live) keeps the table of the previous one
 * (btracker_reset_batch_table) and is not analyzed: ANALYZE invalidates the
 * cached plans of its readers like a DROP does. The table is analyzed whenever
 * it is created, so massive sync analyzes every batch.
 *
 * A multi-block batch that HAF's operation stage covers
 * (btracker_haf_staged_operations) is not copied: _btracker_ops_batch is then a
 * temp view of the same operations over the stage, usable in this transaction
 * only, and the clears are probed (prefetch_account_clears, given no row count).
 * The caller drops the views at the end of the batch (btracker_detach_haf_stage).
 *
 * @param _from  First block number in range
 * @param _to    Last block number in range
 */
CREATE OR REPLACE FUNCTION btracker_prefetch_operations(_from INT, _to INT)
RETURNS VOID
LANGUAGE plpgsql VOLATILE
AS
$$
DECLARE
  __types       SMALLINT[] := btracker_backend.staged_op_types();
  __custom_json INT := btracker_backend.op_custom_json();
  __rc          INT := btracker_backend.custom_json_rc();
  __rows BIGINT;
  __stage REGCLASS;
BEGIN
  IF _from < _to THEN
    __stage := btracker_haf_staged_operations(_from, _to);
  END IF;

  IF __stage IS NOT NULL THEN
    PERFORM btracker_reset_batch_table('_btracker_ops_batch', FALSE);
    EXECUTE format(
      'CREATE TEMP VIEW _btracker_ops_batch AS
       SELECT id, block_num, trx_in_block, op_pos, op_type_id, body_value, custom_json_type_id
       FROM %s
       WHERE op_type_id = ANY(%L::SMALLINT[])
         AND (op_type_id <> %L OR custom_json_type_id = %L)', __stage, __types, __custom_json, __rc);
  ELSIF btracker_reset_batch_table('_btracker_ops_batch', _from = _to) THEN
    INSERT INTO _btracker_ops_batch
    SELECT id, block_num, trx_in_block, op_pos, op_type_id,
           body_value, custom_json_type_id
    FROM operations_view
    WHERE block_num BETWEEN _from AND _to
      AND op_type_id = ANY(__types)
      AND (op_type_id <> __custom_json OR custom_json_type_id = __rc);
    GET DIAGNOSTICS __rows = ROW_COUNT;
  ELSE
    -- CREATE TABLE AS fills a 10k-block batch about 25% faster than an INSERT.
    CREATE TEMP TABLE _btracker_ops_batch AS
    SELECT id, block_num, trx_in_block, op_pos, op_type_id,
           body_value, custom_json_type_id
    FROM operations_view
    WHERE block_num BETWEEN _from AND _to
      AND op_type_id = ANY(__types)
      AND (op_type_id <> __custom_json OR custom_json_type_id = __rc);
    GET DIAGNOSTICS __rows = ROW_COUNT;
    ANALYZE _btracker_ops_batch;
  END IF;

  PERFORM btracker_backend.prefetch_account_clears(_from, _to, __rows);
END
$$;

-- ============================================================================
-- MASSIVE SYNC FINALIZATION
-- ============================================================================

/**
 * haf_has_vacuum_request_kind()
 * -----------------------------
 * Whether HAF has the vacuum request kinds of hive/haf#360: the four-argument
 * hive.app_request_table_vacuum(schema, table, interval, kind).
 */
CREATE OR REPLACE FUNCTION haf_has_vacuum_request_kind()
RETURNS BOOLEAN
LANGUAGE 'sql' STABLE
AS
$$
  SELECT EXISTS (
    SELECT 1 FROM pg_proc
    WHERE pronamespace = 'hive'::regnamespace
      AND proname = 'app_request_table_vacuum'
      AND pronargs = 4
  )
$$;

/**
 * request_history_tables_freeze()
 * -------------------------------
 * Ask HAF for one VACUUM (FREEZE, ANALYZE) of the insert-only history tables,
 * which the key-order rewrite at finalize leaves without a visibility map.
 * VACUUM cannot run inside the application's transaction, so it goes through
 * HAF's out-of-transaction executor; the request is committed with the caller's
 * transaction and runs after it, once that transaction's locks are released.
 *
 * Needs the request kind of hive/haf#360 (a defaulted fourth argument of
 * hive.app_request_table_vacuum(schema, table, interval)). Without it the
 * request is skipped with a NOTICE: the only other kind is VACUUM FULL, a
 * rewrite that leaves no visibility map either.
 *
 * @param _context_name  HAF context name (the application schema)
 */
CREATE OR REPLACE FUNCTION request_history_tables_freeze(_context_name hive.context_name)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
DECLARE
  __table TEXT;
BEGIN
  IF NOT haf_has_vacuum_request_kind() THEN
    RAISE NOTICE 'btracker: HAF has no non-FULL vacuum request kind; skipping VACUUM (FREEZE, ANALYZE) of %.account_balance_history, %.account_savings_history and %.account_vesting_history', _context_name, _context_name, _context_name;
    RETURN;
  END IF;

  FOREACH __table IN ARRAY ARRAY['account_balance_history', 'account_savings_history', 'account_vesting_history'] LOOP
    -- Dynamic so this compiles against a HAF without the four-argument form.
    EXECUTE 'SELECT hive.app_request_table_vacuum($1, $2, NULL::INTERVAL, ''freeze'')'
      USING _context_name::TEXT, __table;
  END LOOP;
END
$$;

/**
 * vacuum_horizon_passed()
 * -----------------------
 * Whether a VACUUM of an application table starting now sees rows inserted by
 * _xid as visible to all, so it can mark their pages all-visible: every
 * transaction and snapshot it waits for is newer than _xid. It counts what
 * VACUUM's horizon counts: backends of this database or of none (a walsender's
 * hot_standby_feedback), except those running a VACUUM themselves, replication
 * slots and this database's prepared transactions. False for the caller's own
 * transaction.
 *
 * @param _xid  Transaction id the rows were inserted by
 */
CREATE OR REPLACE FUNCTION vacuum_horizon_passed(_xid XID)
RETURNS BOOLEAN
LANGUAGE 'sql' VOLATILE
AS
$$
  -- age() orders xids across wraparound: age(x) >= age(_xid) is "x is not newer".
  SELECT age(_xid) > coalesce(age(pg_current_xact_id_if_assigned()::XID), -1)
     AND NOT EXISTS (
           SELECT 1 FROM pg_stat_activity a
           WHERE (a.datid IS NULL OR a.datname = current_database())
             AND (age(a.backend_xmin) >= age(_xid) OR age(a.backend_xid) >= age(_xid))
             AND NOT EXISTS (SELECT 1 FROM pg_stat_progress_vacuum v WHERE v.pid = a.pid))
     AND NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE age(xmin) >= age(_xid))
     AND NOT EXISTS (
           SELECT 1 FROM pg_prepared_xacts
           WHERE database = current_database() AND age(transaction) >= age(_xid))
$$;

/**
 * retry_history_tables_freeze()
 * -----------------------------
 * Request finalize's freeze vacuum of the history tables once more when it ran
 * too early to set their visibility map.
 *
 * Every history row's xmin is at most the id of the transaction of finalize's
 * last chunk, which history_freeze_pending records: the massive-sync batches
 * inserted them before it, and the key-order rewrite either keeps their xmins
 * (CLUSTER) or gives them those of its earlier chunks (the copy-back). VACUUM marks a
 * page all-visible only when its rows' xmins are older than every snapshot still
 * running, and right after finalize hived holds snapshots taken while finalize
 * ran (its background CREATE INDEX CONCURRENTLY builds, for hours on mainnet):
 * the freeze vacuum HAF runs then may complete without marking a page (#136).
 * Waiting for the horizon to pass the finalize transaction covers every row
 * without reading the tables for their newest xmin.
 *
 * Called once per live block. While history_freeze_pending exists it waits for
 * HAF to have carried out finalize's freeze requests and for the vacuum horizon
 * to pass the recorded xid (vacuum_horizon_passed); then, if a history table
 * has fewer than 95% of its pages all-visible, it requests the freeze for the
 * three tables again, which can now set the map, and drops
 * history_freeze_pending either way. A no-op once it is gone.
 *
 * @param _context_name  HAF context name (the application schema)
 */
CREATE OR REPLACE FUNCTION retry_history_tables_freeze(_context_name hive.context_name)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
SECURITY DEFINER
AS
$$
DECLARE
  __rewrite_xid XID;
  __unmapped TEXT[];
BEGIN
  IF to_regclass('history_freeze_pending') IS NULL THEN
    RETURN;
  END IF;

  IF EXISTS (
    SELECT 1 FROM hafd.vacuum_requests
    WHERE schema_name = _context_name
      AND table_name IN ('account_balance_history', 'account_savings_history', 'account_vesting_history')
      AND kind = 'freeze'
      AND status = 'requested'
  ) THEN
    RETURN;
  END IF;

  SELECT rewrite_xid INTO __rewrite_xid FROM history_freeze_pending;
  IF NOT vacuum_horizon_passed(__rewrite_xid) THEN
    RETURN;
  END IF;

  SELECT array_agg(c.relname::TEXT ORDER BY c.relname)
  INTO __unmapped
  FROM pg_class c
  WHERE c.oid IN ('account_balance_history'::regclass, 'account_savings_history'::regclass, 'account_vesting_history'::regclass)
    AND c.relpages > 0
    AND c.relallvisible < 0.95 * c.relpages;

  IF __unmapped IS NOT NULL THEN
    RAISE NOTICE 'btracker: the freeze vacuum of % ran while a snapshot older than finalize (xid %) was held and left no visibility map; requesting it again',
      array_to_string(__unmapped, ', '), __rewrite_xid;
    PERFORM request_history_tables_freeze(_context_name);
  END IF;
  DROP TABLE history_freeze_pending;
END
$$;

/**
 * order_history_table_by_key()
 * ----------------------------
 * Rewrite _table (account_balance_history or account_savings_history) in
 * (account, nai, balance_seq_no) order in one transaction, by CLUSTER: what
 * order_history_table_by_key_step() does instead of its chunked rewrite in a
 * forking context.
 *
 * CLUSTER needs an index on the key, and the registered seq-num indexes are
 * dropped during massive sync (HAF restores them after finalize), so the table
 * is clustered on a temporary index, <table>_key_order_tmp_idx, which the rollup
 * backfill then ranges over as it does after the chunked rewrite. CLUSTER rewrites the
 * table in place under ACCESS EXCLUSIVE, keeping the relation and its HAF
 * registration, and fires no triggers. With wal_level=minimal the rewrite of a
 * relfilenode created in the same transaction is fsynced at commit instead of
 * WAL-logged. CLUSTER keeps the rows' xmins and leaves no visibility map; see
 * request_history_tables_freeze().
 *
 * It cannot be split into shorter transactions: on mainnet that of
 * account_balance_history (~490M rows, 32 GB) took 1h46m. Transient disk until
 * commit: a copy of the table and two builds of its index. The time is logged.
 *
 * @param _table  'account_balance_history' or 'account_savings_history'
 */
CREATE OR REPLACE FUNCTION order_history_table_by_key(_table TEXT)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
DECLARE
  __index TEXT := _table || '_key_order_tmp_idx';
  __started TIMESTAMPTZ := clock_timestamp();
BEGIN
  EXECUTE format('CREATE INDEX %I ON %I (account, nai, balance_seq_no)', __index, _table);
  EXECUTE format('CLUSTER %I USING %I', _table, __index);
  RAISE NOTICE 'btracker: ordered % by (account, nai, balance_seq_no) in %', _table, clock_timestamp() - __started;
END
$$;

/**
 * capture_history_key_order_tail()
 * --------------------------------
 * AFTER INSERT statement trigger of a history table while its key-order rewrite
 * stages it (prepare_history_key_order_copy): copies the statement's rows into
 * <table>_key_order_tail. The staging steps skip those rows and the last step
 * of the rewrite appends them, so a row a massive batch inserts between the
 * staging chunks ends up in the table exactly once, wherever on the heap it
 * landed. SECURITY DEFINER: whoever inserts into the table may not have
 * privileges on the tail.
 */
CREATE OR REPLACE FUNCTION capture_history_key_order_tail()
RETURNS TRIGGER
LANGUAGE 'plpgsql' VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS
$$
BEGIN
  EXECUTE format('INSERT INTO %I.%I SELECT * FROM new_rows', TG_TABLE_SCHEMA, TG_TABLE_NAME || '_key_order_tail');
  RETURN NULL;
END
$$;

/**
 * drop_history_key_order_copy()
 * -----------------------------
 * Drop what a key-order rewrite of _table left before truncating the table
 * (its capture trigger, tail and staging, whichever exist) and clear the
 * rewrite's progress. Raises once the table is truncated: the staged rows not
 * yet copied back are then only in the staging.
 *
 * @param _table  'account_balance_history' or 'account_savings_history'
 */
CREATE OR REPLACE FUNCTION drop_history_key_order_copy(_table TEXT)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
BEGIN
  IF (SELECT p.order_truncated FROM period_rollups_backfill_progress p) THEN
    RAISE EXCEPTION 'btracker: % is truncated part way through its key-order rewrite; its staged rows must be copied back first', _table;
  END IF;
  -- Only when it exists: DROP TRIGGER locks the table against inserts even then.
  IF EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = _table::REGCLASS AND t.tgname = _table || '_key_order_capture') THEN
    EXECUTE format('DROP TRIGGER %I ON %I', _table || '_key_order_capture', _table);
  END IF;
  IF to_regclass(_table || '_key_order_tail') IS NOT NULL OR to_regclass(_table || '_key_order_staging') IS NOT NULL THEN
    EXECUTE format('DROP TABLE IF EXISTS %I, %I', _table || '_key_order_tail', _table || '_key_order_staging');
  END IF;
  UPDATE period_rollups_backfill_progress
  SET order_heap_pages = NULL, order_pages_per_step = NULL, order_staged_pages = 0, order_parts = NULL,
      order_truncated = FALSE, order_copied_parts = 0, order_staged_rows = 0, order_copied_rows = 0,
      order_started_at = NULL;
END
$$;

/**
 * prepare_history_key_order_copy()
 * --------------------------------
 * First chunk of the key-order rewrite of _table (order_history_table_by_key_step):
 *   - <table>_key_order_tail and the capture trigger that fills it
 *     (capture_history_key_order_tail), so every row inserted from this
 *     chunk's commit on is captured. The pages the table has now
 *     (order_heap_pages) are the ones the staging steps read: CREATE TRIGGER
 *     waited for the inserts running, so the rows on any later page are captured;
 *   - <table>_key_order_staging, partitioned by key into about
 *     rollup_backfill_chunk_rows() rows each (at most 1000 partitions), the
 *     bounds taken from a sample of about 10000 pages (TABLESAMPLE SYSTEM);
 *   - the staging step size: about rollup_backfill_chunk_rows() rows of pages.
 *
 * @param _table  'account_balance_history' or 'account_savings_history'
 */
CREATE OR REPLACE FUNCTION prepare_history_key_order_copy(_table TEXT)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
DECLARE
  __staging TEXT := _table || '_key_order_staging';
  __pages BIGINT;
  __percent FLOAT8;
  __sampled BIGINT;
  __rows BIGINT;
  __parts INT;
  __bounds TEXT[];
  __part INT;
  __started TIMESTAMPTZ := clock_timestamp();
BEGIN
  EXECUTE format('CREATE TABLE %I (LIKE %I)', _table || '_key_order_tail', _table);
  EXECUTE format('CREATE TRIGGER %I AFTER INSERT ON %I REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION capture_history_key_order_tail()',
    _table || '_key_order_capture', _table);

  __pages := pg_relation_size(_table) / current_setting('block_size')::BIGINT;
  __percent := LEAST(100, 100.0 * 10000 / GREATEST(__pages, 1));
  -- The same sample twice (REPEATABLE): the trigger's lock keeps inserts out.
  EXECUTE format('SELECT count(*) FROM (SELECT DISTINCT h.account, h.nai, h.balance_seq_no FROM %I h TABLESAMPLE SYSTEM ($1) REPEATABLE (0)) s', _table)
    INTO __sampled USING __percent;
  __rows := round(__sampled * 100 / __percent);
  __parts := LEAST(1000, GREATEST(1, ceil(__rows::NUMERIC / rollup_backfill_chunk_rows())), GREATEST(__sampled, 1));
  EXECUTE format($q$
    SELECT array_agg(format('%%s, %%s, %%s', s.account, s.nai, s.balance_seq_no) ORDER BY s.n)
    FROM (SELECT k.account, k.nai, k.balance_seq_no, row_number() OVER (ORDER BY k.account, k.nai, k.balance_seq_no) AS n
          FROM (SELECT DISTINCT h.account, h.nai, h.balance_seq_no FROM %I h TABLESAMPLE SYSTEM ($1) REPEATABLE (0)) k) s
    WHERE s.n IN (SELECT i * $2 / $3 + 1 FROM generate_series(1, $3 - 1) i)
    $q$, _table)
    INTO __bounds USING __percent, __sampled, __parts;
  __bounds := COALESCE(__bounds, '{}');
  __parts := cardinality(__bounds) + 1;

  EXECUTE format('CREATE TABLE %I (LIKE %I) PARTITION BY RANGE (account, nai, balance_seq_no)', __staging, _table);
  FOR __part IN 0 .. __parts - 1 LOOP
    EXECUTE format('CREATE TABLE %I PARTITION OF %I FOR VALUES FROM (%s) TO (%s) WITH (autovacuum_enabled = false)',
      __staging || '_' || __part, __staging,
      COALESCE(__bounds[__part], 'MINVALUE, MINVALUE, MINVALUE'),
      COALESCE(__bounds[__part + 1], 'MAXVALUE, MAXVALUE, MAXVALUE'));
  END LOOP;

  UPDATE period_rollups_backfill_progress
  SET order_heap_pages = __pages,
      order_pages_per_step = GREATEST(1, CASE WHEN __rows > 0 THEN floor(rollup_backfill_chunk_rows()::NUMERIC * __pages / __rows) ELSE __pages END),
      order_staged_pages = 0, order_parts = __parts, order_truncated = FALSE, order_copied_parts = 0,
      order_staged_rows = 0, order_copied_rows = 0, order_started_at = __started;

  RAISE NOTICE 'btracker: rewriting % in (account, nai, balance_seq_no) order: % pages (%), about % rows, % key ranges, % pages per staging step, prepared in %; transient disk: up to about the table once more until it is truncated',
    _table, __pages, pg_size_pretty(pg_relation_size(_table)), __rows, __parts,
    (SELECT p.order_pages_per_step FROM period_rollups_backfill_progress p), clock_timestamp() - __started;
END
$$;

/**
 * stage_history_key_order_copy()
 * ------------------------------
 * One staging chunk of the key-order rewrite of _table: the rows on its next
 * order_pages_per_step pages (a TID range scan) into the staging partitions of
 * their keys, except those the capture trigger has already put in the tail.
 *
 * @param _table  'account_balance_history' or 'account_savings_history'
 */
CREATE OR REPLACE FUNCTION stage_history_key_order_copy(_table TEXT)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
DECLARE
  __from BIGINT;
  __to BIGINT;
  __pages BIGINT;
  __rows BIGINT;
  __started TIMESTAMPTZ := clock_timestamp();
BEGIN
  SELECT p.order_staged_pages, LEAST(p.order_heap_pages, p.order_staged_pages + p.order_pages_per_step), p.order_heap_pages
  INTO __from, __to, __pages
  FROM period_rollups_backfill_progress p;

  EXECUTE format($q$
    INSERT INTO %1$I
    SELECT h.* FROM %2$I h
    WHERE h.ctid >= $1 AND h.ctid < $2
      AND NOT EXISTS (SELECT 1 FROM %3$I t WHERE t.account = h.account AND t.nai = h.nai AND t.balance_seq_no = h.balance_seq_no)
    $q$, _table || '_key_order_staging', _table, _table || '_key_order_tail')
    USING format('(%s,0)', __from)::TID, format('(%s,0)', __to)::TID;
  GET DIAGNOSTICS __rows = ROW_COUNT;

  UPDATE period_rollups_backfill_progress
  SET order_staged_pages = __to, order_staged_rows = order_staged_rows + __rows;
  RAISE NOTICE 'btracker: staged pages % to % of % (of %) for its key-order rewrite: % rows in %',
    __from, __to - 1, _table, __pages, __rows, clock_timestamp() - __started;
END
$$;

/**
 * truncate_history_key_order_copy()
 * ---------------------------------
 * The chunk of the key-order rewrite of _table after its last staging chunk:
 * every row of the table is now staged or in the tail, so the capture trigger
 * is dropped and the table truncated (the relation, its HAF registration,
 * grants, reloptions, hive_rowid sequence and the views over it stay), and its
 * key index, <table>_key_order_tmp_idx, created empty for the copy-back to
 * extend at its right edge.
 *
 * @param _table  'account_balance_history' or 'account_savings_history'
 */
CREATE OR REPLACE FUNCTION truncate_history_key_order_copy(_table TEXT)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
DECLARE
  __size BIGINT := pg_total_relation_size(_table);
  __tail_rows BIGINT;
  __started TIMESTAMPTZ := clock_timestamp();
BEGIN
  EXECUTE format('DROP TRIGGER %I ON %I', _table || '_key_order_capture', _table);
  EXECUTE format('TRUNCATE %I', _table);
  EXECUTE format('CREATE INDEX %I ON %I (account, nai, balance_seq_no)', _table || '_key_order_tmp_idx', _table);
  UPDATE period_rollups_backfill_progress SET order_truncated = TRUE;
  EXECUTE format('SELECT count(*) FROM %I', _table || '_key_order_tail') INTO __tail_rows;
  RAISE NOTICE 'btracker: truncated % (%) for the copy-back of its % staged rows (%) and % tail rows, in %',
    _table, pg_size_pretty(__size), (SELECT p.order_staged_rows FROM period_rollups_backfill_progress p),
    pg_size_pretty((SELECT sum(pg_total_relation_size(i.inhrelid)) FROM pg_inherits i WHERE i.inhparent = (_table || '_key_order_staging')::REGCLASS)),
    __tail_rows, clock_timestamp() - __started;
END
$$;

/**
 * copy_back_history_key_order_copy()
 * ----------------------------------
 * One copy-back chunk of the key-order rewrite of _table: the next staging
 * partition appended to the table in key order, then dropped. The partitions
 * are appended in key order, so the copied rows are in key order throughout;
 * rows massive batches insert between these chunks lie between the ranges.
 *
 * @param _table  'account_balance_history' or 'account_savings_history'
 */
CREATE OR REPLACE FUNCTION copy_back_history_key_order_copy(_table TEXT)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
DECLARE
  __part INT;
  __parts INT;
  __partition TEXT;
  __rows BIGINT;
  __started TIMESTAMPTZ := clock_timestamp();
BEGIN
  SELECT p.order_copied_parts, p.order_parts INTO __part, __parts FROM period_rollups_backfill_progress p;
  __partition := _table || '_key_order_staging_' || __part;

  EXECUTE format('INSERT INTO %I SELECT * FROM %I ORDER BY account, nai, balance_seq_no', _table, __partition);
  GET DIAGNOSTICS __rows = ROW_COUNT;
  EXECUTE format('DROP TABLE %I', __partition);

  UPDATE period_rollups_backfill_progress
  SET order_copied_parts = __part + 1, order_copied_rows = order_copied_rows + __rows;
  RAISE NOTICE 'btracker: copied key range % of % back into % in key order: % rows in %',
    __part + 1, __parts, _table, __rows, clock_timestamp() - __started;
END
$$;

/**
 * finish_history_key_order_copy()
 * -------------------------------
 * Last chunk of the key-order rewrite of _table: the tail (rows inserted while
 * the table was staged) appended in key order. Fails if fewer or more rows were
 * copied back than were staged.
 *
 * @param _table  'account_balance_history' or 'account_savings_history'
 */
CREATE OR REPLACE FUNCTION finish_history_key_order_copy(_table TEXT)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
DECLARE
  __staged BIGINT;
  __copied BIGINT;
  __copy_started TIMESTAMPTZ;
  __tail_rows BIGINT;
  __started TIMESTAMPTZ := clock_timestamp();
BEGIN
  SELECT p.order_staged_rows, p.order_copied_rows, p.order_started_at INTO __staged, __copied, __copy_started
  FROM period_rollups_backfill_progress p;
  IF __staged <> __copied THEN
    RAISE EXCEPTION 'btracker: the key-order rewrite of % staged % rows but copied % back', _table, __staged, __copied;
  END IF;

  EXECUTE format('INSERT INTO %I SELECT * FROM %I ORDER BY account, nai, balance_seq_no', _table, _table || '_key_order_tail');
  GET DIAGNOSTICS __tail_rows = ROW_COUNT;

  RAISE NOTICE 'btracker: appended % rows inserted while % was staged, in %; ordered % by (account, nai, balance_seq_no) (% rows) in % since the rewrite began',
    __tail_rows, _table, clock_timestamp() - __started, _table, __copied + __tail_rows, clock_timestamp() - __copy_started;
END
$$;

/**
 * order_history_table_by_key_step()
 * ---------------------------------
 * One chunk of the rewrite of _table (account_balance_history or
 * account_savings_history) in (account, nai, balance_seq_no) order, the order
 * balance-history pages read it in. Massive sync inserts it in block order
 * across all accounts, about one heap page per row of a page; in key order a
 * 5000-row history is a few dozen pages.
 *
 * The table is staged by key range and copied back into itself in key order,
 * in chunks of about rollup_backfill_chunk_rows() rows, each committed by the
 * caller (progress in period_rollups_backfill_progress, order_* columns):
 *   1. prepare_history_key_order_copy: the staging partitions by key range and
 *      the capture of rows inserted from then on into a tail;
 *   2. stage_history_key_order_copy, per page range of the table: its rows into
 *      the staging partitions;
 *   3. truncate_history_key_order_copy: the table truncated, its key index
 *      created empty;
 *   4. copy_back_history_key_order_copy, per partition: its rows appended to
 *      the table in key order;
 *   5. finish_history_key_order_copy: the tail appended, then the tail and
 *      staging dropped (drop_history_key_order_copy).
 * The relation stays, and with it its HAF registration, grants, reloptions,
 * hive_rowid sequence and the views over it (other applications' too); its rows
 * keep their hive_rowid. Massive batches may run between the chunks: a row they
 * insert before the truncate is captured into the tail, one after it goes into
 * the table, so each ends up in it once. Between chunks 3 and 5 the table holds
 * only part of its rows: massive sync does not read it (live processing and
 * the API do, after finalize). No chunk reads or sorts more than about
 * rollup_backfill_chunk_rows() rows of the table, except the last, which
 * appends the rows inserted while the table was staged. A chunk that fails
 * rolls back to its start, and the next call redoes it.
 *
 * In a forking context, checked before the first chunk and before the
 * truncate, TRUNCATE and the copy-back would go through HAF's rewind triggers
 * into the shadow table: the table is CLUSTERed in one chunk instead
 * (order_history_table_by_key) and a rewrite part way through is dropped.
 *
 * Both ways the table ends with its key index, <table>_key_order_tmp_idx, which
 * the rollup backfill chunks range over (backfill_period_rollups_chunk) and the
 * one that finishes the table's rollups drops. The copied rows get the xmins of
 * the copy-back chunks, and the table has no visibility map; see
 * request_history_tables_freeze(). TRUNCATE keeps the column statistics.
 * Transient disk: the staged rows, up to about the table once more until the
 * truncate. The staging partitions are LOGGED, as they must survive a crash
 * between chunks: the rewrite writes about twice the table to WAL, where a
 * CLUSTER under wal_level=minimal writes none. Each chunk logs its rows and time.
 *
 * @param _context_name  HAF context name
 * @param _table         'account_balance_history' or 'account_savings_history'
 * @returns TRUE once _table is in key order, FALSE while chunks are left
 */
CREATE OR REPLACE FUNCTION order_history_table_by_key_step(_context_name hive.context_name, _table TEXT)
RETURNS BOOLEAN
LANGUAGE 'plpgsql' VOLATILE
AS
$$
DECLARE
  __progress period_rollups_backfill_progress%ROWTYPE;
BEGIN
  SELECT * INTO __progress FROM period_rollups_backfill_progress;

  IF (__progress.order_heap_pages IS NULL
      OR (NOT __progress.order_truncated AND __progress.order_staged_pages >= __progress.order_heap_pages))
     AND hive.app_is_forking(_context_name) THEN
    PERFORM drop_history_key_order_copy(_table);
    RAISE NOTICE 'btracker: context % is forking: ordering % by CLUSTER in one transaction', _context_name, _table;
    PERFORM order_history_table_by_key(_table);
    RETURN TRUE;
  END IF;

  IF __progress.order_heap_pages IS NULL THEN
    PERFORM prepare_history_key_order_copy(_table);
  ELSIF __progress.order_staged_pages < __progress.order_heap_pages THEN
    PERFORM stage_history_key_order_copy(_table);
  ELSIF NOT __progress.order_truncated THEN
    PERFORM truncate_history_key_order_copy(_table);
  ELSIF __progress.order_copied_parts < __progress.order_parts THEN
    PERFORM copy_back_history_key_order_copy(_table);
  ELSE
    PERFORM finish_history_key_order_copy(_table);
    UPDATE period_rollups_backfill_progress SET order_truncated = FALSE;
    PERFORM drop_history_key_order_copy(_table);
    RETURN TRUE;
  END IF;
  RETURN FALSE;
END
$$;

/**
 * history_key_order_enabled()
 * ---------------------------
 * Whether finalize rewrites the history in key order: the boolean setting
 * custom.btracker_order_history_by_key, ON when unset or empty. It has to be
 * visible in the block processor's session days after install, so operators set
 * it persistently (ALTER DATABASE ... SET or ALTER ROLE ... SET), not per psql
 * call. A value that is not a boolean raises rather than guessing.
 */
CREATE OR REPLACE FUNCTION history_key_order_enabled()
RETURNS BOOLEAN
LANGUAGE 'plpgsql' STABLE
AS
$$
DECLARE
  __value TEXT := NULLIF(btrim(current_setting('custom.btracker_order_history_by_key', true)), '');
BEGIN
  IF __value IS NULL THEN
    RETURN TRUE;
  END IF;
  RETURN __value::BOOLEAN;
EXCEPTION WHEN invalid_text_representation THEN
  RAISE EXCEPTION 'btracker: custom.btracker_order_history_by_key is %, expected on or off', quote_literal(__value);
END
$$;

/**
 * rollup_backfill_chunk_rows()
 * ----------------------------
 * How many history rows one chunk of the rollup backfill, and one staging or
 * copy-back chunk of the key-order rewrite (order_history_table_by_key_step), aims
 * at: the integer setting custom.btracker_rollup_backfill_chunk_rows, 10000000
 * when unset or empty (on mainnet, ~50 balance chunks of each). A rollup chunk
 * ends at an account boundary, so it holds at least this many rows unless it
 * is the last one; the rewrite's chunks are sized from a sample. Set persistently,
 * as custom.btracker_order_history_by_key. A value that is not a positive
 * integer raises.
 */
CREATE OR REPLACE FUNCTION rollup_backfill_chunk_rows()
RETURNS INT
LANGUAGE 'plpgsql' STABLE
AS
$$
DECLARE
  __value TEXT := NULLIF(btrim(current_setting('custom.btracker_rollup_backfill_chunk_rows', true)), '');
  __rows INT;
BEGIN
  IF __value IS NULL THEN
    RETURN 10000000;
  END IF;
  BEGIN
    __rows := __value::INT;
  EXCEPTION WHEN invalid_text_representation OR numeric_value_out_of_range THEN
    __rows := NULL;
  END;
  IF __rows IS NULL OR __rows < 1 THEN
    RAISE EXCEPTION 'btracker: custom.btracker_rollup_backfill_chunk_rows is %, expected a positive integer', quote_literal(__value);
  END IF;
  RETURN __rows;
END
$$;

/**
 * extend_rollup_backfill_day_map()
 * --------------------------------
 * Extend the day map in period_rollups_backfill_progress over the blocks added
 * since it was last extended (all blocks the first time). A block's day is
 * days[width_bucket(block, day_first_blocks)]: block timestamps increase with
 * the block number (a block must be newer than its predecessor), so each day is
 * a contiguous block range, and new blocks either continue the last mapped day
 * or open later ones. The rollup chunks group history rows by it instead of
 * joining blocks_view, which a chunk of a few accounts would read whole.
 */
CREATE OR REPLACE FUNCTION extend_rollup_backfill_day_map()
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
DECLARE
  __through INT := (SELECT p.days_through_block FROM period_rollups_backfill_progress p);
BEGIN
  -- Dynamic for a plan of the actual block: after the first call it reads a
  -- few batches' blocks.
  EXECUTE $q$
    WITH new_days AS (
      SELECT date_trunc('day', bv.created_at) AS day, min(bv.num) AS first_block, max(bv.num) AS last_block
      FROM blocks_view bv
      WHERE bv.num > $1
      GROUP BY date_trunc('day', bv.created_at)
    )
    UPDATE period_rollups_backfill_progress p
    SET day_first_blocks = p.day_first_blocks || ARRAY(
          SELECT n.first_block FROM new_days n
          WHERE n.day > COALESCE(p.days[cardinality(p.days)], '-infinity') ORDER BY n.first_block),
        days = p.days || ARRAY(
          SELECT n.day FROM new_days n
          WHERE n.day > COALESCE(p.days[cardinality(p.days)], '-infinity') ORDER BY n.first_block),
        days_through_block = COALESCE((SELECT max(n.last_block) FROM new_days n), p.days_through_block)
  $q$ USING __through;
END
$$;

/**
 * backfill_period_rollups_chunk()
 * -------------------------------
 * One chunk of the by-day/by-month rollup backfill of kind _kind ('balance':
 * account_balance_history into balance_history_by_day/_by_month, 'saving':
 * account_savings_history into saving_history_by_day/_by_month): the accounts
 * after the last one done (period_rollups_backfilled_through) up to the one at
 * rollup_backfill_chunk_rows() history rows on, whole, or every remaining
 * account. Their day rows are aggregated from their whole history and their
 * month rows from those day rows, by the one-shot backfill's formulas:
 * end-of-period balance = row with the highest balance_seq_no (which
 * disambiguates multiple balance changes from a single operation, e.g. a
 * self-transfer) in the period, min/max over the period; a month's closing
 * balance is its last day's, its min/max the min/max over its days. From this
 * chunk's commit on, block processing maintains these accounts' rollups per
 * batch, as it does every account's once the backfill is done, so batches run
 * between chunks leave them exact; the other accounts' rows are read by a later
 * chunk.
 *
 * The account ranges are found through the key-order index
 * (order_history_table_by_key_step), in which each range is a contiguous run of heap
 * pages. The chunk that finishes the kind drops the index. Without it
 * (custom.btracker_order_history_by_key off) the kind is done in one chunk that
 * reads the whole table: on mainnet the balance chunk then takes about as long
 * as the one-shot backfill did.
 *
 * @param _kind  'balance' or 'saving'
 * @returns TRUE when it did the kind's last accounts
 */
CREATE OR REPLACE FUNCTION backfill_period_rollups_chunk(_kind TEXT)
RETURNS BOOLEAN
LANGUAGE 'plpgsql' VOLATILE
AS
$$
DECLARE
  __history TEXT := CASE _kind WHEN 'balance' THEN 'account_balance_history' WHEN 'saving' THEN 'account_savings_history' END;
  __index TEXT := __history || '_key_order_tmp_idx';
  __after INT := period_rollups_backfilled_through(_kind);
  __through INT;
  __day_first_blocks INT[];
  __days TIMESTAMP[];
  __day_rows BIGINT;
  __month_rows BIGINT;
  __started TIMESTAMPTZ := clock_timestamp();
BEGIN
  PERFORM extend_rollup_backfill_day_map();
  SELECT p.day_first_blocks, p.days INTO __day_first_blocks, __days FROM period_rollups_backfill_progress p;

  IF to_regclass(__index) IS NOT NULL THEN
    EXECUTE format('SELECT h.account FROM %I h WHERE h.account > $1 ORDER BY h.account OFFSET $2 LIMIT 1', __history)
      INTO __through USING __after, rollup_backfill_chunk_rows();
  END IF;
  __through := COALESCE(__through, 2147483647);

  -- Dynamic for a plan of the actual account range.
  EXECUTE format($q$
    WITH by_day AS (
      INSERT INTO %2$I
        (account, nai, source_op, updated_at, balance, min_balance, max_balance)
      SELECT
        h.account,
        h.nai,
        (array_agg(h.source_op ORDER BY h.balance_seq_no DESC))[1] AS source_op,
        h.day                                                      AS updated_at,
        (array_agg(h.balance ORDER BY h.balance_seq_no DESC))[1]   AS balance,
        MIN(h.balance)                                             AS min_balance,
        MAX(h.balance)                                             AS max_balance
      FROM (
        SELECT r.account, r.nai, r.source_op, r.balance, r.balance_seq_no,
               $4[width_bucket(hafd.operation_id_to_block_num(r.source_op), $3)] AS day
        FROM %1$I r
        WHERE r.account > $1 AND r.account <= $2
      ) h
      GROUP BY h.account, h.nai, h.day
      ORDER BY h.account, h.nai, h.day
      RETURNING account, nai, source_op, updated_at, balance, min_balance, max_balance
    ),
    by_month AS (
      INSERT INTO %3$I
        (account, nai, source_op, updated_at, balance, min_balance, max_balance)
      SELECT
        d.account,
        d.nai,
        (array_agg(d.source_op ORDER BY d.updated_at DESC))[1] AS source_op,
        date_trunc('month', d.updated_at)                      AS updated_at,
        (array_agg(d.balance ORDER BY d.updated_at DESC))[1]   AS balance,
        MIN(d.min_balance)                                     AS min_balance,
        MAX(d.max_balance)                                     AS max_balance
      FROM by_day d
      GROUP BY d.account, d.nai, date_trunc('month', d.updated_at)
      ORDER BY d.account, d.nai, date_trunc('month', d.updated_at)
      RETURNING 1
    )
    SELECT (SELECT count(*) FROM by_day), (SELECT count(*) FROM by_month)
    $q$, __history, _kind || '_history_by_day', _kind || '_history_by_month')
  INTO __day_rows, __month_rows
  USING __after, __through, __day_first_blocks, __days;

  IF __through = 2147483647 AND to_regclass(__index) IS NOT NULL THEN
    EXECUTE format('DROP INDEX %I', __index);
  END IF;
  EXECUTE format('UPDATE period_rollups_backfill_progress SET %I = $1', _kind || '_through') USING __through;

  RAISE NOTICE 'btracker: backfilled the % rollups of accounts % to %: % day rows, % month rows in %',
    _kind, __after + 1, __through, __day_rows, __month_rows, clock_timestamp() - __started;
  RETURN __through = 2147483647;
END
$$;

/**
 * finalize_massive_sync_before_forking_step()
 * -------------------------------------------
 * The part of massive-sync finalization that bulk-writes registered tables, and
 * therefore MUST run before the context is switched to forking, one chunk per
 * call. The caller commits between calls and calls again while it returns TRUE.
 * The chunks, in order:
 *   1. Rewrite account_balance_history in key order, one chunk per call
 *      (order_history_table_by_key_step, unless history_key_order_enabled()
 *      says off before the table is truncated)
 *   2. The same for account_savings_history
 *   3. Backfill the by-day/by-month balance rollups that are deferred during
 *      massive sync (~70M rows on mainnet), one account range per call
 *      (backfill_period_rollups_chunk)
 *   4. The same for the savings rollups
 *   5. Request the history tables' freeze vacuum and insert the
 *      period_rollups_backfilled row
 * The freeze is requested last, once the chunks have dropped the key-order
 * indexes: the DROP INDEX would wait for a running VACUUM of the table.
 *
 * Progress is kept in period_rollups_backfill_progress, which a chunk updates in
 * its transaction: a chunk that fails rolls back to its start, and the next call
 * (in this process or another) redoes it. Between chunks the rollups stay exact
 * under massive batches: those maintain the rollups of the accounts already
 * backfilled (period_rollups_backfilled_through), and a later chunk reads the
 * rest's whole history, batches' rows included. The final rollups are those of
 * the one-shot backfill. period_rollups_maintained() turns TRUE with the last
 * chunk's commit.
 *
 * Chunk duration on mainnet: a rollup chunk and a key-order rewrite chunk each
 * hold about rollup_backfill_chunk_rows() history rows; the last chunk of a
 * table's rewrite appends the rows inserted while it was staged. In a forking
 * context the table is CLUSTERed in one chunk instead, which for
 * account_balance_history (~490M rows) took 1h46m. With the
 * key-order rewrite off each kind's rollups are one chunk instead, the balance
 * one about as long as the whole one-shot backfill. Every chunk logs its time.
 *
 * WHY BEFORE FORKING: once a context is forking and attached, HAF's rewind
 * triggers copy every inserted row into the table's shadow table. Backfilling
 * afterwards pushed all ~70M rollup rows through hafd.shadow_*_balance_history_by_day.
 * They are deleted again one block later, but a shadow table's file never shrinks
 * and HAF's per-block cleanup sequentially scans the whole file, so that one
 * backfill left a 6.7 GB file of empty pages costing 0.4-1.1 s on EVERY later
 * block (haf#346). The rows are history up to the last massive-sync block, which
 * is irreversible, so they never need an undo record.
 *
 * An application that EMBEDS the balance tracker and switches the contexts to
 * forking itself (haf_block_explorer does) must finish the steps BEFORE doing so;
 * it may run them in MASSIVE_PROCESSING iterations, each in a transaction of its
 * own, between its batches. A batch reads the progress when it starts, so a chunk
 * must not commit while a batch of the context runs in another transaction.
 * Every chunk holds an EXCLUSIVE lock on period_rollups_backfilled to commit:
 * begin_parallel_range leaves a range of that transaction to the serial path,
 * which sees the chunk's progress, instead of processor groups, which would
 * not; a concurrent call waits for it and then does the next chunk.
 *
 * A no-op returning FALSE once the backfill is done (period_rollups_maintained:
 * the marker, or the app indexes of a finalized install).
 *
 * @param _context_name  HAF context name (typically schema name)
 * @returns TRUE while chunks are left, FALSE once the last one has run
 */
CREATE OR REPLACE FUNCTION finalize_massive_sync_before_forking_step(_context_name hive.context_name)
RETURNS BOOLEAN
LANGUAGE 'plpgsql' VOLATILE
SECURITY DEFINER
AS
$$
DECLARE
  __phase TEXT;
  __table TEXT;
BEGIN
  IF period_rollups_maintained() THEN
    RETURN FALSE;
  END IF;
  LOCK TABLE period_rollups_backfilled IN EXCLUSIVE MODE;
  IF period_rollups_maintained() THEN
    RETURN FALSE;
  END IF;

  IF hive.app_is_forking(_context_name) AND hive.app_context_is_attached(_context_name) THEN
    RAISE WARNING 'btracker: context % is already forking: the rollup backfill will be copied row by row into the shadow tables and bloat them (haf#346). Finish finalize_massive_sync_before_forking_step() before hive.app_context_set_forking().', _context_name;
  END IF;

  SELECT p.phase INTO __phase FROM period_rollups_backfill_progress p;
  IF NOT FOUND THEN
    RAISE NOTICE 'btracker: history tables to order by key: account_balance_history %, account_savings_history %',
      pg_size_pretty(pg_total_relation_size('account_balance_history')),
      pg_size_pretty(pg_total_relation_size('account_savings_history'));
    __phase := 'order_balance_history';
    INSERT INTO period_rollups_backfill_progress (phase) VALUES (__phase);
  END IF;

  CASE __phase
    WHEN 'order_balance_history', 'order_savings_history' THEN
      __table := CASE __phase WHEN 'order_balance_history' THEN 'account_balance_history' ELSE 'account_savings_history' END;
      -- Once the table is truncated the rewrite must finish: its rows are staged.
      IF NOT history_key_order_enabled() AND NOT (SELECT p.order_truncated FROM period_rollups_backfill_progress p) THEN
        PERFORM drop_history_key_order_copy(__table);
        RAISE NOTICE 'btracker: custom.btracker_order_history_by_key is off; skipped ordering % by key', __table;
        __phase := CASE __phase WHEN 'order_balance_history' THEN 'order_savings_history' ELSE 'balance_rollups' END;
      ELSIF order_history_table_by_key_step(_context_name, __table) THEN
        __phase := CASE __phase WHEN 'order_balance_history' THEN 'order_savings_history' ELSE 'balance_rollups' END;
      END IF;
    WHEN 'balance_rollups' THEN
      IF backfill_period_rollups_chunk('balance') THEN
        __phase := 'saving_rollups';
      END IF;
    WHEN 'saving_rollups' THEN
      IF backfill_period_rollups_chunk('saving') THEN
        __phase := 'freeze';
      END IF;
    WHEN 'freeze' THEN
      PERFORM request_history_tables_freeze(_context_name);
      -- See retry_history_tables_freeze().
      IF haf_has_vacuum_request_kind() THEN
        CREATE TABLE IF NOT EXISTS history_freeze_pending (rewrite_xid XID NOT NULL);
        DELETE FROM history_freeze_pending;
        INSERT INTO history_freeze_pending VALUES (pg_current_xact_id()::XID);
      END IF;
      DELETE FROM period_rollups_backfill_progress;
      INSERT INTO period_rollups_backfilled DEFAULT VALUES;
      RAISE NOTICE 'btracker: by-day/by-month rollups backfilled';
      RETURN FALSE;
  END CASE;

  UPDATE period_rollups_backfill_progress SET phase = __phase;
  RETURN TRUE;
END
$$;

/**
 * finalize_massive_sync_before_forking()
 * --------------------------------------
 * All of finalize_massive_sync_before_forking_step() in the caller's
 * transaction: calls it until it returns FALSE. A failure rolls back every
 * chunk the transaction ran; chunks committed before by separate calls of the
 * step are kept, and this does the rest.
 *
 * finalize_massive_sync() calls this itself, so a standalone balance tracker needs
 * nothing else. An application that EMBEDS the balance tracker and switches the
 * contexts to forking itself must call this, or finish the step, BEFORE doing
 * so. It may call it earlier, in a MASSIVE_PROCESSING iteration, in a
 * transaction of its own: from the commit on, massive batches maintain the
 * rollups incrementally (period_rollups_maintained), so they stay current until
 * LIVE. Processor groups (db/parallel_sync.sql) that applied a batch before it,
 * in the same transaction, committed theirs, and the backfill reads it; a batch
 * begun after it in that transaction is processed serially (see the step's
 * lock).
 *
 * Idempotent: a no-op once the backfill has committed or in the transaction that
 * ran it (period_rollups_backfilled, inserted with the last chunk and rolled back
 * with it if that transaction fails), and once finalized (isIndexesCreated).
 *
 * @param _context_name  HAF context name (typically schema name)
 */
CREATE OR REPLACE FUNCTION finalize_massive_sync_before_forking(_context_name hive.context_name)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
SECURITY DEFINER
AS
$$
BEGIN
  WHILE finalize_massive_sync_before_forking_step(_context_name) LOOP
  END LOOP;
END
$$;

/**
 * finalize_massive_sync_restore_indexes()
 * ---------------------------------------
 * Restore the app indexes HAF dropped for massive sync
 * (hive.app_restore_indexes), after finalize_massive_sync_before_forking(),
 * which it calls first: once the indexes exist that step is a no-op, so the
 * backfill and key-order rewrite must have happened before. HAF builds every
 * registered index, ANALYZEs their tables and requests their freeze vacuum.
 *
 * finalize_massive_sync() calls this itself, after switching the context to
 * forking. An application that EMBEDS the balance tracker may call it earlier,
 * in a MASSIVE_PROCESSING iteration, in a transaction of its own (the builds
 * hold SHARE locks, for which begin_parallel_range sends that transaction's
 * range to the serial path). The remaining massive batches then write indexed
 * tables, and the context stays non-forking until finalize_massive_sync().
 *
 * Idempotent: a no-op once the indexes exist (isIndexesCreated).
 *
 * @param _context_name  HAF context name (typically schema name)
 */
CREATE OR REPLACE FUNCTION finalize_massive_sync_restore_indexes(_context_name hive.context_name)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
SECURITY DEFINER
AS
$$
BEGIN
  PERFORM finalize_massive_sync_before_forking(_context_name);
  IF isIndexesCreated() THEN
    RETURN;
  END IF;

  PERFORM hive.app_restore_indexes(_context_name);
  RAISE NOTICE 'btracker: app indexes restored';
END
$$;

/**
 * finalize_massive_sync()
 * -----------------------
 * Transition from massive sync to LIVE-ready state.
 * Reverses the optimizations applied during setup:
 *   1. Rewrite the balance and savings history in key order, request their
 *      freeze vacuum and backfill the deferred rollups
 *      (finalize_massive_sync_before_forking, see there for why it comes first)
 *   2. Enable fork tracking (creates hive_rowid indexes + rewind triggers)
 *   3. Restore app indexes (finalize_massive_sync_restore_indexes)
 *
 * Each step is skipped when it has already been done, so an embedding
 * application may have run step 1, or steps 1 and 3, in earlier massive
 * iterations, each committed on its own, or switched the context to forking
 * itself; this then does what is left, in the order above.
 *
 * Called from btracker_process_blocks() on every LIVE block and from the CI
 * startup script after a bounded replay completes: a no-op once the indexes
 * exist and the context is forking.
 *
 * @param _context_name  HAF context name (typically schema name)
 */
CREATE OR REPLACE FUNCTION finalize_massive_sync(_context_name hive.context_name)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
SECURITY DEFINER
AS
$$
BEGIN
  IF isIndexesCreated() AND hive.app_is_forking(_context_name) THEN
    RETURN;  -- Already finalized
  END IF;

  PERFORM finalize_massive_sync_before_forking(_context_name);

  IF NOT hive.app_is_forking(_context_name) THEN
    PERFORM hive.app_context_set_forking(_context_name);
  END IF;
  PERFORM finalize_massive_sync_restore_indexes(_context_name);
  RAISE NOTICE 'btracker: massive sync finalized (rollups backfilled + forking + indexes restored)';
END
$$;

/*
 * The four finalize functions and retry_history_tables_freeze() run as
 * btracker_owner (SECURITY DEFINER) and use unqualified names, so they must not resolve them through the caller's
 * search_path: a caller could put a schema of its own first and shadow
 * isIndexesCreated() or a table with its own code. Pin it to the schema they are
 * installed in, named at install time as isIndexesCreated() names it, which also
 * holds for a standalone install and for haf_block_explorer's hafbe_bal. pg_temp
 * last, or it would be searched first for relations. Functions they call inherit
 * the pinned path. EXECUTE is revoked from PUBLIC by scripts/install_app.sh.
 * After CREATE OR REPLACE above, which drops a function's SET clauses.
 */
DO $$
DECLARE
  __schema_name TEXT;
  __search_path TEXT;
BEGIN
  SHOW SEARCH_PATH INTO __schema_name;
  __search_path := format('%I, hive, hafd, btracker_backend, pg_catalog, pg_temp', __schema_name);

  EXECUTE format('ALTER FUNCTION %I.finalize_massive_sync_before_forking_step(hive.context_name) SET search_path = %s', __schema_name, __search_path);
  EXECUTE format('ALTER FUNCTION %I.finalize_massive_sync_before_forking(hive.context_name) SET search_path = %s', __schema_name, __search_path);
  EXECUTE format('ALTER FUNCTION %I.finalize_massive_sync_restore_indexes(hive.context_name) SET search_path = %s', __schema_name, __search_path);
  EXECUTE format('ALTER FUNCTION %I.finalize_massive_sync(hive.context_name) SET search_path = %s', __schema_name, __search_path);
  EXECUTE format('ALTER FUNCTION %I.retry_history_tables_freeze(hive.context_name) SET search_path = %s', __schema_name, __search_path);
END
$$;

-- ============================================================================
-- BLOCK PROCESSING FUNCTIONS
-- ============================================================================
-- These functions handle block processing dispatch and execution.
-- Called by the main loop for each block range to sync.

/**
 * analyze_unless_recent()
 * -----------------------
 * ANALYZE a table unless it was analyzed (manually or by autovacuum) within
 * _min_interval. Unlike VACUUM, ANALYZE may run inside the caller's
 * transaction.
 *
 * @param _table         Table to analyze
 * @param _min_interval  Minimum time between two analyzes
 */
CREATE OR REPLACE FUNCTION analyze_unless_recent(_table REGCLASS, _min_interval INTERVAL)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
BEGIN
  IF EXISTS (
    SELECT 1 FROM pg_stat_user_tables
    WHERE relid = _table
      AND GREATEST(last_analyze, last_autoanalyze) > now() - _min_interval
  ) THEN
    RETURN;
  END IF;

  EXECUTE format('ANALYZE %s', _table);
END
$$;

/**
 * btracker_process_blocks()
 * -------------------------
 * Main dispatch function for block processing.
 * Routes to either massive or single processing based on current HAF stage.
 *
 * Behavior by stage:
 * - MASSIVE_PROCESSING: Calls btracker_massive_processing() for batch sync.
 *   ANALYZEs the history tables only during the initial sync (before
 *   finalize_massive_sync); HAF also uses this stage for catch-ups of more
 *   than 101 blocks after the app is already finalized.
 * - LIVE: Finalizes massive sync (once), then calls btracker_single_processing()
 *   and retry_history_tables_freeze().
 *   Before the first finalize, and while HAF's own massive sync is still
 *   running, processes massively instead (is_massive_sync_pending).
 * - A range the processor groups of the concurrent massive sync applied in this
 *   transaction (db/parallel_sync.sql) is not processed again; only the
 *   ANALYZE above runs. applied_by_processor_groups raises when groups applied
 *   part of an uncommitted batch, which this would apply a second time.
 *
 * @param _context_name  HAF context name (typically schema name)
 * @param _block_range   Range of blocks to process (first_block, last_block)
 * @param _logs          Enable progress logging (default: true)
 */
CREATE OR REPLACE FUNCTION btracker_process_blocks(
    _context_name hive.context_name,
    _block_range hive.blocks_range,
    _logs BOOLEAN = true
)
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$

DECLARE
  __applied_by_groups BOOLEAN := applied_by_processor_groups(_context_name, _block_range);
BEGIN
  IF is_massive_sync_pending(_context_name) THEN
    IF NOT __applied_by_groups THEN
      CALL btracker_massive_processing(_block_range.first_block, _block_range.last_block, _logs);
    END IF;
    -- Planner statistics for the unindexed, insert-only sync tables. Not a
    -- HAF vacuum request: HAF runs those as VACUUM FULL ANALYZE, a rewrite
    -- under ACCESS EXCLUSIVE that reclaims nothing here, stalls every reader
    -- and writer (#64) and leaves no visibility map. Initial sync only: HAF
    -- re-enters MASSIVE_PROCESSING for any catch-up of more than 101 blocks,
    -- and after finalize the tables' autovacuum reloptions keep the statistics
    -- current. isIndexesCreated() is false until the app indexes are restored
    -- (finalize_massive_sync, or earlier finalize_massive_sync_restore_indexes,
    -- whose hive.app_restore_indexes ANALYZEs both tables).
    IF NOT isIndexesCreated() THEN
      PERFORM analyze_unless_recent('account_balance_history', interval '10 minutes');
      PERFORM analyze_unless_recent('account_vesting_history', interval '10 minutes');
    END IF;
    RETURN;
  END IF;

  PERFORM finalize_massive_sync(_context_name);
  CALL btracker_single_processing(_block_range.first_block, _logs);
  PERFORM retry_history_tables_freeze(_context_name);
END
$$;

/**
 * btracker_massive_processing()
 * -----------------------------
 * Process a range of blocks during initial sync (MASSIVE_PROCESSING stage).
 * Optimized for throughput with synchronous_commit OFF.
 *
 * Special handling for HF23 (block 41818752):
 * The hardfork_hive_operation at HF23 lacks balance/rewards/savings info
 * for affected accounts. We split processing around HF23 and manually
 * process affected accounts via process_hf_23().
 *
 * Processing order per range:
 * 1. Balances (liquid)
 * 2. RC Delegations (needs the batch's VESTS changes from 1, and withdrawals
 *    and delegations as they were before the batch)
 * 3. Withdrawals (power-down)
 * 4. Savings
 * 5. Rewards
 * 6. Delegations
 * 7. Recurrent transfers
 * 8. Transfer statistics
 * 9. Conversions
 * 10. Market orders
 * 11. Escrows
 * 12. Proposal payments
 *
 * @param _from  First block number to process
 * @param _to    Last block number to process
 * @param _logs  Enable progress logging
 */
CREATE OR REPLACE PROCEDURE btracker_massive_processing(
    IN _from INT,
    IN _to INT,
    IN _logs BOOLEAN
)
LANGUAGE 'plpgsql'
AS
$$
DECLARE
  __start_ts timestamptz;
  __end_ts   timestamptz;
  __stage_ts timestamptz;
  __hardfork_23_block INT := (SELECT block_num FROM hafd.applied_hardforks WHERE hardfork_num = 23);
BEGIN
  PERFORM set_config('synchronous_commit', 'OFF', false);

  -- Pre-fetch all operations for this batch into a temp table.
  -- The 11 process_* functions read from _btracker_ops_batch instead of
  -- scanning operations_view independently (eliminates 10+ redundant scans).
  __stage_ts := clock_timestamp();
  PERFORM btracker_prefetch_operations(_from, _to);
  RAISE NOTICE 'btracker stage prefetch: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3);

  IF _logs THEN
    RAISE NOTICE 'Btracker is attempting to process a block range: <%, %>', _from, _to;
    __start_ts := clock_timestamp();
  END IF;

  -- TODO: remove this hack after the hardfork_hive_operation is fixed

  -- harfork_hive_operation lacks informations about rewards, savings and balances
  -- to use rewards, savings and balances processed in query rather by insterting every operation to table
  -- hf_23 accounts needs to be processed manually

  -- Check if the block number hf_23 is within the range
  IF __hardfork_23_block BETWEEN _from AND _to THEN
    -- Enter a loop iterating from _from to hf_23
    PERFORM process_block_range_balances(_from, __hardfork_23_block);
    PERFORM process_block_range_rc_delegations(_from, __hardfork_23_block);
    PERFORM process_block_range_withdrawals(_from, __hardfork_23_block);
    PERFORM process_block_range_savings(_from, __hardfork_23_block);
    PERFORM process_block_range_rewards(_from, __hardfork_23_block);
    PERFORM process_block_range_delegations(_from, __hardfork_23_block);
    PERFORM process_block_range_recurrent_transfers(_from, __hardfork_23_block);
    PERFORM process_transfer_stats(_from, __hardfork_23_block);
    PERFORM process_vesting_stats(_from, __hardfork_23_block);
    PERFORM process_account_vesting_stats(_from, __hardfork_23_block);
    PERFORM process_block_range_converts(_from,        __hardfork_23_block);
    PERFORM process_block_range_orders(_from,        __hardfork_23_block);
    PERFORM process_block_range_escrows(_from,        __hardfork_23_block);
    PERFORM process_block_range_proposal_payments(_from, __hardfork_23_block);

    -- Manually process hardfork_hive_operation for balance, rewards, savings
    PERFORM btracker_backend.process_hf_23(__hardfork_23_block);
    RAISE NOTICE 'Btracker processed hardfork 23 successfully';

    IF __hardfork_23_block != _to THEN
      -- Continue the loop from hf_23 to _to
      PERFORM process_block_range_balances(__hardfork_23_block + 1, _to);
      PERFORM process_block_range_rc_delegations(__hardfork_23_block + 1, _to);
      PERFORM process_block_range_withdrawals(__hardfork_23_block + 1, _to);
      PERFORM process_block_range_savings(__hardfork_23_block + 1, _to);
      PERFORM process_block_range_rewards(__hardfork_23_block + 1, _to);
      PERFORM process_block_range_delegations(__hardfork_23_block + 1, _to);
      PERFORM process_block_range_recurrent_transfers(__hardfork_23_block + 1, _to);
      PERFORM process_transfer_stats(__hardfork_23_block + 1, _to);
      PERFORM process_vesting_stats(__hardfork_23_block + 1, _to);
      PERFORM process_account_vesting_stats(__hardfork_23_block + 1, _to);
      PERFORM process_block_range_converts(__hardfork_23_block+1, _to);
      PERFORM process_block_range_orders(__hardfork_23_block+1, _to);
      PERFORM process_block_range_escrows(__hardfork_23_block+1, _to);
      PERFORM process_block_range_proposal_payments(__hardfork_23_block + 1, _to);
    END IF;

  ELSE
    -- If 41818752 is not in range, process the full range normally.
    -- Per-stage timing NOTICEs make every sync its own profiler (the
    -- rc1 timing investigation needed exactly this breakdown and had to
    -- reconstruct it from pg_stat_statements, which had evicted half of it).
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_balances(_from, _to);
    RAISE NOTICE 'btracker stage balances: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_rc_delegations(_from, _to);
    RAISE NOTICE 'btracker stage rc_delegations: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_withdrawals(_from, _to);
    RAISE NOTICE 'btracker stage withdrawals: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_savings(_from, _to);
    RAISE NOTICE 'btracker stage savings: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_rewards(_from, _to);
    RAISE NOTICE 'btracker stage rewards: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_delegations(_from, _to);
    RAISE NOTICE 'btracker stage delegations: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_recurrent_transfers(_from, _to);
    RAISE NOTICE 'btracker stage recurrent_transfers: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_transfer_stats(_from, _to);
    RAISE NOTICE 'btracker stage transfer_stats: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_vesting_stats(_from, _to);
    RAISE NOTICE 'btracker stage vesting_stats: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_account_vesting_stats(_from, _to);
    RAISE NOTICE 'btracker stage account_vesting_stats: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_converts(_from, _to);
    RAISE NOTICE 'btracker stage converts: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_orders(_from, _to);
    RAISE NOTICE 'btracker stage orders: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_escrows(_from, _to);
    RAISE NOTICE 'btracker stage escrows: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3); 
    __stage_ts := clock_timestamp();
    PERFORM process_block_range_proposal_payments(_from, _to);
    RAISE NOTICE 'btracker stage proposal_payments: % s', round(EXTRACT(epoch FROM clock_timestamp() - __stage_ts)::numeric, 3);
  END IF;

  IF _logs THEN
    __end_ts := clock_timestamp();
    RAISE NOTICE 'Btracker processed block range: <%, %> successfully in % s
    ', _from, _to, (extract(epoch FROM __end_ts - __start_ts));
  END IF;

  PERFORM btracker_detach_haf_stage();
END
$$;

/**
 * btracker_single_processing()
 * ----------------------------
 * Process a single block during LIVE sync stage.
 * Uses synchronous_commit ON for data safety.
 *
 * Called for each new block after initial sync is complete.
 * Processes all operation types for the given block.
 *
 * Runs the block's statements with generic plans (plan_cache_mode, restored
 * before returning). In the default auto mode the plan cache kept planning most
 * process_* statements again on every block: a custom plan folds the plpgsql
 * variables (block range, op type ids, branch flags such as __scan_batch in
 * prefetch_account_clears) into constants and so always looks cheaper than the
 * generic one, which it never switches to. Planning was the bulk of each
 * function's time outside its statements (#131). A generic plan suits a
 * single-block batch: the range filters only read the batch temp tables, and
 * the permanent tables are reached by key.
 *
 * @param _block  Block number to process
 * @param _logs   Enable progress logging
 */
CREATE OR REPLACE PROCEDURE btracker_single_processing(
    IN _block INT,
    IN _logs BOOLEAN
)
LANGUAGE 'plpgsql'
AS
$$
DECLARE
  __start_ts timestamptz;
  __end_ts   timestamptz;
  __plan_cache_mode TEXT := current_setting('plan_cache_mode');
BEGIN
  PERFORM set_config('synchronous_commit', 'ON', false);
  PERFORM set_config('plan_cache_mode', 'force_generic_plan', true);

  -- Pre-fetch operations for this single block
  PERFORM btracker_prefetch_operations(_block, _block);

  IF _logs THEN
    RAISE DEBUG 'Btracker processing block: %...', _block;
    __start_ts := clock_timestamp();
  END IF;

  PERFORM process_block_range_balances(_block, _block);
  PERFORM process_block_range_rc_delegations(_block, _block);
  PERFORM process_block_range_withdrawals(_block, _block);
  PERFORM process_block_range_savings(_block, _block);
  PERFORM process_block_range_rewards(_block, _block);
  PERFORM process_block_range_delegations(_block, _block);
  PERFORM process_block_range_recurrent_transfers(_block, _block);
  PERFORM process_transfer_stats(_block, _block);
  PERFORM process_vesting_stats(_block, _block);
  PERFORM process_account_vesting_stats(_block, _block);
  PERFORM process_block_range_converts(_block, _block);
  PERFORM process_block_range_orders(_block, _block);
  PERFORM process_block_range_escrows(_block, _block);
  PERFORM process_block_range_proposal_payments(_block, _block);

  PERFORM set_config('plan_cache_mode', __plan_cache_mode, true);

  IF _logs THEN
    __end_ts := clock_timestamp();
    RAISE DEBUG 'Btracker processed block % successfully in % s
    ', _block, (extract(epoch FROM __end_ts - __start_ts));
  END IF;
END
$$;

/**
 * raise_exception()
 * -----------------
 * Utility function to raise a custom exception.
 * Used by backend functions for input validation errors.
 *
 * @param TEXT  Error message to raise
 */
CREATE OR REPLACE FUNCTION raise_exception(TEXT)
RETURNS TEXT
LANGUAGE 'plpgsql'
AS
$$
BEGIN
  RAISE EXCEPTION '%', $1;
END
$$;

-- ============================================================================
-- APPLICATION ENTRY POINT
-- ============================================================================

/**
 * main()
 * ------
 * Application entry point that starts the block processing loop.
 * Called by scripts/process_blocks.sh to begin syncing.
 *
 * Behavior:
 * 1. Enables processing via allowProcessing()
 * 2. Enters infinite loop calling hive.app_next_iteration()
 * 3. Processes each block range via btracker_process_blocks()
 * 4. Exits when continueProcessing() returns FALSE
 *
 * To stop: Call stopProcessing() from another session and commit.
 *
 * @param _appContext    HAF context name
 * @param _maxBlockLimit Optional maximum block to process (for testing)
 */
CREATE OR REPLACE PROCEDURE main(
    IN _appContext hive.context_name,
    IN _maxBlockLimit INT = null
)
LANGUAGE 'plpgsql'
AS
$$
DECLARE
  _blocks_range hive.blocks_range := (0,0);
  _idle BOOLEAN := FALSE;
BEGIN
  -- Block until any active balance_tracker installer releases its exclusive
  -- lock; held by this session until main() returns.
  PERFORM hive.acquire_app_block_processor_locks(ARRAY['balance_tracker']);

  IF _maxBlockLimit != NULL THEN
    RAISE NOTICE 'Max block limit is specified as: %', _maxBlockLimit;
  END IF;

  PERFORM allowProcessing();

  RAISE NOTICE 'Last block processed by application: %', hive.app_get_current_block_num(_appContext);

  RAISE NOTICE 'Entering application main loop...';

  LOOP
    CALL hive.app_next_iteration(
      _appContext,
      _blocks_range,
      _override_max_batch => NULL,
      _limit => _maxBlockLimit);

    IF NOT continueProcessing() THEN
      ROLLBACK;
      RAISE NOTICE 'Exiting application main loop at processed block: %.', hive.app_get_current_block_num(_appContext);
      RETURN;
    END IF;

    IF _blocks_range IS NULL THEN
      -- Log only on the transition to idle, not on every polling iteration.
      IF NOT _idle THEN
        RAISE INFO 'Waiting for next block...';
        _idle := TRUE;
      END IF;
      CONTINUE;
    END IF;

    _idle := FALSE;
    PERFORM btracker_process_blocks(_appContext, _blocks_range);
  END LOOP;

  ASSERT FALSE, 'Cannot reach this point';
END
$$;

-- ============================================================================
-- INDEX CREATION
-- ============================================================================

/**
 * create_btracker_indexes()
 * -------------------------
 * Create performance indexes for API queries.
 * Called once when transitioning from MASSIVE to LIVE processing.
 *
 * Indexes are deferred until after initial sync because:
 * 1. Building indexes on empty/small tables is fast
 * 2. Maintaining indexes during bulk inserts is slow
 * 3. Better to bulk load then index
 *
 * Index Purposes:
 * ---------------
 * Balance History:
 *   - idx_account_balance_history_account_seq_num_idx
 *     Cursor-based pagination by sequence number
 *   - idx_account_balance_history_account_block_num_idx
 *     Block range filtering (uses function-based index)
 *
 * Savings History:
 *   - idx_account_savings_history_account_seq_num_idx
 *     Cursor-based pagination by sequence number
 *   - idx_account_savings_history_account_block_num_idx
 *     Block range filtering
 *
 * Top Holders:
 *   - idx_account_balance_nai_balance_idx
 *     Order by balance DESC for top holder queries
 *   - idx_account_savings_nai_balance_idx
 *     Order by savings balance DESC
 *
 * Delegations:
 *   - idx_current_accounts_delegations_delegatee_idx
 *     Filter by delegatee for incoming delegations
 *
 * RC Delegations:
 *   - idx_current_rc_delegations_delegatee
 *     Filter by delegatee for "who delegated RC TO me?" queries
 *
 * Recurrent Transfers:
 *   - idx_recurrent_transfers_to_account_idx
 *     Filter by to_account for incoming transfers
 */
CREATE OR REPLACE FUNCTION create_btracker_indexes()
RETURNS VOID
LANGUAGE 'plpgsql' VOLATILE
AS
$$
BEGIN
  -- Balance history: pagination by sequence number (default ordering)
  CREATE UNIQUE INDEX IF NOT EXISTS idx_account_balance_history_account_seq_num_idx ON account_balance_history(account, nai, balance_seq_no);
  -- Savings history: pagination by sequence number (default ordering)
  CREATE UNIQUE INDEX IF NOT EXISTS idx_account_savings_history_account_seq_num_idx ON account_savings_history(account, nai, balance_seq_no);
  -- Balance history: block range filtering (function-based index on source_op)
  CREATE INDEX IF NOT EXISTS idx_account_balance_history_account_block_num_idx ON account_balance_history(account, nai, hafd.operation_id_to_block_num(source_op));
  -- Savings history: block range filtering (function-based index on source_op)
  CREATE INDEX IF NOT EXISTS idx_account_savings_history_account_block_num_idx ON account_savings_history(account, nai, hafd.operation_id_to_block_num(source_op));
  -- Vesting history: filter='all' windowed pagination by (account, vesting_seq_no)
  CREATE UNIQUE INDEX IF NOT EXISTS idx_account_vesting_history_account_seq_no ON account_vesting_history(account, vesting_seq_no);
  -- Vesting history: filter=specific windowed pagination by (account, kind, kind_seq_no)
  CREATE UNIQUE INDEX IF NOT EXISTS idx_account_vesting_history_kind_seq_no ON account_vesting_history(account, kind, kind_seq_no);
  -- Vesting history: block range -> seq_no conversion for filter='all'
  CREATE INDEX IF NOT EXISTS idx_account_vesting_history_block_num ON account_vesting_history(account, hafd.operation_id_to_block_num(source_op));
  -- Vesting history: block range -> seq_no conversion for filter=specific
  CREATE INDEX IF NOT EXISTS idx_account_vesting_history_kind_block_num ON account_vesting_history(account, kind, hafd.operation_id_to_block_num(source_op));

  -- Increase planner statistics for account column (default 100 → 1000).
  -- With millions of accounts, 100 MCV entries may miss high-activity accounts
  -- like blocktrades, causing the planner to fall back to generic selectivity
  -- estimates and choose Seq Scan over Index Scan.
  ALTER TABLE account_balance_history ALTER COLUMN account SET STATISTICS 1000;
  ALTER TABLE account_savings_history ALTER COLUMN account SET STATISTICS 1000;
  ALTER TABLE account_vesting_history ALTER COLUMN account SET STATISTICS 1000;
  ANALYZE account_balance_history(account);
  ANALYZE account_savings_history(account);
  ANALYZE account_vesting_history(account);
  -- Top holders: order by balance descending
  CREATE INDEX IF NOT EXISTS idx_account_balance_nai_balance_idx ON current_account_balances(nai, balance DESC);
  -- Top savings holders: order by savings balance descending
  CREATE INDEX IF NOT EXISTS idx_account_savings_nai_balance_idx ON account_savings(nai,balance DESC);
  -- Delegations: filter by delegatee for incoming delegation queries
  CREATE INDEX IF NOT EXISTS idx_current_accounts_delegations_delegatee_idx ON current_accounts_delegations(delegatee);
  -- RC Delegations: filter by delegatee for "who delegated RC TO me?" queries
  CREATE INDEX IF NOT EXISTS idx_current_rc_delegations_delegatee ON current_rc_delegations(delegatee);
  -- Recurrent transfers: filter by recipient for incoming transfer queries
  CREATE INDEX IF NOT EXISTS idx_recurrent_transfers_to_account_idx ON recurrent_transfers(to_account);
END
$$;


/**
 * process_blocks()
 * ----------------
 * Entry point for the generic HAF block-processing driver (haf_app_driver.py,
 * haf#341): processes one range delivered by hive.app_next_iteration. The driver
 * owns the transaction, so this must not COMMIT. Declared with search_path set
 * to this schema because the application's functions use unqualified names (the
 * legacy loop got its search_path from process_blocks.sh).
 *
 * @param _block_range  Range of blocks to process
 */
DO $$
DECLARE
  __schema_name VARCHAR;
  __app_name TEXT;
  __owning_app TEXT;
BEGIN
  SHOW SEARCH_PATH INTO __schema_name;

  EXECUTE format(
    $BODY$
      CREATE OR REPLACE PROCEDURE %I.process_blocks( _block_range hive.blocks_range )
      LANGUAGE 'plpgsql'
      SET search_path = %I, pg_catalog
      AS
      $pb$
      BEGIN
        PERFORM %I.btracker_process_blocks( %L, _block_range );
      END
      $pb$
    $BODY$, __schema_name, __schema_name, __schema_name, __schema_name);

  -- Register with the HAF application registry so a generic driver can run
  -- this application and other applications can declare dependencies on it.
  -- HAF's lock helpers find the registry row by the application's lock name
  -- (custom.app_name, set by scripts/install_app.sh), so the row carries that
  -- name. An embedding application (haf_block_explorer) registers under the
  -- same lock name and re-registers this context as part of its own context
  -- group afterwards: on a re-install that registration is kept as it is.
  -- A row under any other name (one registered before rows were named after
  -- the lock) is refused rather than migrated: HAF would otherwise keep it and
  -- the block processor would never find this application's row.
  __app_name := current_setting('custom.app_name', true);
  IF COALESCE(__app_name, '') = '' THEN
    RAISE EXCEPTION 'custom.app_name is not set: install % with scripts/install_app.sh, which sets it to the application''s lock name', __schema_name;
  END IF;

  SELECT a.name INTO __owning_app
  FROM hafd.applications a
  WHERE a.contexts @> ARRAY[ __schema_name::TEXT ];
  IF __owning_app IS NULL THEN
    PERFORM hive.app_register( __app_name, ARRAY[ __schema_name ]::hive.contexts_group, __schema_name || '.process_blocks' );
  ELSIF __owning_app = __app_name THEN
    RAISE NOTICE 'Context % is already registered under application %; keeping that registration', __schema_name, __owning_app;
  ELSE
    RAISE EXCEPTION 'Context % is registered under application %, but must be registered under its lock name %. Replay from scratch, or run SELECT hive.app_unregister(''%''); and reinstall',
      __schema_name, __owning_app, __app_name, __owning_app;
  END IF;
END
$$;

/**
 * Delegation and power-down history
 * ---------------------------------
 * account_delegation_history holds an account's account_delegations totals and
 * account_withdraw_history its account_withdraws power-down state
 * (vesting_withdraw_rate, to_withdraw, withdrawn) after every operation that
 * changed them, written by process_block_range_delegations and
 * process_block_range_withdrawals. The row with the highest source_op at or before
 * a block is the state at that block; the latest row equals the current state.
 *
 * Created here rather than in the context's creation above so that an upgraded
 * install gets them too, though empty: only block processing fills them, so an
 * install synced before they existed must resync for at-block delegation and
 * power-down values to be correct. Their indexes follow the app
 * index lifecycle: registered while massive sync has dropped the others, they are
 * built at finalize; on a finalized install they are built here.
 */
DO $$
DECLARE
  __schema_name VARCHAR;
  __index TEXT;
BEGIN
  SHOW SEARCH_PATH INTO __schema_name;

  IF to_regclass(format('%I.account_delegation_history', __schema_name)) IS NULL THEN
    CREATE TABLE account_delegation_history
    (
      account         INT    NOT NULL, -- Account id
      delegated_vests BIGINT NOT NULL, -- account_delegations.delegated_vests after source_op
      received_vests  BIGINT NOT NULL, -- account_delegations.received_vests after source_op
      source_op       BIGINT NOT NULL  -- The operation that changed them
    );
    PERFORM hive.app_register_table( __schema_name, 'account_delegation_history', __schema_name );
  END IF;

  IF to_regclass(format('%I.account_withdraw_history', __schema_name)) IS NULL THEN
    CREATE TABLE account_withdraw_history
    (
      account               INT    NOT NULL, -- Account id
      vesting_withdraw_rate BIGINT NOT NULL, -- account_withdraws columns after source_op
      to_withdraw           BIGINT NOT NULL,
      withdrawn             BIGINT NOT NULL,
      source_op             BIGINT NOT NULL  -- The operation that changed them
    );
    PERFORM hive.app_register_table( __schema_name, 'account_withdraw_history', __schema_name );
  END IF;

  FOREACH __index IN ARRAY ARRAY[
    format('CREATE INDEX IF NOT EXISTS idx_account_delegation_history_account_block_num ON %I.account_delegation_history(account, hafd.operation_id_to_block_num(source_op), source_op)', __schema_name),
    format('CREATE INDEX IF NOT EXISTS idx_account_withdraw_history_account_block_num ON %I.account_withdraw_history(account, hafd.operation_id_to_block_num(source_op), source_op)', __schema_name)
  ]
  LOOP
    IF isIndexesCreated() THEN
      EXECUTE __index;
    END IF;
    PERFORM hive.app_register_index_dependency(__schema_name, __index);
  END LOOP;
END
$$;

/**
 * Order lifecycle
 * ---------------
 * order_lifecycle holds every limit order, one row per creating operation
 * (create_op_id): owners reuse an order id once the order closed, so
 * (owner_id, order_id) names one row only among the open ones. Written by
 * process_block_range_orders next to order_state: a fill reduces remaining and
 * adds to filled; an order cancelled (by its owner or on expiry) or fully filled
 * gets its outcome and end_block, and stays. end_block IS NULL marks an open
 * order; the open rows equal order_state.
 *
 * Created outside the context's creation, as the delegation and power-down
 * history above, so an upgraded install gets it, though empty: only block
 * processing fills it, so an install synced before it existed must resync for
 * the order statistics to count orders created before the upgrade. Processing
 * looks open orders up by owner and order id from the first block, so that
 * partial index is built with the table; the creation-block indexes the
 * statistics read follow the app index lifecycle.
 *
 * order_stats_by_block and order_stats_by_block_group, the counts of
 * order_lifecycle per creation block and block group, are created and seeded by
 * db/order_stats_rollups.sql (see there).
 */
DO $$
DECLARE
  __schema_name VARCHAR;
  __index TEXT;
BEGIN
  SHOW SEARCH_PATH INTO __schema_name;

  IF to_regclass(format('%I.order_lifecycle', __schema_name)) IS NULL THEN
    CREATE TABLE order_lifecycle
    (
      create_op_id  BIGINT   NOT NULL, -- The limit_order_create(2) operation
      order_id      BIGINT   NOT NULL, -- Per-owner id, reused after the order closes
      remaining     BIGINT   NOT NULL, -- Satoshis still for sale; at cancellation, the amount returned
      filled        BIGINT   NOT NULL, -- Satoshis sold by fills
      owner_id      INT      NOT NULL, -- hive.accounts_view.id
      block_created INT      NOT NULL,
      end_block     INT,               -- Block the order was filled or cancelled in; NULL while open
      nai           SMALLINT NOT NULL, -- Asset sold: 13=HBD, 21=HIVE
      outcome       TEXT,              -- 'filled' or 'cancelled'; NULL while open

      CONSTRAINT pk_order_lifecycle PRIMARY KEY (create_op_id),
      CONSTRAINT ck_order_lifecycle_outcome CHECK (
        (end_block IS NULL AND outcome IS NULL) OR (end_block IS NOT NULL AND outcome IN ('filled', 'cancelled')))
    );
    CREATE INDEX idx_order_lifecycle_open ON order_lifecycle(owner_id, order_id) WHERE end_block IS NULL;
    PERFORM hive.app_register_table( __schema_name, 'order_lifecycle', __schema_name );
  END IF;

  FOREACH __index IN ARRAY ARRAY[
    format('CREATE INDEX IF NOT EXISTS idx_order_lifecycle_block_created ON %I.order_lifecycle(block_created) INCLUDE (outcome)', __schema_name),
    format('CREATE INDEX IF NOT EXISTS idx_order_lifecycle_owner_block_created ON %I.order_lifecycle(owner_id, block_created) INCLUDE (outcome)', __schema_name)
  ]
  LOOP
    IF isIndexesCreated() THEN
      EXECUTE __index;
    END IF;
    PERFORM hive.app_register_index_dependency(__schema_name, __index);
  END LOOP;
END
$$;

RESET ROLE;
