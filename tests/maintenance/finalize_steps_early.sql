/*
 * finalize_steps_early.sql
 * ========================
 * The massive-sync finalization steps an embedding application may run in late
 * MASSIVE_PROCESSING iterations, each in a transaction of its own (hafbe#232):
 *
 *   1. finalize_massive_sync_before_forking() records its backfill in
 *      period_rollups_backfilled: a later call does no backfill (the rollup row
 *      counts do not change, and a second backfill would violate the rollups'
 *      primary keys), and a failed transaction rolls the marker back with the
 *      backfill;
 *   2. after it, a massive batch (the app indexes still dropped) maintains the
 *      by-day/by-month balance and savings rollups, which then equal a
 *      from-scratch backfill over the same history;
 *   3. finalize_massive_sync_restore_indexes() in a massive iteration restores
 *      the indexes and leaves the context non-forking and massive; the first
 *      LIVE finalize_massive_sync() then switches it to forking and rebuilds,
 *      rewrites and backfills nothing.
 *
 * The cases run in transactions that are rolled back, so "a later transaction"
 * is a later statement of the same one: the marker is a table row, which is what
 * a later transaction would read, and the code keeps no other record of it.
 * Case 2 takes the last blocks' balance and savings history back (all accounts)
 * and processes them again with the balance and savings processors; tables those
 * processors also write but the rollups do not depend on (balance_totals, the
 * HBD interest accumulator, savings request counts) are not taken back.
 *
 * Expects psql variable `schema` (the application schema, also its context name)
 * and a synced, finalized schema. Run under `psql -v ON_ERROR_STOP=on`.
 */

\set ON_ERROR_STOP on
SELECT set_config('btracker_test.schema', :'schema', false);
SET search_path TO :"schema", public;

-- The four rollups' row counts.
CREATE FUNCTION pg_temp.rollup_counts()
RETURNS TEXT LANGUAGE sql STABLE AS $f$
  SELECT format('balance day %s, balance month %s, saving day %s, saving month %s',
    (SELECT count(*) FROM balance_history_by_day), (SELECT count(*) FROM balance_history_by_month),
    (SELECT count(*) FROM saving_history_by_day), (SELECT count(*) FROM saving_history_by_month))
$f$;

-- The context as massive sync leaves it before any finalize step: non-forking
-- through HAF (no rewind triggers or row id indexes, which
-- hive.app_context_set_forking creates again), app indexes dropped through HAF
-- (status 'missing', as hive.app_restore_indexes expects), rollups empty and not
-- backfilled, in the MASSIVE_PROCESSING stage.
-- With _keep_rollups the backfill is left in place (step 1 already ran).
CREATE FUNCTION pg_temp.massive_layout(_keep_rollups BOOLEAN)
RETURNS VOID LANGUAGE plpgsql AS $f$
DECLARE
  __schema TEXT := current_setting('btracker_test.schema');
BEGIN
  SET LOCAL ROLE btracker_owner;
  PERFORM hive.app_context_set_non_forking(__schema);
  PERFORM hive.app_save_and_drop_indexes(__schema);
  IF _keep_rollups THEN
    -- A schema finalized before the marker existed has none.
    INSERT INTO period_rollups_backfilled SELECT WHERE NOT EXISTS (SELECT FROM period_rollups_backfilled);
  ELSE
    DELETE FROM period_rollups_backfilled;
    DELETE FROM balance_history_by_day;
    DELETE FROM balance_history_by_month;
    DELETE FROM saving_history_by_day;
    DELETE FROM saving_history_by_month;
  END IF;
  RESET ROLE;
  UPDATE hafd.contexts SET loop.current_stage = stages[1] WHERE name = __schema;

  IF isIndexesCreated() OR hive.app_is_forking(__schema)
     OR hive.get_current_stage_name(__schema) <> 'MASSIVE_PROCESSING'
     OR period_rollups_maintained() IS DISTINCT FROM _keep_rollups THEN
    RAISE EXCEPTION 'massive layout not reached (indexes %, forking %, stage %, rollups maintained %)',
      isIndexesCreated(), hive.app_is_forking(__schema), hive.get_current_stage_name(__schema), period_rollups_maintained();
  END IF;
END
$f$;

-- The rollups of the accounts in t_accounts against a from-scratch backfill of
-- the history, both ways (EXCEPT ALL); the backfill's formula: the period's
-- last balance by balance_seq_no, min and max over the period.
CREATE FUNCTION pg_temp.rollup_mismatches(_history TEXT, _rollup TEXT, _period TEXT)
RETURNS TEXT[] LANGUAGE plpgsql AS $f$
DECLARE
  __n BIGINT;
  __sample TEXT;
BEGIN
  EXECUTE format($q$
    WITH want AS (
      SELECT h.account, h.nai,
             (array_agg(h.source_op ORDER BY h.balance_seq_no DESC))[1] AS source_op,
             date_trunc(%3$L, bv.created_at) AS updated_at,
             (array_agg(h.balance ORDER BY h.balance_seq_no DESC))[1] AS balance,
             MIN(h.balance) AS min_balance, MAX(h.balance) AS max_balance
      FROM %1$I h JOIN blocks_view bv ON bv.num = hafd.operation_id_to_block_num(h.source_op)
      WHERE h.account IN (SELECT account FROM t_accounts)
      GROUP BY h.account, h.nai, date_trunc(%3$L, bv.created_at)
    ),
    have AS (
      SELECT r.account, r.nai, r.source_op, r.updated_at, r.balance, r.min_balance, r.max_balance
      FROM %2$I r WHERE r.account IN (SELECT account FROM t_accounts)
    ),
    diff AS (
      SELECT 'have ' || h::TEXT AS r FROM (SELECT * FROM have EXCEPT ALL SELECT * FROM want) h
      UNION ALL
      SELECT 'want ' || w::TEXT FROM (SELECT * FROM want EXCEPT ALL SELECT * FROM have) w
    )
    SELECT (SELECT count(*) FROM diff), (SELECT string_agg(r, ' | ') FROM (SELECT r FROM diff ORDER BY r LIMIT 4) s)
    $q$, _history, _rollup, _period)
    INTO __n, __sample;
  IF __n > 0 THEN
    RETURN ARRAY[format('%s: %s rows differ from a backfill of %s: %s', _rollup, __n, _history, __sample)];
  END IF;
  RETURN '{}';
END
$f$;

-- ---------------------------------------------------------------- 1-2. backfill early, then a massive batch
BEGIN;
-- The key-order rewrite is not what these cases check; skipping it keeps them fast.
SET LOCAL custom.btracker_order_history_by_key = off;

CREATE TEMP TABLE t_range (from_block INT, to_block INT) ON COMMIT DROP;
CREATE TEMP TABLE t_accounts (account INT PRIMARY KEY) ON COMMIT DROP;

DO
$$
DECLARE
  __to INT := hive.app_get_current_block_num(current_setting('btracker_test.schema'));
  __from INT;
  __savings_from INT;
BEGIN
  IF NOT isIndexesCreated() THEN
    RAISE EXCEPTION 'expected a finalized schema';
  END IF;

  -- The last 200 balance changes' blocks, widened to the last 20 savings changes'
  -- when that stays a batch of at most 20000 blocks.
  SELECT min(b) INTO __from FROM (
    SELECT hafd.operation_id_to_block_num(h.source_op) AS b FROM account_balance_history h
    ORDER BY h.source_op DESC LIMIT 200) s;
  SELECT min(b) INTO __savings_from FROM (
    SELECT hafd.operation_id_to_block_num(h.source_op) AS b FROM account_savings_history h
    ORDER BY h.source_op DESC LIMIT 20) s;
  IF __from IS NULL THEN
    RAISE EXCEPTION 'no balance history: the rollup maintenance is untested';
  END IF;
  IF __savings_from IS NOT NULL AND __savings_from < __from AND __to - __savings_from < 20000 THEN
    __from := __savings_from;
  END IF;
  INSERT INTO t_range VALUES (__from, __to);

  INSERT INTO t_accounts
  SELECT h.account FROM account_balance_history h WHERE hafd.operation_id_to_block_num(h.source_op) >= __from
  UNION
  SELECT h.account FROM account_savings_history h WHERE hafd.operation_id_to_block_num(h.source_op) >= __from;
  RAISE NOTICE 'batch %..%, % accounts', __from, __to, (SELECT count(*) FROM t_accounts);

  -- Take the batch back: its history, the current balances it set, the savings
  -- requests it registered.
  DELETE FROM account_balance_history h WHERE hafd.operation_id_to_block_num(h.source_op) >= __from;
  DELETE FROM account_savings_history h WHERE hafd.operation_id_to_block_num(h.source_op) >= __from;

  DELETE FROM current_account_balances c
  WHERE c.account IN (SELECT account FROM t_accounts)
    AND NOT EXISTS (SELECT 1 FROM account_balance_history h WHERE h.account = c.account AND h.nai = c.nai);
  UPDATE current_account_balances c
  SET balance = l.balance, balance_change_count = l.balance_seq_no, source_op = l.source_op
  FROM (SELECT DISTINCT ON (h.account, h.nai) h.account, h.nai, h.balance, h.balance_seq_no, h.source_op
        FROM account_balance_history h WHERE h.account IN (SELECT account FROM t_accounts)
        ORDER BY h.account, h.nai, h.balance_seq_no DESC) l
  WHERE c.account = l.account AND c.nai = l.nai;

  DELETE FROM account_savings c
  WHERE c.account IN (SELECT account FROM t_accounts)
    AND NOT EXISTS (SELECT 1 FROM account_savings_history h WHERE h.account = c.account AND h.nai = c.nai);
  UPDATE account_savings c
  SET balance = l.balance, balance_change_count = l.balance_seq_no, source_op = l.source_op
  FROM (SELECT DISTINCT ON (h.account, h.nai) h.account, h.nai, h.balance, h.balance_seq_no, h.source_op
        FROM account_savings_history h WHERE h.account IN (SELECT account FROM t_accounts)
        ORDER BY h.account, h.nai, h.balance_seq_no DESC) l
  WHERE c.account = l.account AND c.nai = l.nai;

  DELETE FROM transfer_saving_id t
  USING operations_view o JOIN accounts_view a ON a.name = o.body_value ->> 'from'
  WHERE o.block_num BETWEEN __from AND __to
    AND o.op_type_id = btracker_backend.op_transfer_from_savings()
    AND t.account = a.id AND t.request_id = (o.body_value ->> 'request_id')::BIGINT;

  PERFORM pg_temp.massive_layout(FALSE);
END
$$;

-- 1. A failed transaction rolls the marker back with the backfill.
DO
$$
DECLARE
  __schema TEXT := current_setting('btracker_test.schema');
BEGIN
  BEGIN
    PERFORM finalize_massive_sync_before_forking(__schema);
    IF NOT EXISTS (SELECT FROM period_rollups_backfilled) THEN
      RAISE EXCEPTION 'the backfill recorded no marker';
    END IF;
    RAISE EXCEPTION USING ERRCODE = 'P0099', MESSAGE = 'roll the backfill back';
  EXCEPTION WHEN SQLSTATE 'P0099' THEN
    NULL;
  END;
  IF period_rollups_maintained() OR pg_temp.rollup_counts() <> 'balance day 0, balance month 0, saving day 0, saving month 0' THEN
    RAISE EXCEPTION 'a failed backfill left the marker (%) or rollup rows (%)', period_rollups_maintained(), pg_temp.rollup_counts();
  END IF;
  RAISE NOTICE 'PASS: a failed transaction rolls the marker back with the backfill';
END
$$;

-- 1. Transaction A backfills; transaction B (a later call) does nothing.
DO
$$
DECLARE
  __schema TEXT := current_setting('btracker_test.schema');
  __after_a TEXT;
BEGIN
  PERFORM finalize_massive_sync_before_forking(__schema);
  __after_a := pg_temp.rollup_counts();
  IF (SELECT count(*) FROM period_rollups_backfilled) <> 1 OR NOT EXISTS (SELECT FROM balance_history_by_day) THEN
    RAISE EXCEPTION 'the backfill left % marker rows and %', (SELECT count(*) FROM period_rollups_backfilled), __after_a;
  END IF;
  IF isIndexesCreated() OR hive.app_is_forking(__schema) THEN
    RAISE EXCEPTION 'the before-forking step restored indexes or switched the context to forking';
  END IF;

  PERFORM finalize_massive_sync_before_forking(__schema);
  IF pg_temp.rollup_counts() <> __after_a OR (SELECT count(*) FROM period_rollups_backfilled) <> 1 THEN
    RAISE EXCEPTION 'a second call changed the rollups: % after the first, % after the second', __after_a, pg_temp.rollup_counts();
  END IF;
  RAISE NOTICE 'PASS: a second before-forking call does no backfill (%)', __after_a;
END
$$;

-- 2. A massive batch after the marker maintains the rollups.
DO
$$
DECLARE
  __from INT := (SELECT from_block FROM t_range);
  __to INT := (SELECT to_block FROM t_range);
  __balance_rows BIGINT;
  __savings_rows BIGINT;
  __m TEXT[] := '{}';
BEGIN
  IF isIndexesCreated() OR NOT period_rollups_maintained() THEN
    RAISE EXCEPTION 'expected massive sync''s layout with the rollups backfilled';
  END IF;

  PERFORM btracker_prefetch_operations(__from, __to);
  PERFORM process_block_range_balances(__from, __to);
  PERFORM process_block_range_savings(__from, __to);

  SELECT count(*) INTO __balance_rows FROM account_balance_history h WHERE hafd.operation_id_to_block_num(h.source_op) >= __from;
  SELECT count(*) INTO __savings_rows FROM account_savings_history h WHERE hafd.operation_id_to_block_num(h.source_op) >= __from;
  IF __balance_rows = 0 THEN
    RAISE EXCEPTION 'the batch %..% wrote no balance history', __from, __to;
  END IF;

  __m := __m || pg_temp.rollup_mismatches('account_balance_history', 'balance_history_by_day', 'day')
             || pg_temp.rollup_mismatches('account_balance_history', 'balance_history_by_month', 'month')
             || pg_temp.rollup_mismatches('account_savings_history', 'saving_history_by_day', 'day')
             || pg_temp.rollup_mismatches('account_savings_history', 'saving_history_by_month', 'month');
  IF cardinality(__m) > 0 THEN
    RAISE EXCEPTION 'rollups maintained by the batch %..% differ from a backfill: %', __from, __to, array_to_string(__m, '; ');
  END IF;
  IF __savings_rows = 0 THEN
    RAISE NOTICE 'SKIP: the batch %..% has no savings changes; the savings rollups are compared but not exercised', __from, __to;
  END IF;
  RAISE NOTICE 'PASS: after the backfill a massive batch (% balance, % savings changes) keeps the rollups equal to a backfill',
    __balance_rows, __savings_rows;
END
$$;
ROLLBACK;

-- ---------------------------------------------------------------- 3. indexes restored early, then LIVE
BEGIN;
CREATE TEMP TABLE t_before (what TEXT PRIMARY KEY, value TEXT) ON COMMIT DROP;

DO
$$
DECLARE
  __schema TEXT := current_setting('btracker_test.schema');
BEGIN
  IF NOT isIndexesCreated() THEN
    RAISE EXCEPTION 'expected a finalized schema';
  END IF;
  PERFORM pg_temp.massive_layout(TRUE);

  PERFORM finalize_massive_sync_restore_indexes(__schema);
  IF NOT isIndexesCreated() OR EXISTS (
       SELECT FROM hafd.indexes_constraints ic JOIN hafd.contexts c ON c.id = ANY (ic.contexts)
       WHERE c.name = __schema AND ic.is_index AND ic.status <> 'created') THEN
    RAISE EXCEPTION 'the index restore left indexes missing';
  END IF;
  IF hive.app_is_forking(__schema) OR NOT is_massive_sync_pending(__schema) THEN
    RAISE EXCEPTION 'the index restore switched the context to forking or out of massive sync';
  END IF;
  -- In the LIVE stage the context keeps processing massively while HAF is in
  -- its massive sync: restored indexes do not make it finalized.
  UPDATE hafd.contexts SET loop.current_stage = hafd.live_stage() WHERE name = __schema;
  IF NOT haf_massive_sync_finished() AND NOT is_massive_sync_pending(__schema) THEN
    RAISE EXCEPTION 'restored indexes ended massive sync before HAF''s';
  END IF;
  RAISE NOTICE 'PASS: the index restore in a massive iteration leaves the context non-forking';

  INSERT INTO t_before VALUES
    ('rollups', pg_temp.rollup_counts()),
    ('history', pg_relation_filenode('account_balance_history')::TEXT),
    ('index', pg_relation_filenode('idx_account_balance_nai_balance_idx')::TEXT),
    ('vacuum requests', (SELECT count(*) FROM hafd.vacuum_requests WHERE schema_name = __schema)::TEXT);

  PERFORM finalize_massive_sync_restore_indexes(__schema);
  PERFORM finalize_massive_sync(__schema);
  IF NOT hive.app_is_forking(__schema) OR NOT isIndexesCreated() THEN
    RAISE EXCEPTION 'finalize_massive_sync left the context forking %, indexes %', hive.app_is_forking(__schema), isIndexesCreated();
  END IF;
  IF (SELECT value FROM t_before WHERE what = 'rollups') <> pg_temp.rollup_counts()
     OR (SELECT value FROM t_before WHERE what = 'history') <> pg_relation_filenode('account_balance_history')::TEXT
     OR (SELECT value FROM t_before WHERE what = 'index') <> pg_relation_filenode('idx_account_balance_nai_balance_idx')::TEXT
     OR (SELECT value FROM t_before WHERE what = 'vacuum requests')
        <> (SELECT count(*) FROM hafd.vacuum_requests WHERE schema_name = __schema)::TEXT THEN
    RAISE EXCEPTION 'finalize_massive_sync redid a step: before %, rollups now %', (SELECT string_agg(what || ' ' || value, ', ') FROM t_before), pg_temp.rollup_counts();
  END IF;
  IF is_massive_sync_pending(__schema) THEN
    RAISE EXCEPTION 'a finalized context still processes massively in the LIVE stage';
  END IF;

  PERFORM finalize_massive_sync(__schema);
  RAISE NOTICE 'PASS: after an early index restore the LIVE finalize switches the context to forking and redoes nothing';
END
$$;
ROLLBACK;
