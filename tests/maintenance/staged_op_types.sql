/*
 * staged_op_types.sql
 * ===================
 * The stagers of _btracker_ops_batch copy only the operations the processing reads
 * (btracker_backend.staged_op_types(), of custom_json only id='rc'):
 *
 *   1. the set holds every btracker_backend.op_*() type and every type of
 *      hive.get_balance_impacting_operations();
 *   2. on a synced range holding votes, comments and non-'rc' custom_json besides
 *      balance-changing operations, btracker_prefetch_operations (a multi-block batch
 *      and a single block) and stage_shared_batch stage exactly that range's
 *      operations of the set, custom_json only where its body's id is 'rc', and none
 *      of the types the processing never reads;
 *   3. the balance stages (balances, withdrawals, savings, rewards) over that range
 *      leave the same state from the filtered staging as from every operation of the
 *      range staged, as before the filter;
 *   4. HAF's operation stage (hive/haf#561): the installed HAF's does not cover the
 *      range, and btracker_prefetch_operations copies it; against a test double of
 *      hive.app_attach_staged_operations (when the installed HAF lacks it) holding
 *      every operation of the range, a multi-block batch it covers is a view of the
 *      same operations over it, stage_shared_batch stages no slot, and the balance
 *      stages leave the same state as from the copy; a live block, a range the
 *      stage does not cover and a stage lacking a staged type are copied as before.
 *
 * Step 3 processes blocks the sync already applied, twice from the same savepoint, and
 * compares the two results with each other only. The range is chosen without a
 * savings withdrawal (its request id is unique, so a second application of it
 * fails). Everything runs in a transaction that is rolled back.
 *
 * Expects psql variable `schema` (the application schema, also its context name)
 * and a synced schema. Run under `psql -v ON_ERROR_STOP=on`.
 */

\set ON_ERROR_STOP on
SELECT set_config('btracker_test.schema', :'schema', false);
SET search_path TO :"schema", public;

-- The range's operations a stager must copy, derived from the body's id rather than
-- custom_json_type_id, as id:op_type_id:md5(body), in id order.
CREATE FUNCTION pg_temp.expected_ops(_from INT, _to INT)
RETURNS TEXT[] LANGUAGE sql STABLE
AS $f$
  SELECT array_agg(format('%s:%s:%s', o.id, o.op_type_id, md5(o.body_value::TEXT)) ORDER BY o.id)
  FROM operations_view o
  WHERE o.block_num BETWEEN _from AND _to
    AND o.op_type_id = ANY(btracker_backend.staged_op_types())
    AND (o.op_type_id <> btracker_backend.op_custom_json() OR o.body_value ->> 'id' = 'rc')
$f$;

-- What a stager copied into _table, in the form of expected_ops; raises when it differs
-- or holds a type the processing never reads.
CREATE FUNCTION pg_temp.expect_staged(_table TEXT, _from INT, _to INT, _what TEXT)
RETURNS VOID LANGUAGE plpgsql
AS $f$
DECLARE
  __expected TEXT[] := pg_temp.expected_ops(_from, _to);
  __actual TEXT[];
  __unread TEXT[];
BEGIN
  EXECUTE format(
    'SELECT array_agg(format(''%%s:%%s:%%s'', b.id, b.op_type_id, md5(b.body_value::TEXT)) ORDER BY b.id) FROM %s b', _table)
  INTO __actual;
  IF __expected IS NULL OR __actual IS DISTINCT FROM __expected THEN
    RAISE EXCEPTION '%: % holds % rows, blocks %..% have % operations to stage',
      _what, _table, coalesce(cardinality(__actual), 0), _from, _to, coalesce(cardinality(__expected), 0);
  END IF;

  EXECUTE format(
    'SELECT array_agg(DISTINCT ot.name) FROM %s b JOIN hafd.operation_types ot ON ot.id = b.op_type_id
     WHERE ot.name IN (''hive::protocol::vote_operation'', ''hive::protocol::comment_operation'',
                       ''hive::protocol::comment_options_operation'', ''hive::protocol::effective_comment_vote_operation'',
                       ''hive::protocol::comment_payout_update_operation'')
        OR (b.op_type_id = btracker_backend.op_custom_json() AND b.body_value ->> ''id'' IS DISTINCT FROM ''rc'')', _table)
  INTO __unread;
  IF __unread IS NOT NULL THEN
    RAISE EXCEPTION '%: % holds operations the processing never reads: %', _what, _table, __unread;
  END IF;
  RAISE NOTICE 'PASS: %: % rows staged of blocks %..%', _what, cardinality(__actual), _from, _to;
END
$f$;

-- The state the balance stages write, one md5 per table (history from _from on).
-- hive_rowid is left out: its sequence is not rolled back with the savepoint.
CREATE FUNCTION pg_temp.balance_state(_from INT)
RETURNS TEXT LANGUAGE sql STABLE
AS $f$
  WITH first_op AS (
    SELECT min(o.id) AS id FROM operations_view o WHERE o.block_num >= _from
  )
  SELECT concat_ws(' ',
    'current_account_balances=' || (SELECT md5(coalesce(string_agg((to_jsonb(t) - 'hive_rowid')::TEXT, ',' ORDER BY t.account, t.nai), '')) FROM current_account_balances t),
    'balance_totals='           || (SELECT md5(coalesce(string_agg((to_jsonb(t) - 'hive_rowid')::TEXT, ',' ORDER BY t.nai), '')) FROM balance_totals t),
    'account_savings='          || (SELECT md5(coalesce(string_agg((to_jsonb(t) - 'hive_rowid')::TEXT, ',' ORDER BY t.account, t.nai), '')) FROM account_savings t),
    'account_hbd_interest='     || (SELECT md5(coalesce(string_agg((to_jsonb(t) - 'hive_rowid')::TEXT, ',' ORDER BY t.account), '')) FROM account_hbd_interest t),
    'account_rewards='          || (SELECT md5(coalesce(string_agg((to_jsonb(t) - 'hive_rowid')::TEXT, ',' ORDER BY t.account, t.nai), '')) FROM account_rewards t),
    'account_info_rewards='     || (SELECT md5(coalesce(string_agg((to_jsonb(t) - 'hive_rowid')::TEXT, ',' ORDER BY t.account), '')) FROM account_info_rewards t),
    'account_withdraws='        || (SELECT md5(coalesce(string_agg((to_jsonb(t) - 'hive_rowid')::TEXT, ',' ORDER BY t.account), '')) FROM account_withdraws t),
    'account_balance_history='  || (SELECT md5(coalesce(string_agg(ROW(h.account, h.nai, h.balance_seq_no, h.source_op, h.op_type_id, h.balance)::TEXT, ','
                                                                   ORDER BY h.account, h.nai, h.balance_seq_no), ''))
                                    FROM account_balance_history h, first_op f WHERE h.source_op >= f.id),
    'account_savings_history='  || (SELECT md5(coalesce(string_agg(ROW(h.account, h.nai, h.balance_seq_no, h.source_op, h.op_type_id, h.balance)::TEXT, ','
                                                                   ORDER BY h.account, h.nai, h.balance_seq_no), ''))
                                    FROM account_savings_history h, first_op f WHERE h.source_op >= f.id));
$f$;

CREATE FUNCTION pg_temp.process_balance_stages(_from INT, _to INT)
RETURNS VOID LANGUAGE plpgsql
AS $f$
BEGIN
  PERFORM process_block_range_balances(_from, _to);
  PERFORM process_block_range_withdrawals(_from, _to);
  PERFORM process_block_range_savings(_from, _to);
  PERFORM process_block_range_rewards(_from, _to);
END
$f$;

-- ---------------------------------------------------------------- 1. the type set
DO
$$
DECLARE
  __types SMALLINT[] := btracker_backend.staged_op_types();
  __fn TEXT;
  __id INT;
  __missing TEXT[] := '{}';
BEGIN
  FOR __fn IN
    SELECT p.proname FROM pg_proc p
    WHERE p.pronamespace = 'btracker_backend'::REGNAMESPACE AND p.proname LIKE 'op\_%' AND p.pronargs = 0
    ORDER BY p.proname
  LOOP
    EXECUTE format('SELECT btracker_backend.%I()', __fn) INTO __id;
    IF __id IS NULL OR NOT __id = ANY(__types) THEN
      __missing := __missing || format('btracker_backend.%s() = %s', __fn, coalesce(__id::TEXT, 'NULL'));
    END IF;
  END LOOP;

  SELECT __missing || coalesce(array_agg(b.name ORDER BY b.name), '{}') INTO __missing
  FROM hive.get_balance_impacting_operations() AS b(name)
  WHERE NOT EXISTS (SELECT 1 FROM hafd.operation_types ot WHERE ot.name = b.name AND ot.id = ANY(__types));

  IF cardinality(__missing) > 0 THEN
    RAISE EXCEPTION 'staged_op_types() lacks: %', __missing;
  END IF;
  RAISE NOTICE 'PASS: staged_op_types() holds every op_*() and balance-impacting type (% types)', cardinality(__types);
END
$$;

-- ---------------------------------------------------------------- the range
-- The latest 20-block window up to the irreversible block holding votes, comments, a
-- non-'rc' custom_json and a transfer, and no savings withdrawal (step 3).
CREATE TEMP TABLE t_range AS
WITH head AS (
  SELECT LEAST(hive.app_get_current_block_num(:'schema'), hive.app_get_irreversible_block()) AS block_num
),
windows AS (
  SELECT h.block_num - 20 * w - 19 AS from_block, h.block_num - 20 * w AS to_block
  FROM head h, generate_series(0, 49) AS w
),
counts AS (
  SELECT w.from_block, w.to_block, ot.name, o.body_value ->> 'id' AS custom_json_id
  FROM windows w
  JOIN operations_view o ON o.block_num BETWEEN w.from_block AND w.to_block
  JOIN hafd.operation_types ot ON ot.id = o.op_type_id
)
SELECT c.from_block, c.to_block
FROM counts c
GROUP BY c.from_block, c.to_block
HAVING bool_or(c.name = 'hive::protocol::vote_operation')
   AND bool_or(c.name = 'hive::protocol::comment_operation')
   AND bool_or(c.name = 'hive::protocol::custom_json_operation' AND c.custom_json_id IS DISTINCT FROM 'rc')
   AND bool_or(c.name = 'hive::protocol::transfer_operation')
   AND NOT bool_or(c.name IN ('hive::protocol::transfer_from_savings_operation',
                              'hive::protocol::cancel_transfer_from_savings_operation',
                              'hive::protocol::fill_transfer_from_savings_operation'))
ORDER BY c.to_block DESC
LIMIT 1;

SELECT count(*) = 1 AS has_range FROM t_range \gset
\if :has_range
\else
  DO $$ BEGIN RAISE EXCEPTION 'staged_op_types: no 20-block window of the last 1000 blocks holds votes, comments, a non-rc custom_json and a transfer without a savings withdrawal - the test would prove nothing'; END $$;
\endif
SELECT from_block, to_block FROM t_range \gset

-- ---------------------------------------------------------------- 2. the stagers
BEGIN;
DO
$$
DECLARE
  __from CONSTANT INT := (SELECT from_block FROM t_range);
  __to   CONSTANT INT := (SELECT to_block FROM t_range);
  __slot SMALLINT;
BEGIN
  PERFORM btracker_prefetch_operations(__from, __to);
  PERFORM pg_temp.expect_staged('_btracker_ops_batch', __from, __to, 'btracker_prefetch_operations over a batch');

  PERFORM btracker_prefetch_operations(__to, __to);
  PERFORM btracker_prefetch_operations(__to - 1, __to - 1);
  PERFORM pg_temp.expect_staged('_btracker_ops_batch', __to - 1, __to - 1, 'btracker_prefetch_operations over a live block');

  SET LOCAL ROLE btracker_owner;
  PERFORM stage_shared_batch(__from, __to);
  RESET ROLE;
  SELECT m.slot INTO __slot FROM shared_batch_marker m WHERE m.first_block = __from AND m.last_block = __to;
  IF __slot IS NULL THEN
    RAISE EXCEPTION 'stage_shared_batch(%, %) staged no slot', __from, __to;
  END IF;
  PERFORM pg_temp.expect_staged(format('%I', 'shared_batch_ops_' || __slot), __from, __to, 'stage_shared_batch');
END
$$;
ROLLBACK;

-- ---------------------------------------------------------------- 3. the same balances
BEGIN;
SAVEPOINT unfiltered;
DO
$$
DECLARE
  __from CONSTANT INT := (SELECT from_block FROM t_range);
  __to   CONSTANT INT := (SELECT to_block FROM t_range);
BEGIN
  -- every operation of the range, as the stagers copied it before the filter
  DROP TABLE IF EXISTS _btracker_ops_batch;
  CREATE TEMP TABLE _btracker_ops_batch AS
  SELECT id, block_num, trx_in_block, op_pos, op_type_id, body_value, custom_json_type_id
  FROM operations_view
  WHERE block_num BETWEEN __from AND __to;
  ANALYZE _btracker_ops_batch;
  PERFORM btracker_backend.prefetch_account_clears(__from, __to, (SELECT count(*) FROM _btracker_ops_batch));
  PERFORM pg_temp.process_balance_stages(__from, __to);
END
$$;
SELECT pg_temp.balance_state(:from_block) AS unfiltered_state \gset
ROLLBACK TO SAVEPOINT unfiltered;

DO
$$
DECLARE
  __from CONSTANT INT := (SELECT from_block FROM t_range);
  __to   CONSTANT INT := (SELECT to_block FROM t_range);
BEGIN
  PERFORM btracker_prefetch_operations(__from, __to);
  PERFORM pg_temp.process_balance_stages(__from, __to);
END
$$;
SELECT set_config('btracker_test.unfiltered_state', :'unfiltered_state', true);
DO
$$
DECLARE
  __unfiltered CONSTANT TEXT := current_setting('btracker_test.unfiltered_state');
  __filtered CONSTANT TEXT := pg_temp.balance_state((SELECT from_block FROM t_range));
BEGIN
  IF __filtered IS DISTINCT FROM __unfiltered THEN
    RAISE EXCEPTION E'the balance stages over the filtered staging differ from every operation staged\n  filtered:   %\n  unfiltered: %',
      __filtered, __unfiltered;
  END IF;
  RAISE NOTICE 'PASS: the balance stages leave the same state from the filtered staging as from every operation';
END
$$;
ROLLBACK;

-- ---------------------------------------------------------------- 4. HAF's operation stage
CREATE FUNCTION pg_temp.batch_relkind()
RETURNS "char" LANGUAGE sql STABLE
AS $f$ SELECT c.relkind FROM pg_class c WHERE c.oid = to_regclass('pg_temp._btracker_ops_batch') $f$;

-- plpgsql: _btracker_clears_batch exists only once a batch is staged.
CREATE FUNCTION pg_temp.batch_clears()
RETURNS TEXT LANGUAGE plpgsql STABLE
AS $f$
BEGIN
  RETURN (
    SELECT coalesce(string_agg(format('%s:%s:%s:%s', c.account_id, c.source_op, c.op_type_id, c.source_op_block), ',' ORDER BY c.source_op), '')
    FROM _btracker_clears_batch c);
END
$f$;

BEGIN;
DO
$$
DECLARE
  __from CONSTANT INT := (SELECT from_block FROM t_range);
  __to   CONSTANT INT := (SELECT to_block FROM t_range);
BEGIN
  IF btracker_haf_staged_operations(__from, __to) IS NOT NULL THEN
    RAISE EXCEPTION 'the installed HAF''s operation stage covers blocks %..%: nothing stages it here', __from, __to;
  END IF;
  PERFORM btracker_prefetch_operations(__from, __to);
  IF pg_temp.batch_relkind() IS DISTINCT FROM 'r' THEN
    RAISE EXCEPTION 'without HAF''s operation stage _btracker_ops_batch is of relkind %, not a table', pg_temp.batch_relkind();
  END IF;
  PERFORM pg_temp.expect_staged('_btracker_ops_batch', __from, __to, 'btracker_prefetch_operations without HAF''s operation stage');
END
$$;

-- The double: a chunk holding every operation of the range (the real stage holds
-- votes and comments too), covering the blocks in test_stage_cover; every attach
-- is recorded in test_stage_calls.
DO
$$
DECLARE
  __from CONSTANT INT := (SELECT from_block FROM t_range);
  __to   CONSTANT INT := (SELECT to_block FROM t_range);
BEGIN
  IF EXISTS (SELECT FROM pg_proc WHERE pronamespace = 'hive'::REGNAMESPACE AND proname = 'app_attach_staged_operations') THEN
    RAISE NOTICE 'SKIP: the installed HAF has hive.app_attach_staged_operations; only the uncovered case above ran';
    RETURN;
  END IF;

  CREATE TEMP TABLE test_stage_chunk AS
  SELECT o.id, o.block_num, o.trx_in_block, o.op_pos, o.op_type_id, o.custom_json_type_id, o.body_value, b.created_at
  FROM operations_view o
  JOIN hafd.blocks b ON b.num = o.block_num
  WHERE o.block_num BETWEEN __from AND __to
  ORDER BY o.id;
  CREATE TEMP TABLE test_stage_cover AS SELECT __from AS first_block, __to AS last_block;
  CREATE TEMP TABLE test_stage_types AS SELECT array_agg(ot.id ORDER BY ot.id)::SMALLINT[] AS types FROM hafd.operation_types ot;
  CREATE TEMP TABLE test_stage_calls (first_block INT, last_block INT);
  GRANT SELECT ON test_stage_chunk, test_stage_cover, test_stage_types TO PUBLIC;
  GRANT SELECT, INSERT ON test_stage_calls TO PUBLIC;

  CREATE FUNCTION hive.operation_stage_op_types()
  RETURNS SMALLINT[] LANGUAGE sql STABLE
  AS $double$ SELECT t.types FROM pg_temp.test_stage_types t $double$;

  CREATE FUNCTION hive.app_attach_staged_operations(_context TEXT, _first_block INT, _last_block INT)
  RETURNS REGCLASS LANGUAGE plpgsql
  AS $double$
  BEGIN
    INSERT INTO pg_temp.test_stage_calls VALUES (_first_block, _last_block);
    IF _context IS DISTINCT FROM current_setting('btracker_test.schema')
       OR NOT EXISTS (SELECT FROM pg_temp.test_stage_cover c WHERE _first_block >= c.first_block AND _last_block <= c.last_block) THEN
      RETURN NULL;
    END IF;
    EXECUTE format(
      'CREATE OR REPLACE TEMP VIEW %I AS
       SELECT id, block_num, trx_in_block, op_pos, op_type_id, custom_json_type_id, body_value, created_at
       FROM pg_temp.test_stage_chunk WHERE block_num BETWEEN %s AND %s', 'staged_operations_' || _context, _first_block, _last_block);
    RETURN format('pg_temp.%I', 'staged_operations_' || _context)::REGCLASS;
  END
  $double$;
END
$$;

SAVEPOINT copied;
DO
$$
DECLARE
  __from CONSTANT INT := (SELECT from_block FROM t_range);
  __to   CONSTANT INT := (SELECT to_block FROM t_range);
BEGIN
  IF to_regclass('pg_temp.test_stage_cover') IS NULL THEN
    RETURN;
  END IF;
  UPDATE pg_temp.test_stage_cover SET last_block = __to - 1;
  PERFORM btracker_prefetch_operations(__from, __to);
  IF pg_temp.batch_relkind() IS DISTINCT FROM 'r' THEN
    RAISE EXCEPTION 'a stage covering blocks %..% only was read for %..%', __from, __to - 1, __from, __to;
  END IF;
  PERFORM set_config('btracker_test.copied_clears', pg_temp.batch_clears(), true);
  PERFORM pg_temp.process_balance_stages(__from, __to);
END
$$;
SELECT pg_temp.balance_state(:from_block) AS copied_state, current_setting('btracker_test.copied_clears', true) AS copied_clears \gset
ROLLBACK TO SAVEPOINT copied;

DO
$$
DECLARE
  __from CONSTANT INT := (SELECT from_block FROM t_range);
  __to   CONSTANT INT := (SELECT to_block FROM t_range);
BEGIN
  IF to_regclass('pg_temp.test_stage_cover') IS NULL THEN
    RETURN;
  END IF;
  PERFORM btracker_prefetch_operations(__from, __to);
  IF pg_temp.batch_relkind() IS DISTINCT FROM 'v' THEN
    RAISE EXCEPTION 'blocks %..%, which the stage covers, were copied (_btracker_ops_batch of relkind %)', __from, __to, pg_temp.batch_relkind();
  END IF;
  IF NOT EXISTS (
    SELECT FROM pg_depend d
    JOIN pg_rewrite r ON r.oid = d.objid
    WHERE r.ev_class = 'pg_temp._btracker_ops_batch'::REGCLASS
      AND d.refobjid = format('pg_temp.%I', 'staged_operations_' || current_setting('btracker_test.schema'))::REGCLASS
  ) THEN
    RAISE EXCEPTION '_btracker_ops_batch does not read the relation hive.app_attach_staged_operations returned';
  END IF;
  PERFORM pg_temp.expect_staged('_btracker_ops_batch', __from, __to, 'btracker_prefetch_operations over HAF''s operation stage');
  PERFORM set_config('btracker_test.staged_clears', pg_temp.batch_clears(), true);
  PERFORM pg_temp.process_balance_stages(__from, __to);
END
$$;
SELECT set_config('btracker_test.copied_state', :'copied_state', true), set_config('btracker_test.copied_clears', :'copied_clears', true);
DO
$$
BEGIN
  IF to_regclass('pg_temp.test_stage_cover') IS NULL THEN
    RETURN;
  END IF;
  IF current_setting('btracker_test.staged_clears') IS DISTINCT FROM current_setting('btracker_test.copied_clears') THEN
    RAISE EXCEPTION E'the clears of the batch read from the stage differ from the copied one\n  stage: %\n  copy:  %',
      current_setting('btracker_test.staged_clears'), current_setting('btracker_test.copied_clears');
  END IF;
  IF pg_temp.balance_state((SELECT from_block FROM t_range)) IS DISTINCT FROM current_setting('btracker_test.copied_state') THEN
    RAISE EXCEPTION E'the balance stages over HAF''s operation stage differ from the copied batch\n  stage: %\n  copy:  %',
      pg_temp.balance_state((SELECT from_block FROM t_range)), current_setting('btracker_test.copied_state');
  END IF;
  RAISE NOTICE 'PASS: the balance stages leave the same state from HAF''s operation stage as from the copied batch';
END
$$;

DO
$$
DECLARE
  __from CONSTANT INT := (SELECT from_block FROM t_range);
  __to   CONSTANT INT := (SELECT to_block FROM t_range);
  __calls BIGINT;
  __slot SMALLINT;
BEGIN
  IF to_regclass('pg_temp.test_stage_cover') IS NULL THEN
    RETURN;
  END IF;

  SELECT count(*) INTO __calls FROM pg_temp.test_stage_calls;
  PERFORM btracker_prefetch_operations(__to, __to);
  IF pg_temp.batch_relkind() IS DISTINCT FROM 'r' OR (SELECT count(*) FROM pg_temp.test_stage_calls) <> __calls THEN
    RAISE EXCEPTION 'a live block was read from HAF''s operation stage';
  END IF;
  PERFORM pg_temp.expect_staged('_btracker_ops_batch', __to, __to, 'btracker_prefetch_operations over a live block beside the stage');

  UPDATE pg_temp.test_stage_types SET types = array_remove(types, btracker_backend.op_transfer()::SMALLINT);
  IF btracker_haf_staged_operations(__from, __to) IS NOT NULL OR (SELECT count(*) FROM pg_temp.test_stage_calls) <> __calls THEN
    RAISE EXCEPTION 'a stage without transfer operations was attached';
  END IF;
  UPDATE pg_temp.test_stage_types SET types = types || btracker_backend.op_transfer()::SMALLINT;

  -- The double's view is this role's; btracker_owner's attach could not replace it.
  EXECUTE format('DROP VIEW pg_temp.%I', 'staged_operations_' || current_setting('btracker_test.schema'));
  SET LOCAL ROLE btracker_owner;
  PERFORM stage_shared_batch(__from, __to);
  RESET ROLE;
  IF EXISTS (SELECT FROM shared_batch_marker m WHERE m.first_block = __from AND m.last_block = __to) THEN
    RAISE EXCEPTION 'stage_shared_batch(%, %) staged a slot of a range HAF''s operation stage covers', __from, __to;
  END IF;

  UPDATE pg_temp.test_stage_cover SET last_block = __to - 1;
  SET LOCAL ROLE btracker_owner;
  PERFORM stage_shared_batch(__from, __to);
  RESET ROLE;
  SELECT m.slot INTO __slot FROM shared_batch_marker m WHERE m.first_block = __from AND m.last_block = __to;
  IF __slot IS NULL THEN
    RAISE EXCEPTION 'stage_shared_batch(%, %) staged no slot of a range HAF''s operation stage does not cover', __from, __to;
  END IF;
  PERFORM pg_temp.expect_staged(format('%I', 'shared_batch_ops_' || __slot), __from, __to, 'stage_shared_batch beside a stage not covering the range');
  RAISE NOTICE 'PASS: a live block, a stage lacking a staged type and an uncovered range are copied; stage_shared_batch leaves a covered range to the stage';
END
$$;
ROLLBACK;
