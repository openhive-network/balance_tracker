/*
 * stage_view_vanished.sql
 * =======================
 * HAF's view of its operation stage, pg_temp.staged_operations_<context>
 * (hive.app_attach_staged_operations), does not outlive a batch, and a chunk HAF
 * drops under it (hive.operation_stage_release, DROP TABLE ... CASCADE in another
 * session) is not an error for the next attach:
 *
 *   1. stage_shared_batch over a range the stage covers, and a batch read from the
 *      stage by btracker_prefetch_operations once btracker_detach_haf_stage ends it,
 *      leave no staged_operations_* view in the session's pg_temp;
 *   2. a batch leaves the view over chunk A (as a connection that does not drop it
 *      would); a real second connection, opened from BTRACKER_TEST_DB_URL, drops
 *      chunk A with CASCADE and holds its lock; the next batch, over chunk B, is
 *      staged without an error, from the stage or copied (skipped without the URL);
 *   3. an attach that fails with "cache lookup failed for relation" leaves the
 *      batch to btracker_prefetch_operations' copy (lock_timeout restored); any
 *      other internal error of the attach is raised.
 *
 * Runs against a test double of hive.app_attach_staged_operations that attaches
 * two committed chunk tables of this test; skipped when the installed HAF has the
 * function (staged_op_types.sql covers reading the stage).
 *
 * Expects psql variable `schema` (the application schema, also its context name)
 * and a synced schema. Run under `psql -v ON_ERROR_STOP=on`.
 */

\set ON_ERROR_STOP on
SELECT set_config('btracker_test.schema', :'schema', false);
SET search_path TO :"schema", public;

SELECT NOT EXISTS (SELECT FROM pg_proc WHERE pronamespace = 'hive'::REGNAMESPACE AND proname = 'app_attach_staged_operations') AS stage_double,
       NOT EXISTS (SELECT FROM pg_proc WHERE pronamespace = 'hive'::REGNAMESPACE AND proname = 'operation_stage_op_types') AS types_double \gset
\if :stage_double

SET ROLE btracker_owner;
DROP TABLE IF EXISTS btracker_test_stage_chunk_a, btracker_test_stage_chunk_b;
CREATE TABLE btracker_test_stage_chunk_a AS
SELECT o.id, o.block_num, o.trx_in_block, o.op_pos, o.op_type_id, o.custom_json_type_id, o.body_value, NULL::TIMESTAMP AS created_at
FROM operations_view o WHERE o.block_num BETWEEN 1001 AND 1100;
CREATE TABLE btracker_test_stage_chunk_b AS
SELECT o.id, o.block_num, o.trx_in_block, o.op_pos, o.op_type_id, o.custom_json_type_id, o.body_value, NULL::TIMESTAMP AS created_at
FROM operations_view o WHERE o.block_num BETWEEN 1101 AND 1200;
RESET ROLE;

CREATE TEMP TABLE test_stage_chunks (first_block INT, last_block INT, chunk TEXT);
INSERT INTO test_stage_chunks VALUES
  (1001, 1100, format('%I.btracker_test_stage_chunk_a', :'schema')),
  (1101, 1200, format('%I.btracker_test_stage_chunk_b', :'schema'));
GRANT SELECT ON test_stage_chunks TO PUBLIC;

\if :types_double
CREATE FUNCTION hive.operation_stage_op_types()
RETURNS SMALLINT[] LANGUAGE sql STABLE
AS $double$ SELECT array_agg(t)::SMALLINT[] FROM generate_series(0, 1000) t $double$;
\endif

-- HAF's attach replaces the session's view over the chunks covering the range;
-- btracker_test.stage_error, when set, is raised as an internal error instead.
CREATE FUNCTION hive.app_attach_staged_operations(_context TEXT, _first_block INT, _last_block INT)
RETURNS REGCLASS LANGUAGE plpgsql
AS $double$
DECLARE
  __chunk TEXT;
BEGIN
  IF coalesce(current_setting('btracker_test.stage_error', true), '') <> '' THEN
    RAISE EXCEPTION USING ERRCODE = 'internal_error', MESSAGE = current_setting('btracker_test.stage_error');
  END IF;
  SELECT c.chunk INTO __chunk FROM pg_temp.test_stage_chunks c WHERE _first_block >= c.first_block AND _last_block <= c.last_block;
  IF __chunk IS NULL OR to_regclass(__chunk) IS NULL THEN
    RETURN NULL;
  END IF;
  EXECUTE format(
    'CREATE OR REPLACE TEMPORARY VIEW %I AS
     SELECT id, block_num, trx_in_block, op_pos, op_type_id, custom_json_type_id, body_value, created_at
     FROM %s WHERE block_num BETWEEN %s AND %s', 'staged_operations_' || _context, __chunk, _first_block, _last_block);
  RETURN format('pg_temp.%I', 'staged_operations_' || _context)::REGCLASS;
END
$double$;

CREATE FUNCTION pg_temp.batch_relkind()
RETURNS "char" LANGUAGE sql STABLE
AS $f$ SELECT c.relkind FROM pg_class c WHERE c.oid = to_regclass('pg_temp._btracker_ops_batch') $f$;

CREATE FUNCTION pg_temp.expect_no_stage_view(_what TEXT)
RETURNS VOID LANGUAGE plpgsql
AS $f$
DECLARE
  __left TEXT[];
BEGIN
  SELECT array_agg(c.relname::TEXT ORDER BY c.relname) INTO __left
  FROM pg_class c
  WHERE c.relnamespace = pg_my_temp_schema() AND c.relname LIKE 'staged\_operations\_%';
  IF __left IS NOT NULL THEN
    RAISE EXCEPTION '%: pg_temp still holds %', _what, __left;
  END IF;
  IF pg_temp.batch_relkind() = 'v' THEN
    RAISE EXCEPTION '%: _btracker_ops_batch is still a view', _what;
  END IF;
END
$f$;

-- A batch staged by btracker_prefetch_operations, read from the stage unless _may_copy.
CREATE FUNCTION pg_temp.stage_batch(_from INT, _to INT, _may_copy BOOLEAN, _what TEXT)
RETURNS VOID LANGUAGE plpgsql
AS $f$
BEGIN
  PERFORM btracker_prefetch_operations(_from, _to);
  IF pg_temp.batch_relkind() IS DISTINCT FROM 'v' AND NOT (_may_copy AND pg_temp.batch_relkind() = 'r') THEN
    RAISE EXCEPTION '%: blocks %..%, which the stage covers, were copied (_btracker_ops_batch of relkind %)', _what, _from, _to, pg_temp.batch_relkind();
  END IF;
  IF (SELECT count(*) FROM _btracker_ops_batch) <> (
       SELECT count(*) FROM operations_view o
       WHERE o.block_num BETWEEN _from AND _to
         AND o.op_type_id = ANY(btracker_backend.staged_op_types())
         AND (o.op_type_id <> btracker_backend.op_custom_json() OR o.custom_json_type_id = btracker_backend.custom_json_rc())) THEN
    RAISE EXCEPTION '%: _btracker_ops_batch does not hold the operations of blocks %..%', _what, _from, _to;
  END IF;
END
$f$;

-- ------------------------------------------------- 1. no view left after a batch
BEGIN;
SET LOCAL ROLE btracker_owner;
DO
$$
BEGIN
  PERFORM stage_shared_batch(1001, 1100);
  IF EXISTS (SELECT FROM shared_batch_marker m WHERE m.first_block = 1001 AND m.last_block = 1100) THEN
    RAISE EXCEPTION 'stage_shared_batch(1001, 1100) staged a slot of a range HAF''s operation stage covers';
  END IF;
  PERFORM pg_temp.expect_no_stage_view('stage_shared_batch over a range the stage covers');

  PERFORM pg_temp.stage_batch(1001, 1100, FALSE, 'a batch over chunk A');
  PERFORM btracker_detach_haf_stage();
  PERFORM pg_temp.expect_no_stage_view('a batch read from the stage, once btracker_detach_haf_stage ended it');
  RAISE NOTICE 'PASS: no staged_operations view is left after a batch read from HAF''s operation stage';
END
$$;
ROLLBACK;

-- ------------------------------------------------- 2. chunk dropped after a batch attached it
-- While the dropper holds the lock on the left-over view, the attach's replace of
-- it waits past btracker_haf_staged_operations' lock_timeout and the batch is
-- copied; either way it must hold the range's operations without an error.
\set test_db_url `echo "$BTRACKER_TEST_DB_URL"`
SELECT :'test_db_url' <> '' AS race_case \gset
\if :race_case

-- A batch that leaves the view over chunk A behind, committed.
BEGIN;
SET LOCAL ROLE btracker_owner;
SELECT pg_temp.stage_batch(1001, 1100, FALSE, 'a batch over chunk A');
COMMIT;

\setenv BTRACKER_TEST_SCHEMA :schema
\! PGAPPNAME=btracker_test_chunk_dropper PGOPTIONS="-c search_path=$BTRACKER_TEST_SCHEMA" psql "$BTRACKER_TEST_DB_URL" -X -q -c 'SET ROLE btracker_owner' -c 'BEGIN' -c 'DROP TABLE btracker_test_stage_chunk_a CASCADE' -c 'SELECT pg_sleep(5)' -c 'COMMIT' > /dev/null 2>&1 &

DO
$$
BEGIN
  FOR __i IN 1 .. 60 LOOP
    IF EXISTS (SELECT 1 FROM pg_locks l
               JOIN pg_stat_activity a ON a.pid = l.pid
               WHERE a.application_name = 'btracker_test_chunk_dropper'
                 AND l.relation = to_regclass('btracker_test_stage_chunk_a')
                 AND l.mode = 'AccessExclusiveLock' AND l.granted) THEN
      RETURN;
    END IF;
    PERFORM pg_sleep(0.5);
  END LOOP;
  RAISE EXCEPTION 'the dropping connection did not lock btracker_test_stage_chunk_a within 30 s';
END
$$;

BEGIN;
SET LOCAL ROLE btracker_owner;
DO
$$
BEGIN
  PERFORM pg_temp.stage_batch(1101, 1200, TRUE, 'the batch over chunk B after chunk A was dropped');
  RAISE NOTICE 'the batch over chunk B was %', CASE pg_temp.batch_relkind() WHEN 'v' THEN 'read from the stage' ELSE 'copied' END;
  PERFORM btracker_detach_haf_stage();
  PERFORM pg_temp.expect_no_stage_view('the batch over chunk B');
END
$$;
COMMIT;

DO
$$
BEGIN
  FOR __i IN 1 .. 60 LOOP
    IF to_regclass('btracker_test_stage_chunk_a') IS NULL THEN
      RAISE NOTICE 'PASS: the next batch is staged without an error after another session dropped the previous chunk with CASCADE';
      RETURN;
    END IF;
    PERFORM pg_sleep(0.5);
  END LOOP;
  RAISE EXCEPTION 'the dropping connection did not drop btracker_test_stage_chunk_a within 30 s';
END
$$;

\else
\echo 'SKIP: BTRACKER_TEST_DB_URL is not set; the concurrent chunk drop case did not run'
\endif

-- ------------------------------------------------- 3. the attach fails
BEGIN;
SET LOCAL ROLE btracker_owner;
DO
$$
DECLARE
  __lock_timeout TEXT := current_setting('lock_timeout');
BEGIN
  PERFORM set_config('btracker_test.stage_error', 'cache lookup failed for relation 80751809', true);
  IF btracker_haf_staged_operations(1101, 1200) IS NOT NULL THEN
    RAISE EXCEPTION 'an attach that failed with a vanished relation returned a relation';
  END IF;
  IF current_setting('lock_timeout') IS DISTINCT FROM __lock_timeout THEN
    RAISE EXCEPTION 'the failed attach left lock_timeout at % (was %)', current_setting('lock_timeout'), __lock_timeout;
  END IF;
  PERFORM btracker_prefetch_operations(1101, 1200);
  IF pg_temp.batch_relkind() IS DISTINCT FROM 'r' THEN
    RAISE EXCEPTION 'blocks 1101..1200 were not copied after the attach failed (_btracker_ops_batch of relkind %)', pg_temp.batch_relkind();
  END IF;
  PERFORM pg_temp.expect_no_stage_view('a batch whose attach failed');

  PERFORM set_config('btracker_test.stage_error', 'could not open relation with OID 1', true);
  BEGIN
    PERFORM btracker_haf_staged_operations(1101, 1200);
    RAISE EXCEPTION 'an attach failing with another internal error was not raised';
  EXCEPTION WHEN internal_error THEN
    IF SQLERRM <> 'could not open relation with OID 1' THEN
      RAISE;
    END IF;
  END;
  RAISE NOTICE 'PASS: an attach failing with a vanished relation leaves the batch to the copy; other internal errors are raised';
END
$$;
ROLLBACK;

DROP FUNCTION hive.app_attach_staged_operations(TEXT, INT, INT);
\if :types_double
DROP FUNCTION hive.operation_stage_op_types();
\endif
SET ROLE btracker_owner;
DROP TABLE IF EXISTS btracker_test_stage_chunk_a, btracker_test_stage_chunk_b;
RESET ROLE;

\else
\echo 'SKIP: the installed HAF has hive.app_attach_staged_operations; the test double could not be installed'
\endif
