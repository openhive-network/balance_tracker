/*
 * batch_view_vanished.sql
 * =======================
 * A temp view _btracker_ops_batch / _btracker_clears_batch that another session
 * drops (HAF dropping a stage chunk with CASCADE, hive.operation_stage_release)
 * is not an error for the batch functions:
 *
 *   - attach_shared_batch succeeds when the views are dropped while it waits to
 *     drop them (a real second connection, opened from BTRACKER_TEST_DB_URL,
 *     drops their source table with CASCADE and holds its lock; skipped without
 *     the URL);
 *   - detach_shared_batch succeeds when the views are already gone.
 *
 * Expects psql variable `schema` (the application schema, also its context name)
 * and a synced schema. Run under `psql -v ON_ERROR_STOP=on`.
 */

\set ON_ERROR_STOP on
SELECT set_config('btracker_test.schema', :'schema', false);
SET search_path TO :"schema", public;
SET ROLE btracker_owner;

CREATE FUNCTION pg_temp.attach_test_slot()
RETURNS VOID LANGUAGE plpgsql
AS $f$
BEGIN
  DELETE FROM shared_batch_marker;
  INSERT INTO shared_batch_marker (slot, first_block, last_block) VALUES (0, 1, 2);
  IF NOT attach_shared_batch(1, 2) THEN
    RAISE EXCEPTION 'attach_shared_batch(1, 2) found no slot holding blocks 1..2';
  END IF;
  IF (SELECT array_agg(DISTINCT r.relname ORDER BY r.relname)
      FROM pg_depend d
      JOIN pg_rewrite w ON w.oid = d.objid
      JOIN pg_class r ON r.oid = d.refobjid
      WHERE d.classid = 'pg_rewrite'::REGCLASS AND d.refobjid <> w.ev_class
        AND w.ev_class IN ('pg_temp._btracker_ops_batch'::REGCLASS, 'pg_temp._btracker_clears_batch'::REGCLASS))
     IS DISTINCT FROM ARRAY['shared_batch_clears_0', 'shared_batch_ops_0']::NAME[] THEN
    RAISE EXCEPTION 'attach_shared_batch(1, 2) did not make the batch views read slot 0';
  END IF;
END
$f$;

-- ------------------------------------------------- 1. dropped while attach waits
\set test_db_url `echo "$BTRACKER_TEST_DB_URL"`
SELECT :'test_db_url' <> '' AS race_case \gset
\if :race_case

DROP TABLE IF EXISTS btracker_test_vanishing_source;
CREATE TABLE btracker_test_vanishing_source (id BIGINT);
CREATE TEMP VIEW _btracker_ops_batch AS SELECT * FROM btracker_test_vanishing_source;
CREATE TEMP VIEW _btracker_clears_batch AS SELECT * FROM btracker_test_vanishing_source;

\setenv BTRACKER_TEST_SCHEMA :schema
\! PGAPPNAME=btracker_test_view_dropper PGOPTIONS="-c search_path=$BTRACKER_TEST_SCHEMA" psql "$BTRACKER_TEST_DB_URL" -X -q -c 'SET ROLE btracker_owner' -c 'BEGIN' -c 'DROP TABLE btracker_test_vanishing_source CASCADE' -c 'SELECT pg_sleep(5)' -c 'COMMIT' > /dev/null 2>&1 &

-- The dropper's uncommitted DROP leaves the views visible here, so
-- btracker_reset_batch_table finds them and its DROP waits for the dropper's lock.
DO
$$
BEGIN
  FOR __i IN 1 .. 60 LOOP
    IF EXISTS (SELECT 1 FROM pg_locks l
               JOIN pg_stat_activity a ON a.pid = l.pid
               WHERE a.application_name = 'btracker_test_view_dropper'
                 AND l.relation = to_regclass('btracker_test_vanishing_source')
                 AND l.mode = 'AccessExclusiveLock' AND l.granted) THEN
      RETURN;
    END IF;
    PERFORM pg_sleep(0.5);
  END LOOP;
  RAISE EXCEPTION 'the dropping connection did not lock btracker_test_vanishing_source within 30 s';
END
$$;

BEGIN;
SELECT pg_temp.attach_test_slot();
DO
$$
BEGIN
  IF to_regclass('btracker_test_vanishing_source') IS NOT NULL THEN
    RAISE EXCEPTION 'attach_shared_batch returned before the dropping connection committed';
  END IF;
  RAISE NOTICE 'PASS: attach_shared_batch succeeds when another session drops the batch views while it waits';
END
$$;
ROLLBACK;

\else
\echo 'SKIP: BTRACKER_TEST_DB_URL is not set; the concurrent drop case did not run'
\endif

-- ------------------------------------------------- 2. detach after they vanished
BEGIN;
SELECT pg_temp.attach_test_slot();
DROP VIEW pg_temp._btracker_ops_batch;
DROP VIEW pg_temp._btracker_clears_batch;
SELECT detach_shared_batch();
DO
$$
BEGIN
  IF to_regclass('pg_temp._btracker_ops_batch') IS NOT NULL OR to_regclass('pg_temp._btracker_clears_batch') IS NOT NULL THEN
    RAISE EXCEPTION 'detach_shared_batch left a batch view';
  END IF;
  RAISE NOTICE 'PASS: detach_shared_batch succeeds when the batch views are already gone';
END
$$;
ROLLBACK;

DROP TABLE IF EXISTS btracker_test_vanishing_source;
