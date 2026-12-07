/*
 * finalize_chunked.sql
 * ====================
 * finalize_massive_sync_before_forking_step(), one chunk per call, with massive
 * batches between the chunks (hafbe#241):
 *
 *   - the chunks run in order (key-order rewrites, balance rollups by account
 *     range, savings rollups, freeze + marker); period_rollups_maintained() is
 *     FALSE until the last chunk and TRUE after it, the step returns TRUE until
 *     then and FALSE after, and a call after completion changes nothing;
 *   - a batch between chunks maintains the rollups of the accounts already
 *     backfilled and none of the others;
 *   - a chunk that fails (a rolled-back rollup chunk, a rolled-back last chunk)
 *     leaves the progress, the rollups and the marker as they were, and the next
 *     call redoes it;
 *   - the four rollups end equal to a one-shot backfill of the whole history
 *     (its formulas, every account, both ways);
 *   - the temporary key-order indexes are gone at the end.
 *
 * Like finalize_steps_early.sql it takes the last blocks' balance and savings
 * history back and replays them as two batches: the first after the first
 * balance rollup chunk, the second after the first savings rollup chunk. The
 * first chunk of each kind is sized (custom.btracker_rollup_backfill_chunk_rows)
 * to end at an account of the batch, so the batch touches accounts on both sides
 * of the cursor. Everything runs in one transaction that is rolled back, so "the
 * next transaction" is the next statement and "a crash" is a rolled-back
 * subtransaction; the progress is a table row, which is all a later transaction
 * would read.
 *
 * Expects psql variable `schema` (the application schema, also its context name)
 * and a synced, finalized schema. Run under `psql -v ON_ERROR_STOP=on`.
 */

\set ON_ERROR_STOP on
SELECT set_config('btracker_test.schema', :'schema', false);
SET search_path TO :"schema", public;

CREATE FUNCTION pg_temp.rollup_counts()
RETURNS TEXT LANGUAGE sql STABLE AS $f$
  SELECT format('balance day %s, balance month %s, saving day %s, saving month %s',
    (SELECT count(*) FROM balance_history_by_day), (SELECT count(*) FROM balance_history_by_month),
    (SELECT count(*) FROM saving_history_by_day), (SELECT count(*) FROM saving_history_by_month))
$f$;

CREATE FUNCTION pg_temp.progress()
RETURNS TEXT LANGUAGE sql STABLE AS $f$
  SELECT COALESCE(
    (SELECT format('%s balance<=%s saving<=%s days %s through %s', p.phase, p.balance_through, p.saving_through,
                   cardinality(p.days), p.days_through_block)
     FROM period_rollups_backfill_progress p),
    'none')
$f$;

CREATE FUNCTION pg_temp.phase()
RETURNS TEXT LANGUAGE sql STABLE AS $f$
  SELECT COALESCE((SELECT p.phase FROM period_rollups_backfill_progress p), 'none')
$f$;

-- One step, as one committed transaction of the embedding application would run
-- it: the marker exists exactly when the step says nothing is left.
CREATE FUNCTION pg_temp.step()
RETURNS BOOLEAN LANGUAGE plpgsql AS $f$
DECLARE
  __more BOOLEAN;
BEGIN
  IF period_rollups_maintained() THEN
    RAISE EXCEPTION 'the rollups are maintained before the last chunk (progress %)', pg_temp.progress();
  END IF;
  __more := finalize_massive_sync_before_forking_step(current_setting('btracker_test.schema'));
  IF __more = period_rollups_maintained() THEN
    RAISE EXCEPTION 'the step returned % with period_rollups_maintained() %, progress %', __more, period_rollups_maintained(), pg_temp.progress();
  END IF;
  RETURN __more;
END
$f$;

-- A massive batch of the balance and savings processors.
CREATE FUNCTION pg_temp.batch(_from INT, _to INT)
RETURNS VOID LANGUAGE plpgsql AS $f$
BEGIN
  PERFORM btracker_prefetch_operations(_from, _to);
  PERFORM process_block_range_balances(_from, _to);
  PERFORM process_block_range_savings(_from, _to);
END
$f$;

-- Size the next chunk of _history to end at account _account (which has history
-- before the taken-back blocks, so the row at that offset is its first).
CREATE FUNCTION pg_temp.chunk_until(_history TEXT, _after INT, _account INT)
RETURNS VOID LANGUAGE plpgsql AS $f$
DECLARE
  __rows BIGINT;
BEGIN
  EXECUTE format('SELECT count(*) FROM %I WHERE account > $1 AND account < $2', _history) INTO __rows USING _after, _account;
  PERFORM set_config('custom.btracker_rollup_backfill_chunk_rows', GREATEST(__rows, 1)::TEXT, true);
END
$f$;

-- A rollup against a one-shot backfill of the whole history (the formulas of
-- the backfill finalize_massive_sync_before_forking() ran before it was
-- chunked), both ways.
CREATE FUNCTION pg_temp.rollup_mismatches(_history TEXT, _rollup TEXT, _period TEXT)
RETURNS TEXT[] LANGUAGE plpgsql AS $f$
DECLARE
  __n BIGINT;
  __sample TEXT;
BEGIN
  EXECUTE format($q$
    WITH by_day AS (
      SELECT h.account, h.nai,
             (array_agg(h.source_op ORDER BY h.balance_seq_no DESC))[1] AS source_op,
             date_trunc('day', bv.created_at) AS updated_at,
             (array_agg(h.balance ORDER BY h.balance_seq_no DESC))[1] AS balance,
             MIN(h.balance) AS min_balance, MAX(h.balance) AS max_balance
      FROM %1$I h JOIN blocks_view bv ON bv.num = hafd.operation_id_to_block_num(h.source_op)
      GROUP BY h.account, h.nai, date_trunc('day', bv.created_at)
    ),
    by_month AS (
      SELECT d.account, d.nai,
             (array_agg(d.source_op ORDER BY d.updated_at DESC))[1] AS source_op,
             date_trunc('month', d.updated_at) AS updated_at,
             (array_agg(d.balance ORDER BY d.updated_at DESC))[1] AS balance,
             MIN(d.min_balance) AS min_balance, MAX(d.max_balance) AS max_balance
      FROM by_day d
      GROUP BY d.account, d.nai, date_trunc('month', d.updated_at)
    ),
    want AS (
      SELECT account, nai, source_op, updated_at, balance, min_balance, max_balance
      FROM by_day WHERE %3$L = 'day'
      UNION ALL
      SELECT account, nai, source_op, updated_at, balance, min_balance, max_balance
      FROM by_month WHERE %3$L = 'month'
    ),
    have AS (
      SELECT r.account, r.nai, r.source_op, r.updated_at, r.balance, r.min_balance, r.max_balance FROM %2$I r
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

BEGIN;
SET LOCAL custom.btracker_order_history_by_key = on;

CREATE TEMP TABLE t_range (from_block INT, mid_block INT, to_block INT) ON COMMIT DROP;
CREATE TEMP TABLE t_taken (kind TEXT, account INT, block INT) ON COMMIT DROP;

-- Take the last blocks back and lay the schema out as massive sync leaves it.
DO
$$
DECLARE
  __schema TEXT := current_setting('btracker_test.schema');
  __to INT := hive.app_get_current_block_num(__schema);
  __from INT;
  __savings_from INT;
BEGIN
  IF NOT isIndexesCreated() THEN
    RAISE EXCEPTION 'expected a finalized schema';
  END IF;

  -- The last 400 balance changes' blocks, widened to the last 20 savings changes'
  -- when that stays a batch of at most 20000 blocks.
  SELECT min(b) INTO __from FROM (
    SELECT hafd.operation_id_to_block_num(h.source_op) AS b FROM account_balance_history h
    ORDER BY h.source_op DESC LIMIT 400) s;
  SELECT min(b) INTO __savings_from FROM (
    SELECT hafd.operation_id_to_block_num(h.source_op) AS b FROM account_savings_history h
    ORDER BY h.source_op DESC LIMIT 20) s;
  IF __from IS NULL THEN
    RAISE EXCEPTION 'no balance history: the chunked backfill is untested';
  END IF;
  IF __savings_from IS NOT NULL AND __savings_from < __from AND __to - __savings_from < 20000 THEN
    __from := __savings_from;
  END IF;

  INSERT INTO t_taken
  SELECT 'balance', h.account, hafd.operation_id_to_block_num(h.source_op) FROM account_balance_history h
  WHERE hafd.operation_id_to_block_num(h.source_op) >= __from
  UNION ALL
  SELECT 'saving', h.account, hafd.operation_id_to_block_num(h.source_op) FROM account_savings_history h
  WHERE hafd.operation_id_to_block_num(h.source_op) >= __from;

  -- The first batch ends at the median taken-back balance change.
  INSERT INTO t_range
  SELECT __from, percentile_disc(0.5) WITHIN GROUP (ORDER BY t.block), __to FROM t_taken t WHERE t.kind = 'balance';
  RAISE NOTICE 'batches %', (SELECT format('%s..%s and %s..%s', from_block, mid_block, mid_block + 1, to_block) FROM t_range);

  DELETE FROM account_balance_history h WHERE hafd.operation_id_to_block_num(h.source_op) >= __from;
  DELETE FROM account_savings_history h WHERE hafd.operation_id_to_block_num(h.source_op) >= __from;

  DELETE FROM current_account_balances c
  WHERE c.account IN (SELECT account FROM t_taken)
    AND NOT EXISTS (SELECT 1 FROM account_balance_history h WHERE h.account = c.account AND h.nai = c.nai);
  UPDATE current_account_balances c
  SET balance = l.balance, balance_change_count = l.balance_seq_no, source_op = l.source_op
  FROM (SELECT DISTINCT ON (h.account, h.nai) h.account, h.nai, h.balance, h.balance_seq_no, h.source_op
        FROM account_balance_history h WHERE h.account IN (SELECT account FROM t_taken)
        ORDER BY h.account, h.nai, h.balance_seq_no DESC) l
  WHERE c.account = l.account AND c.nai = l.nai;

  DELETE FROM account_savings c
  WHERE c.account IN (SELECT account FROM t_taken)
    AND NOT EXISTS (SELECT 1 FROM account_savings_history h WHERE h.account = c.account AND h.nai = c.nai);
  UPDATE account_savings c
  SET balance = l.balance, balance_change_count = l.balance_seq_no, source_op = l.source_op
  FROM (SELECT DISTINCT ON (h.account, h.nai) h.account, h.nai, h.balance, h.balance_seq_no, h.source_op
        FROM account_savings_history h WHERE h.account IN (SELECT account FROM t_taken)
        ORDER BY h.account, h.nai, h.balance_seq_no DESC) l
  WHERE c.account = l.account AND c.nai = l.nai;

  DELETE FROM transfer_saving_id t
  USING operations_view o JOIN accounts_view a ON a.name = o.body_value ->> 'from'
  WHERE o.block_num BETWEEN __from AND __to
    AND o.op_type_id = btracker_backend.op_transfer_from_savings()
    AND t.account = a.id AND t.request_id = (o.body_value ->> 'request_id')::BIGINT;

  -- Non-forking, app indexes dropped, rollups empty and not backfilled, massive.
  SET LOCAL ROLE btracker_owner;
  PERFORM hive.app_context_set_non_forking(__schema);
  PERFORM hive.app_save_and_drop_indexes(__schema);
  DELETE FROM period_rollups_backfilled;
  DELETE FROM balance_history_by_day;
  DELETE FROM balance_history_by_month;
  DELETE FROM saving_history_by_day;
  DELETE FROM saving_history_by_month;
  RESET ROLE;
  UPDATE hafd.contexts SET loop.current_stage = stages[1] WHERE name = __schema;

  IF isIndexesCreated() OR hive.app_is_forking(__schema) OR period_rollups_maintained()
     OR pg_temp.phase() <> 'none' THEN
    RAISE EXCEPTION 'massive layout not reached (indexes %, forking %, rollups maintained %, progress %)',
      isIndexesCreated(), hive.app_is_forking(__schema), period_rollups_maintained(), pg_temp.progress();
  END IF;
END
$$;

-- The key-order rewrites, then the first balance chunk, then the first batch.
DO
$$
DECLARE
  __from INT := (SELECT from_block FROM t_range);
  __mid INT := (SELECT mid_block FROM t_range);
  __split INT;
  __through INT;
  __below INT;
  __above INT;
  __more BOOLEAN;
BEGIN
  -- The step in a statement of its own: the checks are STABLE and would read
  -- the snapshot of a statement begun before it.
  __more := pg_temp.step();
  IF NOT __more OR pg_temp.phase() <> 'order_savings_history'
     OR to_regclass('account_balance_history_key_order_tmp_idx') IS NULL THEN
    RAISE EXCEPTION 'the first chunk did not order account_balance_history (progress %)', pg_temp.progress();
  END IF;
  __more := pg_temp.step();
  IF NOT __more OR pg_temp.phase() <> 'balance_rollups'
     OR to_regclass('account_savings_history_key_order_tmp_idx') IS NULL THEN
    RAISE EXCEPTION 'the second chunk did not order account_savings_history (progress %)', pg_temp.progress();
  END IF;
  IF pg_temp.rollup_counts() <> 'balance day 0, balance month 0, saving day 0, saving month 0' THEN
    RAISE EXCEPTION 'the key-order chunks wrote rollups: %', pg_temp.rollup_counts();
  END IF;

  -- End the first balance chunk a third of the way through the first batch's
  -- accounts that had history before it.
  SELECT a.account INTO __split
  FROM (SELECT DISTINCT t.account FROM t_taken t
        WHERE t.kind = 'balance' AND t.block <= __mid
          AND EXISTS (SELECT 1 FROM account_balance_history h WHERE h.account = t.account)) a
  ORDER BY a.account
  OFFSET (SELECT count(DISTINCT t.account) / 3 FROM t_taken t WHERE t.kind = 'balance' AND t.block <= __mid) LIMIT 1;
  IF __split IS NULL THEN
    RAISE EXCEPTION 'the first batch has no account with earlier balance history';
  END IF;
  PERFORM pg_temp.chunk_until('account_balance_history', -1, __split);

  __more := pg_temp.step();
  IF NOT __more OR pg_temp.phase() <> 'balance_rollups' THEN
    RAISE EXCEPTION 'the first balance chunk did every account (progress %)', pg_temp.progress();
  END IF;
  __through := period_rollups_backfilled_through('balance');
  IF __through < 0 OR period_rollups_backfilled_through('saving') <> -1 THEN
    RAISE EXCEPTION 'the first balance chunk left progress %', pg_temp.progress();
  END IF;
  IF EXISTS (SELECT FROM balance_history_by_day WHERE account > __through)
     OR NOT EXISTS (SELECT FROM balance_history_by_month WHERE account <= __through) THEN
    RAISE EXCEPTION 'the first balance chunk wrote rollups outside accounts ..%', __through;
  END IF;

  PERFORM pg_temp.batch(__from, __mid);

  SELECT count(DISTINCT t.account) FILTER (WHERE t.account <= __through), count(DISTINCT t.account) FILTER (WHERE t.account > __through)
  INTO __below, __above
  FROM t_taken t WHERE t.kind = 'balance' AND t.block <= __mid;
  IF __below = 0 OR __above = 0 THEN
    RAISE EXCEPTION 'the first batch does not straddle the balance cursor %: % accounts below, % above', __through, __below, __above;
  END IF;
  IF EXISTS (SELECT FROM balance_history_by_day WHERE account > __through)
     OR EXISTS (SELECT FROM balance_history_by_month WHERE account > __through)
     OR EXISTS (SELECT FROM saving_history_by_day) OR EXISTS (SELECT FROM saving_history_by_month) THEN
    RAISE EXCEPTION 'the batch maintained rollups of accounts the backfill has not reached (balance cursor %)', __through;
  END IF;
  RAISE NOTICE 'PASS: a batch between chunks maintains only the backfilled accounts'' rollups (% accounts up to %, % above)', __below, __through, __above;
END
$$;

-- A failed balance chunk rolls back to its start; the next call redoes it.
DO
$$
DECLARE
  __progress TEXT;
  __counts TEXT;
BEGIN
  PERFORM set_config('custom.btracker_rollup_backfill_chunk_rows',
    GREATEST((SELECT count(*) FROM account_balance_history WHERE account > period_rollups_backfilled_through('balance')) / 3, 1)::TEXT, true);
  __progress := pg_temp.progress();
  __counts := pg_temp.rollup_counts();
  BEGIN
    PERFORM pg_temp.step();
    IF pg_temp.progress() = __progress THEN
      RAISE EXCEPTION 'the balance chunk recorded no progress';
    END IF;
    RAISE EXCEPTION USING ERRCODE = 'P0099', MESSAGE = 'roll the chunk back';
  EXCEPTION WHEN SQLSTATE 'P0099' THEN
    NULL;
  END;
  IF pg_temp.progress() <> __progress OR pg_temp.rollup_counts() <> __counts THEN
    RAISE EXCEPTION 'a failed chunk left progress % (was %), rollups % (was %)', pg_temp.progress(), __progress, pg_temp.rollup_counts(), __counts;
  END IF;

  WHILE pg_temp.phase() = 'balance_rollups' LOOP
    PERFORM pg_temp.step();
  END LOOP;
  IF pg_temp.phase() <> 'saving_rollups' OR to_regclass('account_balance_history_key_order_tmp_idx') IS NOT NULL
     OR period_rollups_backfilled_through('balance') <> 2147483647 THEN
    RAISE EXCEPTION 'the last balance chunk left progress %, its index %', pg_temp.progress(), to_regclass('account_balance_history_key_order_tmp_idx');
  END IF;
  RAISE NOTICE 'PASS: a failed rollup chunk leaves progress and rollups as they were and is redone';
END
$$;

-- The first savings chunk, then the second batch.
DO
$$
DECLARE
  __mid INT := (SELECT mid_block FROM t_range);
  __to INT := (SELECT to_block FROM t_range);
  __split INT;
  __through INT;
  __below INT;
  __above INT;
BEGIN
  SELECT a.account INTO __split
  FROM (SELECT DISTINCT t.account FROM t_taken t
        WHERE t.kind = 'saving' AND t.block > __mid
          AND EXISTS (SELECT 1 FROM account_savings_history h WHERE h.account = t.account)) a
  ORDER BY a.account
  OFFSET (SELECT count(DISTINCT t.account) / 3 FROM t_taken t WHERE t.kind = 'saving' AND t.block > __mid) LIMIT 1;
  IF __split IS NOT NULL THEN
    PERFORM pg_temp.chunk_until('account_savings_history', -1, __split);
  ELSE
    PERFORM set_config('custom.btracker_rollup_backfill_chunk_rows',
      GREATEST((SELECT count(*) FROM account_savings_history) / 2, 1)::TEXT, true);
  END IF;

  PERFORM pg_temp.step();
  __through := period_rollups_backfilled_through('saving');
  IF __through < 0 OR period_rollups_backfilled_through('balance') <> 2147483647 THEN
    RAISE EXCEPTION 'the first savings chunk left progress %', pg_temp.progress();
  END IF;
  IF EXISTS (SELECT FROM saving_history_by_day WHERE account > __through)
     OR EXISTS (SELECT FROM saving_history_by_month WHERE account > __through) THEN
    RAISE EXCEPTION 'the first savings chunk wrote rollups outside accounts ..%', __through;
  END IF;

  PERFORM pg_temp.batch(__mid + 1, __to);

  SELECT count(DISTINCT t.account) FILTER (WHERE t.account <= __through), count(DISTINCT t.account) FILTER (WHERE t.account > __through)
  INTO __below, __above
  FROM t_taken t WHERE t.kind = 'saving' AND t.block > __mid;
  IF EXISTS (SELECT FROM saving_history_by_day WHERE account > __through)
     OR EXISTS (SELECT FROM saving_history_by_month WHERE account > __through) THEN
    RAISE EXCEPTION 'the batch maintained savings rollups of accounts the backfill has not reached (cursor %)', __through;
  END IF;
  IF __below = 0 OR __above = 0 OR pg_temp.phase() <> 'saving_rollups' THEN
    RAISE NOTICE 'SKIP: the second batch does not straddle the savings cursor % (% accounts below, % above, progress %); the savings interleaving is compared but not exercised',
      __through, __below, __above, pg_temp.progress();
  ELSE
    RAISE NOTICE 'PASS: a batch between savings chunks maintains only the backfilled accounts'' rollups (% accounts up to %, % above)', __below, __through, __above;
  END IF;
END
$$;

-- The rest; the marker comes with the last chunk, and not with a failed one.
DO
$$
DECLARE
  __counts TEXT;
BEGIN
  WHILE pg_temp.phase() = 'saving_rollups' LOOP
    PERFORM pg_temp.step();
  END LOOP;
  IF pg_temp.phase() <> 'freeze' OR to_regclass('account_savings_history_key_order_tmp_idx') IS NOT NULL THEN
    RAISE EXCEPTION 'the last savings chunk left progress %, its index %', pg_temp.progress(), to_regclass('account_savings_history_key_order_tmp_idx');
  END IF;

  __counts := pg_temp.rollup_counts();
  BEGIN
    IF pg_temp.step() THEN
      RAISE EXCEPTION 'the last chunk left work (progress %)', pg_temp.progress();
    END IF;
    RAISE EXCEPTION USING ERRCODE = 'P0099', MESSAGE = 'roll the last chunk back';
  EXCEPTION WHEN SQLSTATE 'P0099' THEN
    NULL;
  END;
  IF period_rollups_maintained() OR pg_temp.phase() <> 'freeze' OR pg_temp.rollup_counts() <> __counts THEN
    RAISE EXCEPTION 'a failed last chunk left the marker % or progress %', period_rollups_maintained(), pg_temp.progress();
  END IF;

  IF pg_temp.step() THEN
    RAISE EXCEPTION 'the last chunk left work (progress %)', pg_temp.progress();
  END IF;
  IF (SELECT count(*) FROM period_rollups_backfilled) <> 1 OR pg_temp.phase() <> 'none' THEN
    RAISE EXCEPTION 'the last chunk left % marker rows and progress %', (SELECT count(*) FROM period_rollups_backfilled), pg_temp.progress();
  END IF;
  IF haf_has_vacuum_request_kind() AND to_regclass('history_freeze_pending') IS NULL THEN
    RAISE EXCEPTION 'the last chunk recorded no history_freeze_pending';
  END IF;

  __counts := pg_temp.rollup_counts();
  IF finalize_massive_sync_before_forking_step(current_setting('btracker_test.schema')) THEN
    RAISE EXCEPTION 'a step after completion returned TRUE';
  END IF;
  PERFORM finalize_massive_sync_before_forking(current_setting('btracker_test.schema'));
  IF pg_temp.rollup_counts() <> __counts OR (SELECT count(*) FROM period_rollups_backfilled) <> 1 THEN
    RAISE EXCEPTION 'a call after completion changed the rollups (% -> %) or the marker', __counts, pg_temp.rollup_counts();
  END IF;
  RAISE NOTICE 'PASS: the marker comes with the last chunk (not a failed one); later calls are no-ops returning FALSE';
END
$$;

-- Equal to a one-shot backfill of the whole history.
DO
$$
DECLARE
  __m TEXT[] := '{}';
BEGIN
  __m := __m || pg_temp.rollup_mismatches('account_balance_history', 'balance_history_by_day', 'day')
             || pg_temp.rollup_mismatches('account_balance_history', 'balance_history_by_month', 'month')
             || pg_temp.rollup_mismatches('account_savings_history', 'saving_history_by_day', 'day')
             || pg_temp.rollup_mismatches('account_savings_history', 'saving_history_by_month', 'month');
  IF cardinality(__m) > 0 THEN
    RAISE EXCEPTION 'the chunked backfill with batches between chunks differs from a one-shot backfill: %', array_to_string(__m, '; ');
  END IF;
  RAISE NOTICE 'PASS: the chunked backfill with batches between chunks equals a one-shot backfill (%)', pg_temp.rollup_counts();
END
$$;
ROLLBACK;
