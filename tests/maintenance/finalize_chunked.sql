/*
 * finalize_chunked.sql
 * ====================
 * finalize_massive_sync_before_forking_step(), one chunk per call, with massive
 * batches between the chunks (hafbe#241):
 *
 *   - the chunks run in order (key-order rewrites of both history tables,
 *     balance rollups by account range, savings rollups, freeze + marker);
 *     period_rollups_maintained() is FALSE until the last chunk and TRUE after
 *     it, the step returns TRUE until then and FALSE after, and a call after
 *     completion changes nothing;
 *   - with a small custom.btracker_rollup_backfill_chunk_rows each table's
 *     key-order rewrite takes several calls (prepare, staging by page range,
 *     truncate, copy-back by key range, tail); batches between its staging
 *     chunks and between its copy-back chunks end up in the table exactly
 *     once; a failed staging chunk and a failed truncate leave the progress and
 *     the table as they were, and the next call redoes them;
 *   - after the rewrite the history table is the same relation, still
 *     registered with the context (inheritance, shadow table, no rewind
 *     triggers while non-forking, hive_rowid sequence past every row's), with
 *     its reloptions and grants and its key index; its copied rows are in key
 *     order, the rows a batch inserted while it was staged after them; the
 *     rewrite's scratch tables are gone;
 *   - a batch between chunks maintains the rollups of the accounts already
 *     backfilled and none of the others;
 *   - a chunk that fails (a rolled-back rollup chunk, a rolled-back last chunk)
 *     leaves the progress, the rollups and the marker as they were, and the next
 *     call redoes it;
 *   - the four rollups end equal to a one-shot backfill of the whole history
 *     (its formulas, every account, both ways), and both history tables and the
 *     balances end equal to those the test began with;
 *   - the temporary key-order indexes are gone at the end;
 *   - after finalize, with the context switched to forking, a live block writes
 *     the rewritten balance history through HAF's rewind triggers, with a
 *     hive_rowid after every earlier row's, and its fork rollback removes the
 *     row again.
 *
 * Like finalize_steps_early.sql it takes the last blocks' balance and savings
 * history back and replays them as batches: two halves of the earliest blocks
 * during the key-order rewrite of account_balance_history (after its first
 * staging chunk and after its first copy-back chunk), then one after the first balance
 * rollup chunk and one after the first savings rollup chunk. The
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
    (SELECT format('%s balance<=%s saving<=%s days %s through %s, rewrite pages %s/%s truncated %s ranges %s/%s rows %s/%s',
                   p.phase, p.balance_through, p.saving_through, cardinality(p.days), p.days_through_block,
                   p.order_staged_pages, p.order_heap_pages, p.order_truncated, p.order_copied_parts, p.order_parts,
                   p.order_copied_rows, p.order_staged_rows)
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

-- What is wrong with _history's registration with the context, as HAF leaves a
-- registered table of a non-forking context: its row in hafd.registered_tables,
-- its shadow table, its inheritance of the context's base table, no rewind
-- trigger (the key-order rewrite's capture trigger aside) and, with a hive_rowid, a
-- sequence past every row's.
CREATE FUNCTION pg_temp.registration_problems(_history TEXT)
RETURNS TEXT[] LANGUAGE plpgsql AS $f$
DECLARE
  __schema TEXT := current_setting('btracker_test.schema');
  __shadow TEXT;
  __sequence TEXT;
  __last BIGINT;
  __max BIGINT;
  __p TEXT[] := '{}';
BEGIN
  SELECT rt.shadow_table_name INTO __shadow FROM hafd.registered_tables rt
  WHERE rt.origin_table_schema = __schema AND rt.origin_table_name = _history;
  IF NOT FOUND THEN
    RETURN ARRAY[format('%s is not registered', _history)];
  END IF;
  IF NOT hive.is_lite_schema() AND to_regclass(format('hafd.%I', __shadow)) IS NULL THEN
    __p := __p || format('%s has no shadow table %s', _history, __shadow);
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_inherits i JOIN hafd.contexts hc ON hc.baseclass_id = i.inhparent
                 WHERE i.inhrelid = _history::REGCLASS AND hc.name = __schema) THEN
    __p := __p || format('%s does not inherit the context''s base table', _history);
  END IF;
  IF EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = _history::REGCLASS AND NOT t.tgisinternal
             AND t.tgname <> _history || '_key_order_capture') THEN
    __p := __p || format('%s has triggers %s', _history,
      (SELECT string_agg(t.tgname, ', ') FROM pg_trigger t WHERE t.tgrelid = _history::REGCLASS AND NOT t.tgisinternal));
  END IF;
  IF EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = _history::REGCLASS AND a.attname = 'hive_rowid' AND NOT a.attisdropped) THEN
    __sequence := pg_get_serial_sequence(format('%I.%I', __schema, _history), 'hive_rowid');
    IF __sequence IS NULL THEN
      __p := __p || format('%s.hive_rowid has no sequence', _history);
    ELSE
      EXECUTE format('SELECT last_value FROM %s', __sequence) INTO __last;
      EXECUTE format('SELECT max(hive_rowid) FROM %I', _history) INTO __max;
      IF __last < COALESCE(__max, 0) THEN
        __p := __p || format('%s: sequence %s at %s, behind hive_rowid %s', _history, __sequence, __last, __max);
      END IF;
    END IF;
  END IF;
  RETURN __p;
END
$f$;

-- What is wrong with _history right after its key-order rewrite: another
-- relation than before, its registration, its key index, the rewrite's scratch
-- tables, its reloptions and grants against t_relation_before, and the
-- physical order: rows of blocks before _tail_from in key order, the rows a
-- batch inserted while the table was staged (blocks _tail_from.._tail_to) after
-- them.
CREATE FUNCTION pg_temp.rewritten_problems(_history TEXT, _tail_from INT, _tail_to INT)
RETURNS TEXT[] LANGUAGE plpgsql AS $f$
DECLARE
  __backward BIGINT;
  __old_rows BIGINT;
  __last_old_page BIGINT;
  __first_tail_page BIGINT;
  __p TEXT[] := pg_temp.registration_problems(_history);
BEGIN
  IF _history::REGCLASS::OID IS DISTINCT FROM (SELECT b.oid FROM t_relation_before b WHERE b.relname = _history) THEN
    __p := __p || format('%s is another relation than before', _history);
  END IF;
  IF (SELECT i.indrelid FROM pg_index i WHERE i.indexrelid = to_regclass(_history || '_key_order_tmp_idx')) IS DISTINCT FROM _history::REGCLASS THEN
    __p := __p || format('%s has no key index', _history);
  END IF;
  IF to_regclass(_history || '_key_order_tail') IS NOT NULL OR to_regclass(_history || '_key_order_staging') IS NOT NULL
     OR EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = _history::REGCLASS AND t.tgname = _history || '_key_order_capture') THEN
    __p := __p || format('the key-order rewrite of %s left its tail, staging or capture trigger', _history);
  END IF;
  IF (SELECT format('%s %s', c.reloptions, (SELECT array_agg(a::TEXT ORDER BY a::TEXT) FROM unnest(c.relacl) a))
      FROM pg_class c WHERE c.oid = _history::REGCLASS)
     IS DISTINCT FROM (SELECT format('%s %s', b.reloptions, (SELECT array_agg(a::TEXT ORDER BY a::TEXT) FROM unnest(b.acl) a))
                       FROM t_relation_before b WHERE b.relname = _history) THEN
    __p := __p || format('%s has reloptions and grants %s, had %s', _history,
      (SELECT format('%s %s', c.reloptions, c.relacl) FROM pg_class c WHERE c.oid = _history::REGCLASS),
      (SELECT format('%s %s', b.reloptions, b.acl) FROM t_relation_before b WHERE b.relname = _history));
  END IF;

  EXECUTE format($q$
    SELECT count(*) FILTER (WHERE s.page < s.prev_page), count(*), max(s.page)
    FROM (SELECT (h.ctid::TEXT::POINT)[0] AS page,
                 lag((h.ctid::TEXT::POINT)[0]) OVER (ORDER BY h.account, h.nai, h.balance_seq_no) AS prev_page
          FROM %I h WHERE hafd.operation_id_to_block_num(h.source_op) < $1) s
    $q$, _history) INTO __backward, __old_rows, __last_old_page USING _tail_from;
  EXECUTE format($q$
    SELECT min((h.ctid::TEXT::POINT)[0]) FROM %I h
    WHERE hafd.operation_id_to_block_num(h.source_op) BETWEEN $1 AND $2
    $q$, _history) INTO __first_tail_page USING _tail_from, _tail_to;
  IF __old_rows = 0 OR __backward > 0 THEN
    __p := __p || format('%s: %s of %s rows before block %s lie on an earlier page than the row before them in key order',
      _history, __backward, __old_rows, _tail_from);
  END IF;
  IF __first_tail_page < __last_old_page THEN
    __p := __p || format('%s: a row inserted while it was staged lies on page %s, before the copied rows'' last page %s',
      _history, __first_tail_page, __last_old_page);
  END IF;
  RETURN __p;
END
$f$;

-- The history tables and balances against those the test began with
-- (t_history_before, t_balances_before), both ways; hive_rowid aside, which a
-- replayed row gets anew.
CREATE FUNCTION pg_temp.content_mismatches()
RETURNS TEXT[] LANGUAGE plpgsql AS $f$
DECLARE
  __n BIGINT;
  __sample TEXT;
  __m TEXT[] := '{}';
BEGIN
  WITH have AS (
    SELECT 'balance' AS kind, account, nai, op_type_id, balance, balance_seq_no, source_op FROM account_balance_history
    UNION ALL
    SELECT 'saving', account, nai, op_type_id, balance, balance_seq_no, source_op FROM account_savings_history
  ),
  diff AS (
    SELECT 'have ' || h::TEXT AS r FROM (SELECT * FROM have EXCEPT ALL SELECT * FROM t_history_before) h
    UNION ALL
    SELECT 'want ' || w::TEXT FROM (SELECT * FROM t_history_before EXCEPT ALL SELECT * FROM have) w
  )
  SELECT (SELECT count(*) FROM diff), (SELECT string_agg(r, ' | ') FROM (SELECT r FROM diff ORDER BY r LIMIT 4) s)
  INTO __n, __sample;
  IF __n > 0 THEN
    __m := __m || format('history: %s rows differ from those the test began with: %s', __n, __sample);
  END IF;

  WITH have AS (
    SELECT 'balance' AS kind, account, nai, balance, balance_change_count, source_op FROM current_account_balances
    UNION ALL
    SELECT 'saving', account, nai, balance, balance_change_count, source_op FROM account_savings
  ),
  diff AS (
    SELECT 'have ' || h::TEXT AS r FROM (SELECT * FROM have EXCEPT ALL SELECT * FROM t_balances_before) h
    UNION ALL
    SELECT 'want ' || w::TEXT FROM (SELECT * FROM t_balances_before EXCEPT ALL SELECT * FROM have) w
  )
  SELECT (SELECT count(*) FROM diff), (SELECT string_agg(r, ' | ') FROM (SELECT r FROM diff ORDER BY r LIMIT 4) s)
  INTO __n, __sample;
  IF __n > 0 THEN
    __m := __m || format('balances: %s rows differ from those the test began with: %s', __n, __sample);
  END IF;
  RETURN __m;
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

CREATE TEMP TABLE t_range (order_from INT, order_mid INT, from_block INT, mid_block INT, to_block INT) ON COMMIT DROP;
CREATE TEMP TABLE t_taken (kind TEXT, account INT, block INT) ON COMMIT DROP;
CREATE TEMP TABLE t_history_before ON COMMIT DROP AS
SELECT 'balance' AS kind, account, nai, op_type_id, balance, balance_seq_no, source_op FROM account_balance_history
UNION ALL
SELECT 'saving', account, nai, op_type_id, balance, balance_seq_no, source_op FROM account_savings_history;
CREATE TEMP TABLE t_balances_before ON COMMIT DROP AS
SELECT 'balance' AS kind, account, nai, balance, balance_change_count, source_op FROM current_account_balances
UNION ALL
SELECT 'saving', account, nai, balance, balance_change_count, source_op FROM account_savings;
CREATE TEMP TABLE t_relation_before ON COMMIT DROP AS
SELECT c.relname::TEXT AS relname, c.oid, c.reloptions, c.relacl AS acl FROM pg_class c
WHERE c.oid IN ('account_balance_history'::REGCLASS, 'account_savings_history'::REGCLASS);

-- Take the last blocks back and lay the schema out as massive sync leaves it.
DO
$$
DECLARE
  __schema TEXT := current_setting('btracker_test.schema');
  __to INT := hive.app_get_current_block_num(__schema);
  __from INT;
  __savings_from INT;
  __order_from INT;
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
  -- And the 200 balance changes before those, replayed during the key-order copy.
  SELECT min(b) INTO __order_from FROM (
    SELECT hafd.operation_id_to_block_num(h.source_op) AS b FROM account_balance_history h
    WHERE hafd.operation_id_to_block_num(h.source_op) < __from
    ORDER BY h.source_op DESC LIMIT 200) s;
  IF __order_from IS NULL THEN
    RAISE EXCEPTION 'no balance history before block %: the copy under batches is untested', __from;
  END IF;

  INSERT INTO t_taken
  SELECT 'balance', h.account, hafd.operation_id_to_block_num(h.source_op) FROM account_balance_history h
  WHERE hafd.operation_id_to_block_num(h.source_op) >= __order_from
  UNION ALL
  SELECT 'saving', h.account, hafd.operation_id_to_block_num(h.source_op) FROM account_savings_history h
  WHERE hafd.operation_id_to_block_num(h.source_op) >= __order_from;

  -- Each pair of batches splits at the median taken-back balance change of its blocks.
  INSERT INTO t_range
  SELECT __order_from,
         percentile_disc(0.5) WITHIN GROUP (ORDER BY t.block) FILTER (WHERE t.block < __from),
         __from,
         percentile_disc(0.5) WITHIN GROUP (ORDER BY t.block) FILTER (WHERE t.block >= __from),
         __to
  FROM t_taken t WHERE t.kind = 'balance';
  RAISE NOTICE 'batches %', (SELECT format('%s..%s and %s..%s during the copy, %s..%s and %s..%s after it',
    order_from, order_mid, order_mid + 1, from_block - 1, from_block, mid_block, mid_block + 1, to_block) FROM t_range);

  DELETE FROM account_balance_history h WHERE hafd.operation_id_to_block_num(h.source_op) >= __order_from;
  DELETE FROM account_savings_history h WHERE hafd.operation_id_to_block_num(h.source_op) >= __order_from;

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
  WHERE o.block_num BETWEEN __order_from AND __to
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

-- The key-order rewrite of account_balance_history, a chunk per call, with the
-- earliest taken-back blocks replayed as two batches between its chunks: one
-- between staging chunks, one between copy-back chunks. A failed staging chunk
-- and a failed truncate are rolled back and redone.
DO
$$
DECLARE
  __order_from INT := (SELECT order_from FROM t_range);
  __order_mid INT := (SELECT order_mid FROM t_range);
  __from INT := (SELECT from_block FROM t_range);
  __calls INT := 0;
  __progress TEXT;
  __rows BIGINT;
  __tail BIGINT;
  __m TEXT[];
BEGIN
  -- About four staging and four copy-back chunks.
  PERFORM set_config('custom.btracker_rollup_backfill_chunk_rows',
    GREATEST((SELECT count(*) FROM account_balance_history) / 4, 1)::TEXT, true);

  -- The step in a statement of its own: the checks are STABLE and would read
  -- the snapshot of a statement begun before it.
  PERFORM pg_temp.step();
  __calls := __calls + 1;
  IF pg_temp.phase() <> 'order_balance_history' OR to_regclass('account_balance_history_key_order_tail') IS NULL
     OR (SELECT p.order_parts < 2 OR p.order_staged_pages <> 0 FROM period_rollups_backfill_progress p) THEN
    RAISE EXCEPTION 'the first chunk did not prepare a key-order rewrite in several key ranges (progress %)', pg_temp.progress();
  END IF;
  PERFORM pg_temp.step();
  __calls := __calls + 1;
  IF (SELECT p.order_staged_pages = 0 OR p.order_staged_pages >= p.order_heap_pages FROM period_rollups_backfill_progress p) THEN
    RAISE EXCEPTION 'the second chunk did not stage part of account_balance_history (progress %)', pg_temp.progress();
  END IF;

  PERFORM pg_temp.batch(__order_from, __order_mid);
  SELECT count(*) INTO __tail FROM account_balance_history_key_order_tail;
  IF __tail = 0 OR __tail <> (SELECT count(*) FROM account_balance_history h
                              WHERE hafd.operation_id_to_block_num(h.source_op) BETWEEN __order_from AND __order_mid) THEN
    RAISE EXCEPTION 'the batch between staging chunks put % rows into the tail', __tail;
  END IF;

  __progress := pg_temp.progress();
  BEGIN
    PERFORM pg_temp.step();
    IF pg_temp.progress() = __progress THEN
      RAISE EXCEPTION 'the staging chunk recorded no progress';
    END IF;
    RAISE EXCEPTION USING ERRCODE = 'P0099', MESSAGE = 'roll the chunk back';
  EXCEPTION WHEN SQLSTATE 'P0099' THEN
    NULL;
  END;
  IF pg_temp.progress() <> __progress THEN
    RAISE EXCEPTION 'a failed staging chunk left progress % (was %)', pg_temp.progress(), __progress;
  END IF;

  WHILE (SELECT p.order_staged_pages < p.order_heap_pages FROM period_rollups_backfill_progress p) LOOP
    PERFORM pg_temp.step();
    __calls := __calls + 1;
  END LOOP;

  __progress := pg_temp.progress();
  SELECT count(*) INTO __rows FROM account_balance_history;
  BEGIN
    PERFORM pg_temp.step();
    IF EXISTS (SELECT 1 FROM account_balance_history) OR NOT (SELECT p.order_truncated FROM period_rollups_backfill_progress p) THEN
      RAISE EXCEPTION 'the chunk after the staging did not truncate account_balance_history (progress %)', pg_temp.progress();
    END IF;
    RAISE EXCEPTION USING ERRCODE = 'P0099', MESSAGE = 'roll the truncate back';
  EXCEPTION WHEN SQLSTATE 'P0099' THEN
    NULL;
  END;
  __m := pg_temp.registration_problems('account_balance_history');
  IF pg_temp.progress() <> __progress OR (SELECT count(*) FROM account_balance_history) <> __rows OR cardinality(__m) > 0
     OR NOT EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = 'account_balance_history'::REGCLASS AND t.tgname = 'account_balance_history_key_order_capture') THEN
    RAISE EXCEPTION 'a failed truncate left progress % (was %), % rows (were %), %', pg_temp.progress(), __progress,
      (SELECT count(*) FROM account_balance_history), __rows, array_to_string(__m, '; ');
  END IF;

  -- The truncate and the first copy-back chunk, then a batch, which goes into
  -- the table itself.
  WHILE (SELECT p.order_copied_parts = 0 FROM period_rollups_backfill_progress p) LOOP
    PERFORM pg_temp.step();
    __calls := __calls + 1;
  END LOOP;
  IF __order_mid < __from - 1 THEN
    PERFORM pg_temp.batch(__order_mid + 1, __from - 1);
    IF (SELECT count(*) FROM account_balance_history_key_order_tail) <> __tail
       OR NOT EXISTS (SELECT 1 FROM account_balance_history h WHERE hafd.operation_id_to_block_num(h.source_op) BETWEEN __order_mid + 1 AND __from - 1) THEN
      RAISE EXCEPTION 'the batch between copy-back chunks did not write account_balance_history itself';
    END IF;
  END IF;

  WHILE pg_temp.phase() = 'order_balance_history' LOOP
    PERFORM pg_temp.step();
    __calls := __calls + 1;
  END LOOP;
  IF pg_temp.phase() <> 'order_savings_history' THEN
    RAISE EXCEPTION 'the key-order rewrite of account_balance_history ended in progress %', pg_temp.progress();
  END IF;
  IF __calls < 6 THEN
    RAISE EXCEPTION 'the key-order rewrite of account_balance_history took % calls', __calls;
  END IF;
  __m := pg_temp.rewritten_problems('account_balance_history', __order_from, __order_mid);
  IF cardinality(__m) > 0 THEN
    RAISE EXCEPTION 'after the key-order rewrite: %', array_to_string(__m, '; ');
  END IF;
  IF pg_temp.rollup_counts() <> 'balance day 0, balance month 0, saving day 0, saving month 0' THEN
    RAISE EXCEPTION 'the key-order chunks wrote rollups: %', pg_temp.rollup_counts();
  END IF;
  RAISE NOTICE 'PASS: account_balance_history ordered by key in % calls, with batches between its staging and its copy-back chunks and a failed staging chunk and truncate redone; same relation, registered, in key order, the staged-time batch rows after the copied ones', __calls;
END
$$;

-- The key-order rewrite of account_savings_history.
DO
$$
DECLARE
  __calls INT := 0;
  __m TEXT[];
BEGIN
  PERFORM set_config('custom.btracker_rollup_backfill_chunk_rows',
    GREATEST((SELECT count(*) FROM account_savings_history) / 3, 1)::TEXT, true);
  WHILE pg_temp.phase() = 'order_savings_history' LOOP
    PERFORM pg_temp.step();
    __calls := __calls + 1;
  END LOOP;
  __m := pg_temp.registration_problems('account_savings_history');
  IF (SELECT i.indrelid FROM pg_index i WHERE i.indexrelid = to_regclass('account_savings_history_key_order_tmp_idx'))
     IS DISTINCT FROM 'account_savings_history'::REGCLASS THEN
    __m := __m || 'account_savings_history has no key index'::TEXT;
  END IF;
  IF 'account_savings_history'::REGCLASS::OID IS DISTINCT FROM (SELECT b.oid FROM t_relation_before b WHERE b.relname = 'account_savings_history') THEN
    __m := __m || 'account_savings_history is another relation than before'::TEXT;
  END IF;
  IF pg_temp.phase() <> 'balance_rollups' OR __calls < 4 OR cardinality(__m) > 0 THEN
    RAISE EXCEPTION 'the key-order rewrite of account_savings_history took % calls and left progress %: %',
      __calls, pg_temp.progress(), array_to_string(__m, '; ');
  END IF;
  RAISE NOTICE 'PASS: account_savings_history ordered by key in % calls, same relation, registered', __calls;
END
$$;

-- The first balance chunk, then the first batch after the rewrites.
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
  -- End the first balance chunk a third of the way through the first batch's
  -- accounts that had history before it.
  SELECT a.account INTO __split
  FROM (SELECT DISTINCT t.account FROM t_taken t
        WHERE t.kind = 'balance' AND t.block BETWEEN __from AND __mid
          AND EXISTS (SELECT 1 FROM account_balance_history h WHERE h.account = t.account)) a
  ORDER BY a.account
  OFFSET (SELECT count(DISTINCT t.account) / 3 FROM t_taken t WHERE t.kind = 'balance' AND t.block BETWEEN __from AND __mid) LIMIT 1;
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
  FROM t_taken t WHERE t.kind = 'balance' AND t.block BETWEEN __from AND __mid;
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
             || pg_temp.rollup_mismatches('account_savings_history', 'saving_history_by_month', 'month')
             || pg_temp.content_mismatches();
  IF cardinality(__m) > 0 THEN
    RAISE EXCEPTION 'the chunked finalize with batches between chunks differs from a one-shot one: %', array_to_string(__m, '; ');
  END IF;
  RAISE NOTICE 'PASS: the chunked finalize with batches between chunks leaves the history and balances the test began with and rollups equal to a one-shot backfill (%)', pg_temp.rollup_counts();
END
$$;

-- After finalize, a live block in fork mode writes the rewritten balance
-- history through HAF's rewind triggers, and its fork rollback removes the row.
DO
$$
DECLARE
  __schema CONSTANT TEXT := current_setting('btracker_test.schema');
  __block CONSTANT INT := hive.app_get_current_block_num(current_setting('btracker_test.schema'));
  __op BIGINT := hafd.operation_id(__block, 10000);
  __producer TEXT;
  __rows BIGINT;
  __max_rowid BIGINT;
  __rowid BIGINT;
BEGIN
  IF hive.is_lite_mode() THEN
    RAISE NOTICE 'SKIP: fork-mode block after finalize: HAF runs in lite mode, which has no forking contexts';
    RETURN;
  END IF;
  SET LOCAL ROLE btracker_owner;
  PERFORM hive.app_context_set_forking(__schema);
  RESET ROLE;
  IF NOT EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = 'account_balance_history'::REGCLASS AND NOT t.tgisinternal) THEN
    RAISE EXCEPTION 'the forking context has no rewind triggers on the rewritten account_balance_history';
  END IF;

  SELECT av.name INTO __producer
  FROM current_account_balances cab JOIN hive.accounts_view av ON av.id = cab.account
  WHERE cab.nai = 37 AND cab.balance > 0
  ORDER BY cab.account LIMIT 1;
  SELECT count(*), max(h.hive_rowid) INTO __rows, __max_rowid FROM account_balance_history h;

  -- An operation past the block's own ones, so its id sorts after them.
  PERFORM btracker_detach_haf_stage();
  DROP TABLE IF EXISTS pg_temp._btracker_ops_batch;
  CREATE TEMP TABLE _btracker_ops_batch ON COMMIT DROP AS
  SELECT __op AS id, __block AS block_num, 0::SMALLINT AS trx_in_block, 10000 AS op_pos, ot.id AS op_type_id,
         jsonb_build_object('producer', __producer,
           'vesting_shares', jsonb_build_object('amount', '1000', 'precision', 6, 'nai', '@@000000037')) AS body_value,
         NULL::INT AS custom_json_type_id
  FROM hafd.operation_types ot WHERE ot.name = 'hive::protocol::producer_reward_operation';
  PERFORM btracker_backend.prefetch_account_clears(__block, __block, 1);
  PERFORM process_block_range_balances(__block, __block);

  SELECT h.hive_rowid INTO __rowid FROM account_balance_history h WHERE h.source_op = __op;
  IF __rowid IS NULL OR __rowid <= __max_rowid THEN
    RAISE EXCEPTION 'the live block wrote balance history row % with hive_rowid %, earlier rows up to %', __op, __rowid, __max_rowid;
  END IF;

  PERFORM hive.context_back_from_fork(__schema, __block - 1);
  IF EXISTS (SELECT 1 FROM account_balance_history h WHERE h.source_op = __op)
     OR (SELECT count(*) FROM account_balance_history) <> __rows THEN
    RAISE EXCEPTION 'the fork rollback left the live block''s balance history (% rows, % before)',
      (SELECT count(*) FROM account_balance_history), __rows;
  END IF;
  RAISE NOTICE 'PASS: a fork-mode block after finalize writes the rewritten balance history (hive_rowid % after %) and its rollback removes it', __rowid, __max_rowid;
END
$$;
ROLLBACK;
