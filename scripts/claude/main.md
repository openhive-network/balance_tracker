# Balance Tracker Architecture

## Overview

Balance Tracker extracts and indexes balance-related data from the Hive blockchain for fast querying. It processes blockchain operations in batch ranges, computes running balances, and stores both current state and full history.

## What Balances Are Tracked

| Category | Data Tracked |
|----------|--------------|
| **Liquid Balances** | HIVE, HBD, VESTS with full history |
| **Savings** | Savings balances, pending withdrawal requests |
| **Rewards** | Pending rewards (author, curation, benefactor), lifetime earned |
| **Delegations** | VESTS delegated to/received from other accounts |
| **RC Delegations** | Resource Credits delegated to/received from other accounts |
| **Power-down** | Withdrawal rates, amounts, routing rules |
| **Recurrent Transfers** | Scheduled recurring transfers |
| **Conversions** | Pending HBD↔HIVE conversions (3.5-day delay) |
| **Market Orders** | Open limit orders on internal market |
| **Escrows** | Multi-party escrow agreements |
| **Transfer Stats** | Aggregated transfer volumes (hour/day/month) |
| **Vesting Stats** | Aggregated power-up / power-down volumes (day/month) |
| **DHF Proposal Payments** | Total HBD paid per proposal and every payment |

## Directory Structure

```
btracker/
├── db/                           # Core SQL (tables, processing functions)
│   ├── btracker_app.sql          # Main schema, entry point
│   ├── order_stats_rollups.sql   # Order count rollups' creation and seed
│   └── process_*.sql             # Balance processing (10 files)
├── backend/                      # SQL helpers (read + processing)
│   ├── shared/                   # Stateless domain primitives shared by the sync-time parsers
│   │                             #   and, where relevant, the read endpoints. operation_types +
│   │                             #   nai_types are dual-use; hardfork_constants + parse_amount_object
│   │                             #   are processing-only.
│   ├── endpoint_helpers/         # Read-side API helpers
│   │   ├── shared_functions/     # Shared across endpoints (paging, views, validators, vesting_pivot, ...)
│   │   └── get_<endpoint>/       # Per-endpoint helpers (one dir per API)
│   └── operation_parsers/        # Sync-time JSONB operation parsers
├── endpoints/                    # PostgREST API
│   ├── account-balances/         # Balance query endpoints
│   ├── transfers/                # Transfer analytics
│   ├── proposals/                # DHF proposal payments
│   ├── other/                    # Utility endpoints
│   └── types/                    # OpenAPI type definitions
├── scripts/                      # Installation, CI
│   └── claude/                   # Claude documentation & tools
├── tests/                        # Test suites
│   ├── tavern/                   # API integration tests
│   ├── regression/               # Balance verification
│   └── performance/              # JMeter load tests
└── docker/                       # Docker Compose setup
```

## Database Schemas

| Schema | Role | Purpose |
|--------|------|---------|
| `btracker_app` | `btracker_owner` | Core tables and processing functions |
| `btracker_backend` | `btracker_owner` | Backend helper functions (not exposed) |
| `btracker_endpoints` | `btracker_user` | PostgREST-exposed API functions |

## Naming Conventions

- **Tables**: `current_*` for latest state, `*_history` for changes, `*_by_day/month` for aggregates
- **Functions**: `process_*` for block processing, `get_*` for queries
- **Types**: NAI identifiers (21=HIVE, 13=HBD, 37=VESTS)

## Key Files

| File | Purpose |
|------|---------|
| `db/btracker_app.sql` | Main schema, tables, `btracker_process_blocks()` entry point |
| `db/order_stats_rollups.sql` | Creates and seeds `order_stats_by_block(_group)`; installed in one transaction with `process_block_range_orders` |
| `db/process_balances.sql` | Core balance tracking (HIVE/HBD/VESTS) |
| `db/process_delegations.sql` | Delegation tracking with HF23 handling |
| `db/process_rewards.sql` | Reward tracking with recursive CTE for claims |
| `endpoints/account-balances/get_account_balances.sql` | Primary balance query endpoint |
| `scripts/install_app.sh` | Schema installation |
| `scripts/process_blocks.sh` | Main processing loop |

## Processing Architecture

### Entry Point

HAFBE calls `btracker_process_blocks(_context, _block_range, false)` for each block range:

```
HAFBE (hafbe_app.sql)
  └─> btracker_process_blocks()
      ├─ MASSIVE_PROCESSING: 10,000-block batches during initial sync
      └─ LIVE: Single blocks during continuous sync
```

### The "Squashing" Pattern

All process functions use batch processing to minimize database writes:

1. **MATERIALIZED CTEs** fetch operations from HAF's `operations_view`
2. **Window functions** compute running balances: `SUM(delta) OVER (PARTITION BY account ORDER BY op)`
3. **ROW_NUMBER() DESC** identifies the "last operation wins" for final state
4. **UPSERT** (`INSERT ... ON CONFLICT DO UPDATE`) writes atomically

**Example**: 10 balance changes → compute final balance in memory → 1 UPDATE

### Synchronization Stages

```
MASSIVE_PROCESSING (blocks 1→5M, 10K batches, synchronous_commit=OFF)
        ↓ at head block
LIVE (new blocks 1 at a time, synchronous_commit=ON)
```

HAF re-enters MASSIVE_PROCESSING whenever the app falls more than 101 blocks
behind (restart, stack switch, slow live processing), not only for the initial
sync. `finalize_massive_sync()` runs once, on the first LIVE call, and
`isIndexesCreated()` is the marker that its index restore has happened (for its own schema: it names
the schema it is installed in, so a standalone schema and hafbe_bal are told apart). Anything that is only
appropriate for the genesis replay must check that marker rather than the stage
name. Example: `btracker_process_blocks()` ANALYZEs the history tables (at most
every 10 minutes, `analyze_unless_recent()`) only while `isIndexesCreated()` is
false; the HAF vacuum request it used to make there ran as `VACUUM FULL ANALYZE`
under ACCESS EXCLUSIVE and turned each post-restart catch-up into a multi-minute
outage (#64).

### Finalization steps and the embedding contract

`finalize_massive_sync()` does three steps, each a no-op once done, in this order:

1. `finalize_massive_sync_before_forking()`: key-order rewrite of the balance and
   savings history, the backfill of the by-day/by-month balance and savings
   rollups, and the history tables' freeze request. It calls
   `finalize_massive_sync_before_forking_step()` until that returns FALSE, all in
   the caller's transaction. Done is a row in `period_rollups_backfilled`
   (unregistered, so never rewound), inserted by the last chunk: it commits and
   rolls back with it. Must run before the context is forking (haf#346).
2. `hive.app_context_set_forking()`, unless the context is already forking.
3. `finalize_massive_sync_restore_indexes()`: runs step 1 (a no-op once done) and then
   `hive.app_restore_indexes()` unless `isIndexesCreated()`.

A standalone tracker runs all three in the first LIVE block's transaction. An
application that embeds it (haf_block_explorer's `hafbe_bal`, hafbe#232) may run
step 1, then step 3, in late MASSIVE_PROCESSING iterations, each committed on its
own, and must run step 1 before switching the context to forking itself; the first
LIVE `finalize_massive_sync()` then does only what is left. Instead of step 1 in
one transaction it may call `finalize_massive_sync_before_forking_step()` once per
transaction, between its batches, until it returns FALSE (hafbe#241).

#### Chunks of `finalize_massive_sync_before_forking_step()`

Each call does one chunk, and the next phase and cursors are kept in
`period_rollups_backfill_progress` (one row while part way through, unregistered),
updated in the chunk's transaction: a failed chunk rolls back to its start, and the
next call, in any process, redoes it. The chunks, in order:

1. the key-order rewrite of `account_balance_history`, several calls
   (`order_history_table_by_key_step()`, see *Physical order* below), which leaves
   the table with a temporary `(account, nai, balance_seq_no)` index,
   `<table>_key_order_tmp_idx`;
2. the same for `account_savings_history`;
3. balance rollups, one account range per call (`backfill_period_rollups_chunk()`):
   the accounts after `balance_through` up to the one at
   `custom.btracker_rollup_backfill_chunk_rows` (default 10M) history rows on,
   found through the kept index. Their day rows come from their whole history,
   their month rows from those day rows in the same statement. The day of a row
   is looked up in a day map kept in the progress row (`day_first_blocks`/`days`,
   `width_bucket`, extended by every chunk over the blocks added since), not by
   joining `blocks_view`. The last range drops the index;
4. the same for the savings rollups (`saving_through`);
5. the freeze request (`request_history_tables_freeze()`, `history_freeze_pending`),
   the `period_rollups_backfilled` row, and the progress row deleted. The freeze
   comes last because a DROP INDEX of chunks 3-4 would wait for a running VACUUM.

Exactness between chunks (option "maintain per account"):
`period_rollups_backfilled_through(kind)` is every account once
`period_rollups_maintained()`, else the progress cursor, else -1, and
`process_block_range_balances` / `_savings` upsert the rollups of the accounts up
to it. Accounts beyond it get no rollup rows from batches; their chunk later reads
their whole history, batches' rows included. So the result equals the one-shot
backfill: it is the same formulas over the same rows, or for accounts done
earlier the per-batch upserts that LIVE also relies on. Re-aggregating what
batches touched since each chunk was rejected: it needs a watermark per chunk and
a second pass over the touched pairs. A batch reads the cursor when it starts, so
a chunk must not commit while a batch of the context runs in another transaction.

Duration on mainnet (~490M balance-history rows, 1.6M savings): a rollup chunk,
and a staging or copy-back chunk of the key-order rewrite, holds about 10M rows;
the rewrite's last chunk appends the rows batches inserted while the table was
staged. In a forking context the table is CLUSTERed in one chunk instead, which
for `account_balance_history` took 1h46m (steem-20, 2026-12-07). With
`custom.btracker_order_history_by_key` off there is no index to range on, and each
kind's rollups are one chunk that reads the whole table (the balance one about as
long as the old one-shot backfill). Every chunk logs its time.

What this relies on:

- `period_rollups_maintained()` (the marker, or `isIndexesCreated()` for an install
  finalized before the marker existed), through `period_rollups_backfilled_through()`,
  gates the rollup upserts of `process_block_range_balances` and
  `process_block_range_savings`, so from step 1's commit on every massive batch,
  serial or processor group, keeps the rollups as LIVE does (and from each rollup
  chunk's commit on, for the accounts it did). Every chunk holds an EXCLUSIVE lock
  on the marker table to commit, so `begin_parallel_range` sends a range begun later
  in that transaction to the serial path, which sees the uncommitted marker or
  progress.
- "Finalized" is "forking", not "indexes exist": `is_massive_sync_pending()` keeps an
  early-restored, non-forking context massive while HAF's own sync runs, and
  `finalize_massive_sync()` returns early only when both hold.
- `isIndexesCreated()` still decides what follows the index set: the throttled
  ANALYZE in `btracker_process_blocks()` stops at step 3 (whose restore ANALYZEs the
  tables), and the install's index-creating DO blocks build an index where the
  others exist.

`finalize_massive_sync()`, `finalize_massive_sync_before_forking()`,
`finalize_massive_sync_before_forking_step()` and
`finalize_massive_sync_restore_indexes()` are
`SECURITY DEFINER` (they run as btracker_owner). The install pins their
`search_path` to the schema they are installed in (plus `hive`, `hafd`,
`btracker_backend`, `pg_catalog`, `pg_temp` last) with `ALTER FUNCTION ... SET`
after their `CREATE OR REPLACE`, so a caller's own schema cannot shadow
`isIndexesCreated()` or a table, and `scripts/install_app.sh` revokes EXECUTE from
PUBLIC and grants it to btracker_owner (haf_block_explorer's hafbe_owner is a
member). A new SECURITY DEFINER function needs the same two steps.

### Processing while hived replays

The install opts the context into HAF's early block processing
(`hive.app_context_set_early_block_processing`, hive/haf#379; skipped with a
NOTICE on an older HAF). With hived's `psql-massive-index-policy = keep-monotonic`,
`hive.app_next_iteration` then delivers irreversible blocks while hived still
replays, before HAF has rebuilt the core indexes it defers (`massive_sync_class =
'defer'` in `hafd.indexes_constraints`). Rules for the block-processing path:

- Read operations only by block range (`operations_view WHERE block_num ...`,
  served by the `keep` indexes on `hafd.operations`). Do not read
  `hafd.account_operations` / `account_operations_view`, transactions by hash,
  blocks by producer or operations by type without a block range; if a step needs
  one, call `hive.wait_for_core_indexes()` before it.
- Account lookups by name (`accounts_view`) rely on hive/haf#381 keeping the
  `hafd.accounts` indexes.
- The stage comes from `app_next_iteration`, which compares against the
  estimated chain head, so it stays MASSIVE_PROCESSING during the replay. Near
  its end the context can still reach LIVE while HAF restores its indexes;
  `is_massive_sync_pending()` keeps processing massively then, and finalize
  waits for `haf_massive_sync_finished()` (`hive.is_instance_ready()`), unless
  the context is already forking (an embedding application switched it).

### History tables stay LOGGED through massive sync

`account_balance_history` and `account_vesting_history` are LOGGED for their
whole life. Do not set them UNLOGGED for massive sync: PostgreSQL crash recovery
empties every UNLOGGED table while the LOGGED tables and the context's current
block survive, so any backend crash during a sync (twice so far: OOM kills on a
fixture, a segfault on steem-20) cost a full uninstall and resync, while the WAL
saved on HAF's `wal_level=minimal`/`fsync=off` settings is small (hivemind
measured LOGGED-from-the-start as faster end to end, hive/hivemind#460, because
it drops the `SET LOGGED` rewrite). A crash now loses only the in-flight batch,
which the context's block position replays (#137). An install synced in part by
the older code, with the tables still UNLOGGED, is not upgraded in place:
uninstall it and sync again.

### Insert-only history tables and the visibility map

`account_balance_history` and `account_vesting_history` are insert-only;
finalize rewrites `account_balance_history` in key order (below), which leaves it
without a visibility map (every index-only scan then fetches every heap row).
Three things keep them all-visible (#69):

- `set_history_tables_insert_only_reloptions()` gives both tables a fixed
  autovacuum insert threshold, `autovacuum_freeze_min_age = 0` and a fixed
  analyze threshold. `db/btracker_app.sql` applies it when it creates the tables
  and again on every install, outside the "context already exists" early return.
- Never request a HAF vacuum of these tables: HAF runs every request as
  `VACUUM FULL ANALYZE`, a rewrite that drops the visibility map again.
- The last chunk of `finalize_massive_sync_before_forking_step()` calls
  `request_history_tables_freeze()`, which asks HAF for a `'freeze'` request
  (`VACUUM (FREEZE, ANALYZE)`, run after that chunk commits) when `hive.app_request_table_vacuum` has the
  request-kind argument of hive/haf#360, and otherwise skips it with a NOTICE.
  Until HAF has it, the first insert-triggered autovacuum after finalize builds
  the visibility map.
  `account_savings_history`, which finalize also rewrites (below), gets the same
  request.
- A VACUUM marks a page all-visible only once its rows' xmins are older than
  every snapshot it waits for. Every history row's xmin is at most the xid of
  finalize's last chunk (the massive-sync batches inserted them before it, and
  the key-order rewrite either keeps their xmins, CLUSTER, or gives them those of
  its earlier chunks, the copy-back). Right after finalize hived's background `CREATE INDEX
  CONCURRENTLY` builds hold snapshots taken while finalize ran (on steem-20,
  2026-11-18, for 1.5 hours), so HAF's freeze vacuum may complete without
  marking a page (#136). With the request kind, finalize records its own xid in
  `history_freeze_pending` (a bound for every row's xmin, found without scanning
  the tables), and
  `retry_history_tables_freeze()` (SECURITY DEFINER, after every live block)
  waits until HAF has carried out finalize's requests and `vacuum_horizon_passed()`
  says no backend of this database (or walsender), replication slot or prepared
  transaction still predates that xid. Then, if a history table has fewer than
  95% of its pages all-visible, it requests the freeze once more, and drops
  `history_freeze_pending` either way. While waiting it costs a
  `hafd.vacuum_requests` lookup per block, and once HAF ran the requests a scan
  of `pg_stat_activity` (about 0.3 ms on steem-20).

Upgrading a node finalized before this whose `account_balance_history` (or
`account_vesting_history`) has no visibility map (`relallvisible` far below
`relpages` in `pg_class`): once hived's background index builds have finished
(no `CREATE INDEX CONCURRENTLY` left in `pg_stat_activity`), run

```sql
VACUUM (FREEZE, ANALYZE, VERBOSE) hafbe_bal.account_balance_history, hafbe_bal.account_vesting_history, hafbe_bal.account_savings_history;
```

(schema `btracker_app` standalone). It takes no lock that blocks block
processing (SHARE UPDATE EXCLUSIVE); on mainnet it reads and rewrites the 31 GB
table once. VERBOSE's `removable cutoff` must be newer than the rows' `xmin`;
if it is not, a snapshot older than finalize is still held and the map stays
empty.

### Physical order of the balance and savings history

Balance-history pages read `account_balance_history` and `account_savings_history`
by `(account, nai, balance_seq_no)`, but massive sync inserts them in block order
across all accounts (about one heap page per row of a page).
The first chunks of `finalize_massive_sync_before_forking_step()` rewrite each
table in key order with `order_history_table_by_key_step()`, one bounded chunk
per call, progress in the `order_*` columns of `period_rollups_backfill_progress`:

1. prepare (`prepare_history_key_order_copy()`): `<table>_key_order_staging`,
   partitioned by key into ranges of about
   `custom.btracker_rollup_backfill_chunk_rows` rows (bounds from a
   `TABLESAMPLE SYSTEM` sample of about 10000 pages, at most 1000 ranges), and an
   AFTER INSERT statement trigger `<table>_key_order_capture` (SECURITY DEFINER)
   that copies every row inserted from then on into `<table>_key_order_tail`. The
   table's page count now is what the staging reads;
2. stage, per page range of about that many rows (TID range scan): the rows into
   the staging partitions, minus those already in the tail;
3. truncate: the capture trigger dropped, the table truncated and its key index
   `<table>_key_order_tmp_idx` created empty;
4. copy back, per staging partition in key order: its rows appended to the table
   `ORDER BY account, nai, balance_seq_no`, extending the key index at its right
   edge, and the partition dropped;
5. finish: the tail appended in key order, tail and staging dropped.

The table stays the same relation: its HAF registration (keyed by name, but also
its inheritance, hive_rowid sequence, triggers and shadow table), grants,
reloptions, column statistics, the rows' hive_rowid and the views over it,
including other applications' (on mainnet `hafsql.balances_history` reads
`hafbe_bal.account_balance_history`), are untouched. Replacing the table with a
sorted copy was rejected for that reason: such views can be neither repointed nor
recreated by btracker_owner. Copying back without staging by key range first was
rejected because the copy-back of the whole table is one transaction as long as
the CLUSTER.

Massive batches may run between the chunks: a row inserted before the truncate
reaches the table through the tail, one inserted after it goes into the table
directly, so each is in it once. The copied rows end in key order, the rows a
batch inserted during the staging after them, and rows inserted during the
copy-back between the ranges. Between the truncate and the finish the table
holds only part of its rows: massive sync never reads it (hafbe's live
processing and the API do, after finalize), but an API query in that window sees
a partial history. A failed chunk rolls back, and the next call redoes it. In a
forking context, checked before the first chunk and before the truncate (TRUNCATE
and the copy-back would go through HAF's rewind triggers into the shadow table),
the step drops a rewrite part way through and CLUSTERs the table on
`<table>_key_order_tmp_idx` in one transaction instead
(`order_history_table_by_key()`). Either way the rollup chunks range over
`<table>_key_order_tmp_idx` and the last one of the table drops it; until then
massive batches also maintain it.

Each chunk logs its rows and time (`btracker: staged pages ...`, `truncated
...`, `copied key range ...`, `appended ... rows inserted while ... was staged`,
the last with the time since the rewrite began). Transient disk: the staged rows,
up to about the table once more until the truncate. The staging partitions are
LOGGED, as they must survive a crash between chunks, so the rewrite writes about
twice the table to WAL even with `wal_level=minimal`, where the one-shot CLUSTER
wrote none. Steady-state size is unchanged.
Before it, finalize logs both tables' `pg_total_relation_size` (`btracker: history
tables to order by key: ...`), whether or not the reorder runs.
`tests/maintenance/history_physical_order.sql` checks the order after a sync, and
`tests/maintenance/finalize_chunked.sql` the chunks under batches.

On a host without that headroom, turn the reorder off before (or after a failed)
finalize; finalize then logs `btracker: custom.btracker_order_history_by_key is
off; skipped ordering ...` and continues, leaving the tables in
insertion order (correct, only slower to page); a rewrite part way through is
dropped (`drop_history_key_order_copy()`), unless the table is already truncated,
in which case it finishes. Finalize runs in the block
processor's session, possibly days after install, so set it persistently on the
database (or on the processing role with `ALTER ROLE ... SET`); it applies to
sessions opened afterwards, so restart the block processor. A placeholder setting
like this one can only be stored by a superuser (or a role granted `SET` on it):

```sql
ALTER DATABASE haf_block_log SET custom.btracker_order_history_by_key = 'off';
-- back to the default (on) afterwards:
ALTER DATABASE haf_block_log RESET custom.btracker_order_history_by_key;
```

Unset or empty means on; a value that is not a boolean makes finalize raise.
`history_key_order_enabled()` reads it.

Live blocks append new rows at the end, so recent pages of active accounts decay
back toward one page per row until the table is re-clustered; nothing re-clusters
it periodically.

Upgrading a node synced before this: it gets the order on its next full resync
(unless `custom.btracker_order_history_by_key` is off, above; check the disk
headroom for the reorder before starting one),
or with block processing stopped, by one CLUSTER per table under ACCESS
EXCLUSIVE, needing free space for a copy of the table and its indexes (the
chunked rewrite is finalize's only; the CLUSTER of `account_balance_history` at
finalize took 1h46m on mainnet, building its index included):

```sql
SET ROLE btracker_owner;
CLUSTER <schema>.account_balance_history USING idx_account_balance_history_account_seq_num_idx;
CLUSTER <schema>.account_savings_history USING idx_account_savings_history_account_seq_num_idx;
ALTER TABLE <schema>.account_balance_history SET WITHOUT CLUSTER;
ALTER TABLE <schema>.account_savings_history SET WITHOUT CLUSTER;
VACUUM (FREEZE, ANALYZE) <schema>.account_balance_history, <schema>.account_savings_history;
```

### One-off repairs of synced state

A processing fix only corrects the rows it rewrites from then on. When rows an
earlier version wrote must be corrected too, add a repair to
`db/one_off_repairs.sql`: a function returning the number of rows it changed,
listed in `run_one_off_repairs()`. `scripts/install_app.sh` calls
`run_one_off_repairs()` on every install and upgrade; it applies each repair not
yet in `one_off_repairs` and records it in the same transaction. A fresh install
records every repair with 0 rows (its tables are empty). `one_off_repairs` is not
registered with the context, so a fork rollback never re-runs a repair. A repair
that edits a registered table must skip the UPDATE or DELETE when nothing needs changing:
HAF's statement-level triggers reject any edit on a forking context that has not
processed a block yet.

| Repair | Function | Corrects |
|--------|----------|----------|
| `vesting_withdraw_rate_hf21_rounding` | `repair_vesting_withdraw_rate()` | `account_withdraws.vesting_withdraw_rate` of active power-downs, recomputed from their `withdraw_vesting` (minimum 1, rounded up from HF21) |
| `power_downs_without_vests` | `repair_power_downs_without_vests()` | ends (`vesting_withdraw_rate`, `to_withdraw`, `withdrawn` = 0) the power-down of every account with 0 VESTS, which hived ended at the payout that took its last VESTS; runs before `rc_delegation_overflow` |
| `hf_23_pending_delegation_returns` | `repair_hf_23_pending_delegation_returns()` | takes the pending delegation returns hived dropped at HF23 off each cleared account's `account_delegations.delegated_vests` and its `account_delegation_history` rows from its HF23 operation on (0 row added there); runs before `rc_delegation_overflow`, which reads `delegated_vests`; RC delegations cut against the old value need a resync; nothing until the app has processed HF23 |
| `rc_delegation_overflow` | `repair_rc_delegation_overflow()` | RC delegations over their delegator's effective vests now, reduced as hived does; delegations hived reduced at an earlier vest change, after which the vesting grew back, need a resync (see `scripts/claude/processing/rc_delegations.md`) |
| `hf_23_cleared_withdraw_requests` | `repair_hf_23_withdraw_requests()` | deletes the `transfer_saving_id` rows of HF23-cleared accounts requested up to the HF23 block (hived removed them without a fill or cancel); nothing until the app has processed HF23 |

Not every fix gets a repair. A major change to block processing is applied by a fresh
sync instead: the balance clears of `null` and `steem.dao` (#61, see
`scripts/claude/processing.md`) have no repair, so an install synced before them must be
synced again from scratch to correct those accounts.

## HAF Integration

Balance Tracker uses HAF for:

- **Context**: `hive.app_create_context('btracker_app')`
- **Table registration**: `hive.app_register_table()` for reversible data
- **Application registry**: `hive.app_register()` registers the context with its
  `process_blocks` entry procedure under the instance's **lock name**, not its schema:
  `balance_tracker` standalone, `haf_block_explorer` embedded (`hafbe_bal`). HAF's lock
  helpers find the row by that name. `scripts/install_app.sh` derives it from
  `BTRACKER_SCHEMA` and passes it to `db/btracker_app.sql` as `custom.app_name`;
  `haf_app_driver.py --app=` uses it too. A row under the lock name that already holds
  the context (hafbe's two-context registration) is kept; a row under any other name
  (an install from before this naming) fails the install, asking for a replay or
  `hive.app_unregister('<old name>')` and a reinstall
- **Block iteration**: `hive.app_next_iteration()` provides block ranges
- **Operation access**: `hive.operations_view` for blockchain operations
- **Balance extraction**: `btracker_backend.get_impacted_balances()` — a SQL/JSONB port of HAF's C function `hive.get_impacted_balances()`, kept in sync via `tests/parity/impacted_balances_parity.sql` (see `backend/operation_parsers/impacted_balances.sql`)

## HAFBE Integration

### How HAFBE Uses btracker

HAFBE dispatches block ranges to btracker alongside other submodules:

```sql
-- In hafbe_app.sql
PERFORM btracker_process_blocks(_context_btracker, _block_range, false);
```

### Concurrent massive sync under HAFBE

`btracker_process_blocks` stays the entry point HAFBE calls. The concurrent mode
(`scripts/claude/processing.md`, "Concurrent massive sync") reaches it through the driver:
`scripts/btracker_parallel.py` runs btracker's processor groups for the range on worker
connections, then CALLs the application's registered entry procedure (`hafbe_app.process_blocks`
under HAFBE), whose `btracker_process_blocks(hafbe_bal, range)` finds the range applied and only
ANALYZEs. HAFBE adopts it with no SQL change:

- `scripts/process_blocks.sh` (`run_driver`): when `BTRACKER_SYNC_PARALLELISM` > 1, export
  `BTRACKER_SCHEMA=hafbe_bal`, `BTRACKER_SYNC_PARALLELISM` and
  `PYTHONPATH=<dir holding btracker_parallel.py>`, and add
  `--process-python=btracker_parallel:process_blocks` to the `haf_app_driver.py` command.
- Its Dockerfile: copy `submodules/btracker/scripts/btracker_parallel.py` into that directory.
- Its compose service / stack env: pass `BTRACKER_SYNC_PARALLELISM` through.

Until then HAFBE syncs serially.

### What HAFBE Can Query

Any HAFBE endpoint can query btracker data directly:

```sql
-- Current balance
SELECT balance FROM btracker_app.current_account_balances
WHERE account = 123 AND nai = 21;

-- Or use endpoint functions
SELECT * FROM btracker_endpoints.get_account_balances('gtg');
```

### Key Functions for HAFBE

| Function | Returns |
|----------|---------|
| `btracker_endpoints.get_account_balances(_account)` | Full balance snapshot |
| `btracker_endpoints.get_balance_history(_account, _type, ...)` | Balance changes |
| `btracker_endpoints.get_account_delegations(_account)` | Delegation pairs |
| `btracker_endpoints.get_top_holders(_coin_type, _balance_type, _page, _page_size, ...)` | Ranked holders |

For HAFBE documentation, see parent repo's `scripts/claude/`.

## Published Images

`.aidev/project.yaml`'s `publish:` section has AIDEV build `hive/balance_tracker` (Dockerfile, target `full`)
and `hive/balance_tracker/postgrest-rewriter` (Dockerfile.rewriter) on every promote to `aidev/integration`,
tagged `:<sha8>`. Each image lists its `inputs` (the paths its Dockerfile COPYs); a promote touching none of
them re-tags the previous digest. Adding a COPY to either Dockerfile means adding its path to that image's `inputs`.

The publish builds from a `git archive` export with no `.git`, so `scripts/generate_version_sql.sh` writes an
`unspecified` version file there. The main image names its commit in the `BTRACKER_GIT_HASH` environment
variable, stamped into the image config per commit; `scripts/install_app.sh` writes it into the `version` table
and uses `set_version_in_sql.pgsql` only when it is unset. Likewise `BTRACKER_API_VERSION` is stamped with
`git describe --tags` of the commit (CI's `API_VERSION`), and install_app.sh writes it into the OpenAPI document
(`btracker_endpoints.root()`) in place of the version baked at build (`0.0.0-dev`); with no reachable tag it is
not stamped and the baked version stays. The rewriter image's `org.opencontainers.image.version` label stays `0.0.0-dev`.

## Data Model Summary

### Current State Tables
- `current_account_balances` - Latest HIVE/HBD/VESTS
- `balance_totals` - Per-NAI holder count (balance > 0) and balance sum of `current_account_balances`, kept by `process_balances` in the statement that upserts it (registered, so fork rollback reverts it); read by `/total-value-locked` and the unfiltered `/top-holders` count
- `account_savings` - Latest savings balances
- `account_rewards` - Pending reward balances
- `account_delegations` - Total delegated/received VESTS summary
- `current_accounts_delegations` - Active VESTS delegation pairs
- `account_rc_delegations` - Total delegated/received RC summary
- `current_rc_delegations` - Active RC delegation pairs
- `account_withdraws` - Power-down state
- `recurrent_transfers` - Active scheduled transfers
- `order_state` - Open market orders
- `convert_state` - Pending conversions
- `escrow_state` - Active escrows
- `proposal_payment_totals` - Per DHF proposal: total HBD paid, payment count, first/last payment

### History Tables
- `account_balance_history` - Every balance change
- `account_savings_history` - Every savings change
- `account_delegation_history` - `account_delegations` (delegated/received VESTS) after every change
- `account_withdraw_history` - power-down state (rate, to_withdraw, withdrawn) of `account_withdraws` after every change
- `withdraw_delayed_vests` - the VESTS each `fill_vesting_withdraw` took from its withdrawer's delayed VESTS (only fills that took some); a fill's governance-weight change is its VESTS change plus this. Created by `db/withdraw_delayed_vests.sql` in the transaction that installs `db/process_withdrawals.sql`, so it is complete from the upgrade on (see `scripts/claude/processing/withdrawals.md`)

The two power the past-block balances (`at-block`): each is indexed on `(account, block, source_op)`
(registered with HAF's index lifecycle, built at finalize), and its latest row per account equals
the current-state table. They are created outside the context's creation in `db/btracker_app.sql`,
so an upgraded install gets them, but only block processing fills them: an install upgraded from a
version before they existed must resync before at-block reads of `delegated_vests`, `received_vests`,
`post_voting_power_vests`, `vesting_withdraw_rate`, `to_withdraw` and `withdrawn` are correct (until
then a block before the account's first change since the upgrade reads as no delegation and no
power-down). No upgrade step backfills them.

Both history tables store `op_type_id` (the type of `source_op`), written by the processing functions, so readers never probe `hafd.operations` for it. It sits right after `nai`, in the alignment pad before the first BIGINT, and adds no width; keep it there.
- `balance_history_by_day/month` - Aggregated snapshots
- `transfer_stats_by_hour/day/month` - Volume statistics
- `vesting_stats_by_day/month` - Power-up / power-down statistics (global)
- `account_vesting_history` - Per-account vesting event history (per-impacted-account, with seq_no)
- `account_vesting_by_day/month` - Per-account vesting aggregates
- `proposal_payments` - Every `proposal_pay_operation`, numbered per proposal (`payment_seq_no`)
- `order_lifecycle` - Every limit order, one row per creating operation, with `remaining`, `filled` and, once closed, its `outcome` (`filled`/`cancelled`) and `end_block`; open rows equal `order_state`. An order hived culls for a dust remainder (a virtual `limit_order_cancelled` in a transaction whose nearest earlier event of the order there is a fill, not the owner's `limit_order_cancel`, so an order id reused within one transaction keeps each incarnation's outcome) counts as `filled` with the dust in `remaining`, as hived counts it; user cancels and expiry (block-level) count as `cancelled`. Serves `/accounts/{name}/order-stats` (and, through the count tables below, `/order-stats`). Created outside the context's creation like the delegation and power-down history, so an upgraded install gets it, but only block processing fills it: an install upgraded from a version before it existed must resync before the order statistics count orders created before the upgrade. No upgrade step backfills it.
- `order_stats_by_block` / `order_stats_by_block_group` - `order_lifecycle` counted per creation block and per 10000-block group (`created`, `filled`, `cancelled`), added to in the same statement as `order_lifecycle` (an outcome goes to its order's creation block when it lands); network-wide `/order-stats` sums them. Seeded from `order_lifecycle` when created, so an upgrade from a version that had `order_lifecycle` but not them needs no resync: the irreversible history (rows created up to `hive.app_get_irreversible_block`, outcomes ended up to it; on a detached context, whose stored irreversible block is frozen, up to its `current_block_num` bounded by `hafd.hive_state.consistent_block`, so the reversible part is empty) before `hive.app_register_table`, since a fork never reverts rows inserted then (with their own `hive_rowid` values and HAF's row id sequence moved past them, as registration would give them all 0 and a fork reverting an update of one would rewrite them all), and the reversible blocks' part after it, in one walk over its rows ordered by event block with the context's `current_block_num` set to each block so HAF records each change at its block, the context's row locked `FOR UPDATE` for the whole seed so the app cannot move it before it is restored (only when a rollup is created, waiting at most `lock_timeout` 5min, then failing with a hint to stop the app or retry); seeded by `db/order_stats_rollups.sql`, which `install_app.sh` runs in one transaction with `db/process_block_range_orders.sql`, after the functions it calls, so no batch commits after the seed with the version that does not maintain them; every writer of `order_lifecycle` (`process_block_range_orders`, `process_hf_23`) maintains both. `order_stats_group_blocks()` is baked into the stored `block_group` keys (and inlined in the seeding): changing it requires rebuilding `order_stats_by_block_group`.

## Common SQL Patterns

### Running Balance with Window Function
```sql
SUM(balance_delta) OVER (
  PARTITION BY account_id, nai ORDER BY source_op
) AS running_balance
```

### Last Operation Wins
```sql
ROW_NUMBER() OVER (
  PARTITION BY account_id, nai ORDER BY source_op DESC
) AS rn
-- Then: WHERE rn = 1
```

### UPSERT Pattern
```sql
INSERT INTO table (cols...) SELECT ...
ON CONFLICT ON CONSTRAINT pk DO UPDATE SET col = EXCLUDED.col
```

## Expansion Rules

When modifying this file:
- Add new tracked data types to "What Balances Are Tracked"
- Update directory structure if adding new folders
- Document new key files and their purposes
- Update HAF/HAFBE integration sections if interfaces change
