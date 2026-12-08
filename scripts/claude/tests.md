# Balance Tracker Testing Documentation

## Overview

Balance Tracker uses multiple test types to ensure correctness across different layers: API behavior, performance characteristics, balance calculation accuracy, and installation reliability.

## Quick Reference

```bash
# Run Tavern API tests (mainnet data)
export BTRACKER_ADDRESS=localhost BTRACKER_PORT=3000
cd tests/tavern/patterns-mainnet && pytest

# Run Tavern API tests (mock data)
cd tests/tavern/patterns-mock && pytest

# Run performance tests
./scripts/ci-helpers/run_performance_tests.sh --backend-host=localhost

# Run regression tests
cd tests/regression && ./run_test.sh --host=localhost

# Run functional tests
cd tests/functional && ./test_scripts.sh --host=localhost
```

## Test Types

| Type | Documentation | Purpose | Framework |
|------|---------------|---------|-----------|
| Tavern API | [tests/tavern.md](tests/tavern.md) | REST endpoint validation | Tavern/pytest |
| Performance | [tests/performance.md](tests/performance.md) | Load testing API | JMeter |
| Regression | [tests/regression.md](tests/regression.md) | Balance accuracy verification | Python/SQL |
| Functional | [tests/functional.md](tests/functional.md) | Script and installation testing | Shell |
| Python API Client | [tests/python_client.md](tests/python_client.md) | Generated client validation | Python script |

## Test Directory Structure

```
tests/
├── tavern/                    # API integration tests
│   ├── common.yaml            # Shared configuration
│   ├── pytest.ini             # Pytest markers
│   ├── patterns-mainnet/      # Tests against synced blockchain
│   └── patterns-mock/         # Tests against mock fixtures
├── performance/               # JMeter load tests
│   └── test_scenarios.jmx     # Test scenario definitions
├── regression/                # Balance verification tests
│   ├── run_test.sh            # Main test runner
│   ├── accounts_dump.json.gz  # Expected balance fixture
│   └── sql/                   # Comparison SQL
├── functional/                # Script validation tests
│   └── test_scripts.sh        # Installation script tests
├── maintenance/               # SQL checks of a synced schema; psql -v schema=<app schema>, after sync + finalize
│   ├── history_tables_vacuum.sql  # history tables' vacuum setup; freeze retry under a held horizon (second connection); visibility map >= 95% after finalize's freeze
│   ├── history_physical_order.sql # balance and savings history stored in (account, nai, balance_seq_no) order after finalize; all-visible once HAF ran the freeze
│   ├── history_key_order_switch.sql # custom.btracker_order_history_by_key: on when unset, honours on/off, rejects other values
│   ├── balance_totals.sql     # balance_totals = aggregates of current_account_balances after sync, a live block, a fork rollback
│   ├── history_op_type.sql    # stored op_type_id = hafd.operations.op_type_id; no extra tuple width
│   ├── batch_temp_tables.sql  # per-batch temp tables: recreated per massive batch, kept (same OID, only the block's staged rows) across live blocks, recreated once over the page bound
│   ├── batch_view_vanished.sql # batch views dropped by another session (CASCADE, as HAF's stage release does): attach_shared_batch succeeds when they vanish while it waits to drop them (second connection); detach_shared_batch succeeds when they are gone
│   ├── stage_view_vanished.sql # HAF's staged_operations_<context> view (a double of hive.app_attach_staged_operations without haf#561): none left after stage_shared_batch or a stage-read batch ended by btracker_detach_haf_stage; the next batch is staged without an error after a second connection drops the previous chunk with CASCADE; an attach failing with "cache lookup failed for relation" is copied, other internal errors raised
│   ├── staged_op_types.sql    # staged_op_types() holds every op_*() and balance-impacting type; both stagers copy only those (custom_json only id='rc'), no votes/comments; the balance stages give the same state as from every op staged; HAF's operation stage (a double of hive.app_attach_staged_operations without haf#561): a covered batch is a view over it with the same rows and state, stage_shared_batch stages no slot, a live block / uncovered range / stage lacking a type is copied
│   ├── withdraw_vesting_rate.sql # power-down rate rounding per hardfork era, through processing, and its one-off repair
│   ├── rc_delegation_overflow.sql # hived's implicit RC delegation reduction after a power-down start, a weekly payout, a vesting delegation; delegate_rc around it; its one-off repair; an HF23 clear drops pending delegation returns (no cut at a later payout) and the repair of the returns earlier versions kept
│   ├── power_down_without_vests.sql # a payout that leaves 0 VESTS ends the power-down; RC overflow at and after it; its one-off repair
│   ├── withdraw_delayed_vests.sql # withdraw_delayed_vests: the delayed VESTS a payout takes (min(W, D)), routed payouts, a VESTS route to the withdrawer itself (takes and adds nothing), same-block power-up and maturation; the table is registered (HF24 recorded in the case's transaction when the chain lacks it)
│   ├── cleared_accounts_batch.sql # #61 clears of null/steem.dao on the account_clears fixture: values after the sync (finalized), HBD interest, balance_totals, rollups; the same block by block from seeded stored state; one range = block by block
│   ├── hf_23_withdraw_requests.sql # process_hf_23 deletes cleared accounts' pending withdrawals; its one-off repair keeps post-HF23 requests
│   ├── hf_23_orders.sql       # process_hf_23 removes cleared accounts' open orders from order_state and closes their order_lifecycle rows as cancelled at HF23, also in the order counts
│   ├── delegation_withdraw_history.sql # delegation/power-down history per change (a first delegation of 0 too), balances at past blocks, fork rollback, at-block and /balances endpoints
│   ├── indexes_created_per_schema.sql # isIndexesCreated() answers per schema when another schema holds an index of the same name
│   ├── finalize_security_definer.sql # finalize functions: a caller's shadowing isIndexesCreated() is not called; PUBLIC/btracker_user cannot execute them
│   ├── finalize_steps_early.sql # finalize steps run early by an embedding app: the before-forking marker survives (no second backfill) and rolls back with a failed backfill; a massive batch after it keeps the balance/savings rollups equal to a backfill; index restore in a massive iteration, then LIVE finalize switches to forking and redoes nothing
│   ├── finalize_chunked.sql   # finalize_massive_sync_before_forking_step() one chunk at a time with massive batches between chunks: each history table's key-order rewrite takes several calls, batches between its staging and its copy-back chunks reach the table once, a failed staging chunk and a failed truncate are redone, the rewritten table is the same relation, still registered (shadow table, inheritance, no rewind triggers, hive_rowid sequence), keeps reloptions/grants, holds its copied rows in key order and the staged-time batch rows after them; batches maintain only backfilled accounts' rollups; a failed rollup chunk and a failed last chunk leave progress, rollups and marker as they were; marker only with the last chunk, later calls no-ops returning FALSE; rollups equal a one-shot backfill of the whole history, history and balances equal those it began with; key-order indexes gone; a fork-mode block after finalize writes and rolls back the rewritten history
│   ├── proposal_payments.sql  # proposal payment totals, numbering and both /proposals endpoints over synthetic payments; fork rollback
│   ├── order_lifecycle.sql    # order_lifecycle after sync (one row per create, open rows = order_state, = an op-by-op replay that models HF23 closes); synthetic fill/cancel/expiry/dust-cull/id-reuse paths (also cancel-then-re-create and cull-then-re-create-and-cancel in one transaction), the replay against them and across a pretend HF23, both /order-stats endpoints' windows; the order count tables = order_lifecycle and /order-stats = order_lifecycle's counts over block/date windows, inverted windows rejected; fork rollback; seed re-run over existing count tables (no lock, no transaction id); upgrade without the count tables (dropped, db/order_stats_rollups.sql re-run: seeded from order_lifecycle, still equal after closing pre-upgrade orders); the same upgrade on a detached context with irreversible block 0 (forking contexts only; all in the base seed, no row id drawn past it, current block unchanged); the same upgrade over three processed blocks past the irreversible block, still equal after forks back to the first of them and to the irreversible block and a different chain past it
│   └── early_block_processing.sql # early block processing opt-in; no finalize in LIVE during HAF's massive sync
├── parallel_sync/             # Concurrent massive sync against the serial one
│   ├── run_test.sh            # hafbe_bal synced with btracker_parallel.py, killed mid-batch twice, compared, removed
│   └── compare_schemas.sql    # every table of two schemas row for row (EXCEPT ALL), hive_rowid left out
├── python_api_client/         # Live call of the generated Python client
│   └── call_endpoint.py       # One endpoint through the wheel and its runtime transport
├── mocks/                     # Mock data infrastructure
│   ├── install_mock_data.sh   # Mock data installer
│   ├── fixtures/              # Mock operation data
│   └── sql/                   # Mock insertion functions
└── tests_api/                 # Shared test utilities
```

## CI Pipeline Integration

Tests run automatically in GitLab CI. Key jobs in `.gitlab-ci.yml`:

| CI Job | Test Type | Data Source |
|--------|-----------|-------------|
| `pattern-test` | Tavern API | Synced mainnet (5M blocks) |
| `pattern-test-with-mock-data` | Tavern API | Mock fixtures |
| `performance-test` | JMeter | Synced mainnet |
| `regression-test` | Balance comparison | hived snapshot |
| `setup-scripts-test` | Functional | Fresh install |
| `python_api_client_test` | Python client | External API |
| `rewriter-test` | Public REST paths through the postgrest-rewriter image (`tests/rewriter`): operator-prefixed arguments, column filters, select/order/limit, HEAD framing, argument map vs SQL signatures | Synced mainnet (5M blocks) |
| `parallel-sync-test` | Concurrent massive sync (`tests/parallel_sync/run_test.sh`): a second instance (`hafbe_bal`) synced with `scripts/btracker_parallel.py` to the serial sync's block, a worker backend and then the driver process killed mid-batch, more than one worker busy at once, every table equal to the serial schema's (`compare_schemas.sql`, `hive_rowid` left out) | Synced mainnet (5M blocks) |

AIDEV runs `tests/rewriter/test_argument_map.py` (files only) in its quick slot as `rewriter-map`, and the whole of `tests/rewriter` in full/canary as `rewriter` (`.aidev/btracker_rewriter.py`, image built from the candidate's `Dockerfile.rewriter`); in AIDEV's gates against the profile's rewriter stack (`.aidev/rewriter-stack/compose.yml`), elsewhere through a docker daemon; `rewriter` reports skipped where neither is offered. See `.aidev/README.md`.

`tests/rewriter/upstream_recreate_dual_stack_test.sh` is run by hand with a docker daemon (no CI job or slot runs it): it builds the rewriter, puts it on an IPv6-enabled network beside an IPv4-only stand-in for PostgREST, recreates the stand-in, and fails if the rewriter's log shows a connect to an IPv6 upstream address (the resolver's `ipv6=off`). Exits 77 with the reason where the daemon cannot create an IPv6 network.

AIDEV runs the same script as the `parallel` step of full/canary, right after `sync`, while
the serial schema holds exactly the serial sync's output. Installing a second instance repoints
the shared `btracker_backend` views at it, so the script reinstalls the serial schema before it
uninstalls `hafbe_bal`; that cleanup's output goes to a scratch file, shown only if the cleanup
fails, and the script's last line is `PASS` or `FAIL: exit N after line L: <command>`, so the
step's 40-line tail keeps the failure. A processor added to `btracker_massive_processing` but to no group in
`db/parallel_sync.sql` makes it fail (its tables differ).

### Pipeline Stages

```
detect → lint → build → sync → test → publish
                         ↓
                   Tests run here
```

Tests depend on the `sync` stage which:
1. Prepares HAF data cache
2. Syncs Balance Tracker to 5M blocks
3. Optionally loads mock data for mock tests

`sync_with_mock_data` also runs `tests/maintenance/cleared_accounts_batch.sql` after the
mock sync (`-v require_clears=1`), so its result is in the job that syncs the mock
blocks. Elsewhere (the AIDEV maintenance step on the 5M chain) the test skips with a
notice: that chain has no clearing ops.

### Cache Handling

CI uses NFS caching to avoid re-syncing for every pipeline:
- `haf_btracker_sync` - HAF + Balance Tracker synced state
- `haf_btracker_mock` - Above + mock data loaded

## Running Tests Locally

### Prerequisites

1. **Database**: HAF instance with Balance Tracker installed
2. **API**: PostgREST running on port 3000
3. **Dependencies**: See individual test documentation for framework requirements

### Docker Environment

```bash
cd docker
docker compose up -d

# Wait for sync to complete
docker compose logs -f backend-block-processing

# Run tests against dockerized services
export BTRACKER_ADDRESS=localhost BTRACKER_PORT=3000
cd ../tests/tavern/patterns-mainnet && pytest
```

### With Mock Data

```bash
# Load mock data (after normal sync)
./tests/mocks/install_mock_data.sh --host=localhost

# Run mock tests
cd tests/tavern/patterns-mock && pytest
```

## Writing New Tests

See individual test type documentation for detailed guides:

- **API endpoint tests**: Add `.tavern.yaml` files in `tests/tavern/`
- **Performance scenarios**: Edit `tests/performance/test_scenarios.jmx`
- **Balance verification**: Update regression fixtures
- **Script tests**: Extend `tests/functional/test_scripts.sh`

## Expansion Rules

When modifying test infrastructure:
- **New test category**: Create `scripts/claude/tests/<type>.md`, add to this index
- **New Tavern endpoint tests**: Update [tests/tavern.md](tests/tavern.md)
- **New CI test job**: Document in the appropriate test type file
- **Mock data changes**: Update [tests/tavern.md](tests/tavern.md) mock data section
