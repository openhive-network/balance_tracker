#!/usr/bin/env bash
# The step functions are called indirectly, through `step`.
# shellcheck disable=SC2317,SC2329
# The checks AIDEV's verification slots run (.aidev/project.yaml), as one junit
# report per suite: each named step is a test case, its log the failure body.
#
#   .aidev/run-checks.sh <suite> <step>...
#
#   - shellcheck      ShellCheck at error severity on the project's scripts, and at
#                     the default severity on .aidev/'s own scripts
#   - sql-registered  every .sql file under db/, backend/ and endpoints/ is applied
#                     by scripts/install_app.sh (a file it misses never reaches a
#                     database)
#   - rewriter-map    tests/rewriter/test_argument_map.py: endpoints/rpc_arguments.lua
#                     names every btracker_endpoints function with exactly its SQL
#                     parameters (files only, no container)
#   - install         a copy-on-write clone of the shared 5M-block HAF for this run
#                     (haf_shared.clone_run_database on AIDEV_EXTERNAL_HAF_HOST:_PORT,
#                     as haf_shared_consumer), scripts/install_app.sh into it; no
#                     function in btracker_endpoints is left VOLATILE
#   - sync            the candidate's block processing over the clone's 5,000,000
#                     blocks (haf_app_driver.py, as scripts/process_blocks.sh runs it),
#                     no table of the schema left UNLOGGED by it, then
#                     finalize_massive_sync and ANALYZE, as CI's `sync` job does
#   - parallel        tests/parallel_sync (CI's parallel-sync-test): a second instance
#                     (hafbe_bal) synced to the same block by the concurrent massive sync
#                     (scripts/btracker_parallel.py), killed mid-batch twice, equal to the
#                     serial sync table by table; then the serial schema reinstalled and
#                     the second one uninstalled
#   - parity          tests/parity: the SQL impacted-balances port against HAF's C visitor
#   - maintenance     tests/maintenance: the history tables' autovacuum reloptions, no
#                     HAF vacuum request from the sync, finalize or a later catch-up
#                     besides finalize's 'freeze' requests, and those freeze requests;
#                     their retry under a snapshot held by a second connection, and
#                     the history tables' visibility map once they have run;
#                     balance_totals against current_account_balances after the sync,
#                     a live block and its fork rollback; the history tables' stored
#                     op_type_id against hafd.operations
#   - regression      tests/regression: every account's balances at block 5,000,000
#                     against hived's database_api.list_accounts dump
#   - tavern          the tavern pattern tests (tests/tavern/patterns-mainnet) against
#                     PostgREST over the clone, by .aidev/btracker_tavern.py; one junit
#                     case per test
#   - rewriter        tests/rewriter (CI's rewriter-test) through a postgrest-rewriter
#                     image built from Dockerfile.rewriter, in front of a PostgREST over
#                     the clone, by .aidev/btracker_rewriter.py: the profile's rewriter
#                     stack (.aidev/rewriter-stack/) where AIDEV starts it, else a docker
#                     daemon; one junit case per test; skipped, with the reason, where
#                     neither is offered
#   - reinstall       scripts/install_app.sh again over the installed, synced schema
#                     (an upgrade in place, as CI's setup-scripts-test), then the
#                     synced block is checked to be unchanged and the history tables'
#                     reloptions, removed beforehand, to be back
#   - registry        the HAF registry row: a reinstall over a paused registration
#                     keeps it paused; an install over a row under the old name
#                     (the schema's) fails and leaves the row; with the entry
#                     procedure dropped the block processor is refused its lock
#                     (skipped, with the reason, on a HAF without haf#403/haf#454)
#   - tavern-mock     CI's pattern-test-with-mock-data: tests/mocks/install_mock_data.sh
#                     into the clone (mock blocks from 90,000,000 in hafd.blocks and
#                     hafd.operations), those blocks processed on top of the synced
#                     chain, then tests/tavern/patterns-mock as tavern runs
#                     patterns-mainnet (tavern-mock.xml); skipped, naming them, where
#                     the consumer may not write the hafd tables the mock install
#                     writes. The clone keeps the mock blocks: order it after every
#                     step that expects the chain to end at block 5,000,000
#   - uninstall       scripts/uninstall_app.sh, then the context and schemas are gone,
#                     then install again from scratch
#
# Every step after install needs the shared HAF (sandbox.external haf, provider
# haf/haf); the clone is dropped when the script exits, pass or fail. sync needs
# install; parallel, parity, regression, maintenance, tavern, rewriter and tavern-mock
# need sync. Reports go to test-results/<suite>/: junit.xml (one case per step) plus
# tavern.xml, tavern-mock.xml and rewriter.xml. A step exiting with SKIPPED is reported
# skipped, its log's last line the reason.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

suite="${1:?usage: $0 <suite> <step>...}"; shift
out="test-results/$suite"
rm -rf "$out"; mkdir -p "$out"
cases="$out/cases.tsv"; : > "$cases"

SCHEMA=btracker_app
# The registry row's name: the instance's lock name (scripts/install_app.sh).
APP_NAME=balance_tracker
STOP_AT_BLOCK=5000000
# The exit status a step's command reports a precondition the runtime lacks with.
SKIPPED=77

# The shared HAF trusts haf_shared_consumer from the fleet LAN: no password.
CONSUMER_URL="postgresql://haf_shared_consumer@${AIDEV_EXTERNAL_HAF_HOST:-}:${AIDEV_EXTERNAL_HAF_PORT:-5432}"
clone=""; clone_id=""
synced=""
# The script's own stderr, which a step's redirected output does not reach: where
# the clone's name and its drop are reported.
exec 3>&2

status=0
# record CASES_FILE NAME RC SECONDS LOG
record() {
    if [ "$3" -eq 0 ]; then
        printf 'case\t%s\tpass\t%s\t\n' "$2" "$4" >> "$1"
    elif [ "$3" -eq "$SKIPPED" ]; then
        printf 'case\t%s\tskip\t%s\t%s\n' "$2" "$4" "$(tail -n 1 "$5" | tr '\t' ' ')" >> "$1"
    else
        printf 'case\t%s\tfail\t%s\texit %s\t%s\n' "$2" "$4" "$3" "$5" >> "$1"
    fi
}

step() {
    local name="$1"; shift
    local log="$out/$name.log" t0=$SECONDS rc=0
    echo "== $name" >&2
    "$@" > "$log" 2>&1 < /dev/null || rc=$?
    if [ "$rc" -eq "$SKIPPED" ]; then
        echo "skipped: $(tail -n 1 "$log")" >&2
    elif [ "$rc" -ne 0 ]; then
        status=1; tail -40 "$log" >&2
    fi
    record "$cases" "$name" "$rc" "$((SECONDS - t0))" "$log"
}

run_shellcheck() {
    shellcheck --version | head -2
    find scripts docker tests -name '*.sh' -type f -print0 | sort -z \
        | xargs -0 shellcheck -S error -f gcc || return 1
    shellcheck -f gcc .aidev/*.sh .aidev/runtime/*.sh
}

sql_registered() {
    local f missing=0
    while IFS= read -r f; do
        if ! grep -qF "/../$f\"" scripts/install_app.sh; then
            echo "not applied by scripts/install_app.sh: $f"
            missing=1
        fi
    done < <(find db backend endpoints -name '*.sql' | sort)
    [ "$missing" -eq 0 ] && echo "every .sql file under db/, backend/ and endpoints/ is applied"
    return "$missing"
}

q() { psql "$BTRACKER_TEST_DB_URL" -v ON_ERROR_STOP=on -X "$@"; }

# The install script writes its version file next to itself from git, which a
# workflow checkout may not have: stage the sources in a scratch directory and
# write the version there. The shared HAF provides btracker_owner and btracker_user
# and the consumer may neither create nor drop roles, so the staged
# db/builtin_roles.sql is empty and the staged uninstall drops no role: its DROP
# OWNED BY the two roles would also revoke their grants on every other run's clone
# (database privileges are cluster-wide).
stage=""
stage_sources() {
    [ -n "$stage" ] && return 0
    stage="$(mktemp -d)"
    cp -r db backend endpoints scripts "$stage/"
    echo "-- btracker_owner and btracker_user are provided by the shared HAF" > "$stage/db/builtin_roles.sql"
    sed -i '/DROP OWNED\|DROP ROLE/d' "$stage/scripts/uninstall_app.sh"
    local hash
    hash="$(git rev-parse HEAD 2>/dev/null || echo aidev)"
    printf "TRUNCATE TABLE version; INSERT INTO version(git_hash) VALUES ('%s');\n" \
        "$hash" > "$stage/scripts/set_version_in_sql.pgsql"
}

# This run's own clone of the shared HAF, named after the suite, the time and a
# random suffix so concurrent runs never share one.
open_clone() {
    [ -n "$clone" ] && return 0
    if [ -z "${AIDEV_EXTERNAL_HAF_HOST:-}" ]; then
        echo "AIDEV_EXTERNAL_HAF_HOST is unset: this slot needs sandbox.external haf (provider haf/haf)"
        return 1
    fi
    local run_id
    run_id="btracker-$suite-$(date -u +%Y%m%d%H%M%S)-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
    clone="$(psql "$CONSUMER_URL/haf_shared" -v ON_ERROR_STOP=on -Atc "select haf_shared.clone_run_database('$run_id')")" || return 1
    clone_id="$run_id"
    export BTRACKER_TEST_DB_URL="$CONSUMER_URL/$clone"
    echo "== shared HAF clone $clone ($CONSUMER_URL)" | tee /dev/fd/3
}

drop_clone() {
    [ -n "$clone" ] || return 0
    if psql "$CONSUMER_URL/haf_shared" -v ON_ERROR_STOP=on -qAtc "select haf_shared.drop_run_database('$clone_id')"; then
        echo "== dropped shared HAF clone $clone" >&3
    else
        echo "== could not drop shared HAF clone $clone; the provider reaps it after its TTL" >&3
    fi
}

cleanup() {
    drop_clone
    if [ -n "$stage" ]; then rm -rf "$stage"; fi
}
trap cleanup EXIT

# Run "$@" only when the step it depends on has produced its state.
needs_clone() {
    if [ -z "$clone" ]; then
        echo "no shared HAF clone: install did not run or could not create one"
        return 1
    fi
    "$@"
}
needs_sync() {
    if [ -z "$synced" ]; then
        echo "balance tracker is not synced: the sync step did not run or failed"
        return 1
    fi
    "$@"
}

install() {
    stage_sources && open_clone || return 1
    # The consumer owns the clone; the app's roles need to create its schemas in it.
    q -c "GRANT CREATE, CONNECT ON DATABASE \"$clone\" TO btracker_owner, btracker_user" || return 1
    (cd "$stage" && bash -e scripts/install_app.sh --postgres-url="$BTRACKER_TEST_DB_URL") || return 1
    q -Atc "select hive.app_context_exists('$SCHEMA')" | grep -qx t || { echo "context $SCHEMA was not created"; return 1; }
    registered_as "$APP_NAME" || return 1
    q -q -f .aidev/endpoint_volatility_check.sql || return 1
    q -Atc "select git_hash from $SCHEMA.version"
}

# The application rows holding the context, as "name|contexts|process_procedure|paused".
registry_rows() {
    q -Atc "SELECT name || '|' || array_to_string(contexts, ',') || '|' || coalesce(process_procedure, '-') || '|' || paused
              FROM hafd.applications WHERE contexts @> ARRAY['$SCHEMA'] ORDER BY name"
}

# The context is registered under exactly one row, named $1, driven by its entry procedure.
registered_as() {
    local rows
    rows="$(registry_rows)" || return 1
    echo "registry: $rows"
    [ "$(cut -d'|' -f1-3 <<< "$rows")" = "$1|$SCHEMA|$SCHEMA.process_blocks" ] \
        || { echo "expected context $SCHEMA registered as $1 only"; return 1; }
}

current_block() {
    q -Atc "select hive.app_get_current_block_num('$SCHEMA')"
}

# process_blocks_to BLOCK: the candidate's block processing up to BLOCK, as the
# production image's scripts/process_blocks.sh runs it.
process_blocks_to() {
    local block
    haf_app_driver.py --app="$APP_NAME" \
        --postgres-url="$BTRACKER_TEST_DB_URL?application_name=btracker_block_processing&options=-c%20role%3Dbtracker_owner" \
        --lock=balance_tracker --stop-at-block="$1" --startup-marker='' \
        --server-messages=WARNING || return 1
    block="$(current_block)" || return 1
    echo "processed up to block $block"
    [ "$block" -ge "$1" ] || { echo "expected block $1"; return 1; }
}

# The candidate's own block processing over the clone's chain, as the production
# image's scripts/process_blocks.sh runs it, then the post-replay finalisation CI's
# sync job runs (in CI the massive stage never turns live).
sync_blocks() {
    local unlogged
    process_blocks_to "$STOP_AT_BLOCK" || return 1
    # The massive sync ANALYZEs the history tables itself (no HAF vacuum request);
    # checked before finalize and the ANALYZE below can do it instead.
    q -Atc "SELECT relname FROM pg_stat_user_tables WHERE schemaname = '$SCHEMA'
              AND relname IN ('account_balance_history', 'account_vesting_history')
              AND last_analyze IS NOT NULL" | sort | paste -sd' ' \
        | grep -qx 'account_balance_history account_vesting_history' \
        || { echo "the massive sync did not ANALYZE both history tables"; return 1; }
    # A crash recovery empties UNLOGGED tables; the history stays LOGGED through
    # the massive sync, not only once finalize ran (#137). The concurrent massive
    # sync's staging (db/parallel_sync.sql) is UNLOGGED on purpose and holds no
    # synced state: exempt exactly those tables.
    unlogged="$(q -Atc "SELECT string_agg(relname, ' ' ORDER BY relname) FROM pg_class
              WHERE relnamespace = '$SCHEMA'::regnamespace AND relpersistence <> 'p'
                AND relname NOT IN ('shared_batch_marker', 'pk_shared_batch_marker',
                                    'shared_batch_ops_0', 'shared_batch_ops_1',
                                    'shared_batch_clears_0', 'shared_batch_clears_1')")" || return 1
    [ -z "$unlogged" ] || { echo "tables not LOGGED during the massive sync: $unlogged"; return 1; }
    q -c "SET search_path TO $SCHEMA, public; SET ROLE btracker_owner; SELECT finalize_massive_sync('$SCHEMA');" || return 1
    q -c "SET ROLE btracker_owner; ANALYZE;" 2>&1 | grep -v 'WARNING:  permission denied to analyze' || true
    synced=yes
}

# Right after sync, while the serial schema holds exactly what the serial sync wrote.
parallel_sync() {
    bash tests/parallel_sync/run_test.sh --postgres-url="$BTRACKER_TEST_DB_URL" --source-dir="$stage"
}

parity() {
    local f
    for f in tests/parity/*.sql; do
        echo "== $f"
        q -q -f "$f" || return 1
    done
}

# tests/regression/run_test.sh against the clone: install the test schema, load
# hived's account dump, compare every account, expect no difference. The dump is
# loaded server-side (one COPY, then load_expected_account per row in one
# statement) instead of by load_expected_balances.py's one round trip per account,
# which takes minutes when the shared HAF is not on this host.
regression() {
    local dir=tests/regression f differing
    for f in "$dir"/sql/*.sql; do
        q -q -f "$f" || return 1
    done
    q -c "TRUNCATE btracker_test.expected_account_balances; TRUNCATE btracker_test.differing_accounts;" || return 1
    gunzip -c "$dir/accounts_dump.json.gz" \
        | python3 -c 'import json, sys; [print(json.dumps(a)) for a in json.load(sys.stdin)["result"]["accounts"]]' \
        | q -c "CREATE TEMP TABLE accounts_dump(doc jsonb)" \
            -c "\\copy accounts_dump(doc) FROM STDIN WITH (FORMAT csv, QUOTE e'\\x01', DELIMITER e'\\x02')" \
            -c "SELECT count(btracker_test.load_expected_account(doc)) AS loaded FROM accounts_dump" || return 1
    q -c "SET search_path TO $SCHEMA;" -c "SELECT btracker_test.compare_accounts();" || return 1
    differing="$(q -Atc "SELECT count(*) FROM btracker_test.differing_accounts")" || return 1
    echo "accounts differing from hived at block $STOP_AT_BLOCK: $differing"
    if [ "$differing" != 0 ]; then
        q -c "SELECT * FROM btracker_test.differing_accounts LIMIT 20"
        return 1
    fi
}

maintenance() {
    local f
    for f in tests/maintenance/*.sql; do
        echo "== $f"
        q -q -v schema="$SCHEMA" -f "$f" || return 1
    done
}

history_reloptions() {
    q -Atc "SELECT relname || ' ' || coalesce(array_to_string(reloptions, ','), '-') FROM pg_class
              WHERE relnamespace = '$SCHEMA'::regnamespace
                AND relname IN ('account_balance_history', 'account_vesting_history') ORDER BY relname"
}

reinstall() {
    local before after options
    before="$(current_block)" || return 1
    options="$(history_reloptions)" || return 1
    [ "$(grep -c 'autovacuum_freeze_min_age=0' <<< "$options")" = 2 ] \
        || { echo "the install left the history tables with:"; echo "$options"; return 1; }
    # An install that predates the reloptions: the upgrade must add them.
    q -c "SET ROLE btracker_owner;
          ALTER TABLE $SCHEMA.account_balance_history RESET (autovacuum_vacuum_insert_scale_factor, autovacuum_vacuum_insert_threshold, autovacuum_freeze_min_age, autovacuum_analyze_scale_factor, autovacuum_analyze_threshold);
          ALTER TABLE $SCHEMA.account_vesting_history RESET (autovacuum_vacuum_insert_scale_factor, autovacuum_vacuum_insert_threshold, autovacuum_freeze_min_age, autovacuum_analyze_scale_factor, autovacuum_analyze_threshold);" || return 1
    (cd "$stage" && bash -e scripts/install_app.sh --postgres-url="$BTRACKER_TEST_DB_URL") || return 1
    after="$(current_block)" || return 1
    echo "synced block before $before, after $after"
    [ "$before" = "$after" ] || { echo "reinstalling over a synced schema moved its block"; return 1; }
    echo "history table reloptions before the reset:"; echo "$options"
    [ "$(history_reloptions)" = "$options" ] || { echo "reinstall left the history tables with:"; history_reloptions; return 1; }
}

# -e as the script's shebang sets it: run through bash, a failed step would not stop it.
install_again() {
    (cd "$stage" && bash -e scripts/install_app.sh --postgres-url="$BTRACKER_TEST_DB_URL") 2>&1
}

registry() {
    local out before
    q -c "SET ROLE btracker_owner; SELECT hive.app_pause('$APP_NAME')" || return 1
    install_again > /dev/null || { echo "reinstall over a paused registration failed"; return 1; }
    registered_as "$APP_NAME" || return 1
    [ "$(registry_rows | cut -d'|' -f4)" = true ] || { echo "the reinstall unpaused the application"; return 1; }
    q -c "SET ROLE btracker_owner; SELECT hive.app_resume('$APP_NAME')" || return 1

    # A registration from before rows were named after the lock.
    q -c "SET ROLE btracker_owner;
          SELECT hive.app_unregister('$APP_NAME');
          SELECT hive.app_register('$SCHEMA', ARRAY['$SCHEMA']::hive.contexts_group, '$SCHEMA.process_blocks');" || return 1
    before="$(registry_rows)" || return 1
    if out="$(install_again)"; then
        echo "install over an old-name registration ($before) succeeded"; return 1
    fi
    grep -F "SELECT hive.app_unregister('$SCHEMA'); and reinstall" <<< "$out" \
        || { echo "install failed without naming the old row:"; tail -20 <<< "$out"; return 1; }
    [ "$(registry_rows)" = "$before" ] || { echo "the failed install changed the registry: $(registry_rows)"; return 1; }
    q -c "SET ROLE btracker_owner; SELECT hive.app_unregister('$SCHEMA')" || return 1
    install_again > /dev/null || { echo "reinstall after unregistering the old row failed"; return 1; }
    registered_as "$APP_NAME" || return 1

    # haf#454 renamed haf#403's hive._missing_app_process_procedure to hive._app_broken_reason.
    if [ "$(q -Atc "select coalesce(to_regprocedure('hive._app_broken_reason(text)'),
                                     to_regprocedure('hive._missing_app_process_procedure(text)')) is null")" = t ]; then
        echo "entry-procedure case skipped: this HAF lacks haf#403 (neither hive._app_broken_reason(text) nor hive._missing_app_process_procedure(text))"
        return 0
    fi
    q -c "SET ROLE btracker_owner; DROP PROCEDURE $SCHEMA.process_blocks(hive.blocks_range)" || return 1
    if out="$(haf_app_driver.py --app="$APP_NAME" \
            --postgres-url="$BTRACKER_TEST_DB_URL?application_name=btracker_block_processing&options=-c%20role%3Dbtracker_owner" \
            --lock="$APP_NAME" --stop-at-block="$(current_block)" --startup-marker='' 2>&1)"; then
        echo "the block processor ran without its entry procedure"; return 1
    fi
    grep -F "reinstall the application" <<< "$out" \
        || { echo "the block processor failed without asking for a reinstall:"; tail -20 <<< "$out"; return 1; }
    install_again > /dev/null || { echo "reinstall restoring the entry procedure failed"; return 1; }
    registered_as "$APP_NAME"
}

# The hafd tables tests/mocks/install_mock_data.sh writes, with the privilege it
# needs on each.
MOCK_WRITES="('hafd.blocks', 'INSERT'), ('hafd.operations', 'INSERT'), ('hafd.custom_json_types', 'INSERT'),
             ('hafd.accounts', 'INSERT'), ('hafd.applied_hardforks', 'INSERT'),
             ('hafd.hive_state', 'UPDATE'), ('hafd.contexts', 'UPDATE')"

# CI's pattern-test-with-mock-data in the clone: the mock blocks (block 90,000,000
# on) inserted into HAF's base tables, processed on top of the synced 5M blocks,
# then tests/tavern/patterns-mock. The clone keeps the mock blocks, so this runs
# after every step that expects the chain to end at block 5,000,000.
mock_patterns() {
    local missing last
    missing="$(q -Atc "SELECT string_agg(p || ' on ' || t, ', ') FROM (VALUES $MOCK_WRITES) w(t, p)
                        WHERE NOT has_table_privilege(t, p)")" || return 1
    if [ -n "$missing" ]; then
        echo "the shared HAF's haf_shared_consumer lacks $missing, which tests/mocks/install_mock_data.sh needs (granted by provider haf/haf)"
        return "$SKIPPED"
    fi
    bash tests/mocks/install_mock_data.sh --url="$BTRACKER_TEST_DB_URL" || return 1
    last="$(q -Atc "SELECT max_block FROM btracker_backend.get_mock_block_range()")" || return 1
    # The synced context is attached and forking, so HAF gives it only blocks up to
    # its own irreversible_block (no hived raises it here), which the mock install
    # leaves one below the mock range: the driver would wait forever.
    q -c "UPDATE hafd.contexts SET irreversible_block = $last WHERE name = '$SCHEMA'" > /dev/null || return 1
    process_blocks_to "$last" || return 1
    python3 .aidev/btracker_tavern.py "$out" patterns-mock
}

uninstall() {
    local left
    (cd "$stage" && bash scripts/uninstall_app.sh --postgres-url="$BTRACKER_TEST_DB_URL") || return 1
    # The uninstall leaves btracker_endpoints and btracker_backend to its DROP OWNED,
    # which the staged copy cannot run.
    q -c "DROP SCHEMA IF EXISTS btracker_endpoints, btracker_backend CASCADE" || return 1
    left="$(q -Atc "select count(*) from pg_namespace where nspname in ('$SCHEMA','btracker_endpoints','btracker_backend')")" || return 1
    q -Atc "select hive.app_context_exists('$SCHEMA')" | grep -qx f || { echo "context $SCHEMA survived the uninstall"; return 1; }
    [ "$left" = 0 ] || { echo "$left btracker schemas survived the uninstall"; return 1; }
    synced=""
    install
}

for s in "$@"; do
    case "$s" in
        shellcheck) step shellcheck run_shellcheck ;;
        sql-registered) step sql-registered sql_registered ;;
        rewriter-map) step rewriter-map python3 -m pytest -p no:cacheprovider tests/rewriter/test_argument_map.py ;;
        install) step install install ;;
        sync) step sync needs_clone sync_blocks ;;
        parallel) step parallel needs_sync parallel_sync ;;
        parity) step parity needs_clone parity ;;
        maintenance) step maintenance needs_sync maintenance ;;
        regression) step regression needs_sync regression ;;
        tavern) step tavern needs_sync python3 .aidev/btracker_tavern.py "$out" ;;
        rewriter) step rewriter needs_sync python3 .aidev/btracker_rewriter.py "$out" ;;
        tavern-mock) step tavern-mock needs_sync mock_patterns ;;
        reinstall) step reinstall needs_clone reinstall ;;
        registry) step registry needs_clone registry ;;
        uninstall) step uninstall needs_clone uninstall ;;
        *) echo "unknown step: $s" >&2; exit 2 ;;
    esac
done
python3 .aidev/junit_cases.py "$out/junit.xml" "$suite" "$cases"
exit "$status"
