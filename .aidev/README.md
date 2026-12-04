# Balance tracker under AIDEV

AIDEV verifies changes to this repository through the slots in `project.yaml`,
integrates them into `aidev/integration`, and people merge that into `develop`
through merge requests (as in hive/HAfAH and hive/hivemind). Merge those merge
requests **keeping the source branch**: `aidev/integration` is protected, and
AIDEV's running work is based on it. GitLab CI doesn't run for AIDEV branches
(`ai/*`, `session/*`, pushes to `aidev/integration`); see `.gitlab-ci.yml`
`workflow:`. A change confined to `.aidev/` doesn't need CI's sync either
(`HAF_APP_SKIP_PATTERNS`).

## Suites

`.aidev/run-checks.sh <suite> <step>...` runs the named steps and writes
`test-results/<suite>/junit.xml`, one test case per step, with the step's log tail as
the failure body. `tavern` and `tavern-mock` also write one case per test (`tavern.xml`,
`tavern-mock.xml`).

| Step | What |
|---|---|
| `shellcheck` | ShellCheck at error severity on every `*.sh` under `scripts/`, `docker/` and `tests/`, and at its default severity on `.aidev/`'s own scripts |
| `sql-registered` | every `.sql` file under `db/`, `backend/` and `endpoints/` is applied by `scripts/install_app.sh` |
| `rewriter-map` | `tests/rewriter/test_argument_map.py`: `endpoints/rpc_arguments.lua` names every `btracker_endpoints` function with exactly its SQL parameters, each difference named as function and parameter. Reads files only. A map not regenerated (`scripts/openapi_rewrite.sh`) after an endpoint or parameter was added makes the rewriter pass that parameter to PostgREST as a filter |
| `install` | a per-run copy-on-write clone of the shared HAF (below), `scripts/install_app.sh` into it as `haf_shared_consumer`; the context `btracker_app` must exist afterwards |
| `sync` | the candidate's own block processing over the clone's 5,000,000 blocks, run as `scripts/process_blocks.sh` runs it in the production image (`haf_app_driver.py --app=btracker_app --lock=balance_tracker --stop-at-block=5000000`, as `btracker_owner`), then `finalize_massive_sync('btracker_app')` and `ANALYZE`, as CI's `sync` job does; before finalize both history tables must have been ANALYZEd by the sync itself. About 4 minutes |
| `parallel` | `tests/parallel_sync/run_test.sh`, right after `sync`: a second instance (`hafbe_bal`, registered as `haf_block_explorer`) synced to the same block by the concurrent massive sync (`scripts/btracker_parallel.py`, parallelism 4), a worker backend and then the driver process killed mid-batch, at least two worker backends busy at once; finalized and compared with `btracker_app` table by table (`compare_schemas.sql`); then `btracker_app` reinstalled and `hafbe_bal` uninstalled. About 2 minutes |
| `parity` | `tests/parity/*.sql`: the SQL port of the impacted-balances visitor against HAF's C implementation (CI's `setup-scripts-test`, test 3) |
| `regression` | `tests/regression` (CI's `regression-test`): every account's balances at block 5,000,000 against hived's `database_api.list_accounts` dump `accounts_dump.json.gz`; no account may differ. The dump is loaded server-side (one `COPY`, then `btracker_test.load_expected_account` per row in one statement) instead of by `load_expected_balances.py`'s one round trip per account |
| `maintenance` | `tests/maintenance/*.sql` (with `-v schema=btracker_app`): the history tables' insert-only autovacuum reloptions, no HAF vacuum request for them from the sync, finalize or a post-finalize MASSIVE catch-up (which must not rewrite or ANALYZE them either), and the post-finalize `'freeze'` request, against a test double when the shared HAF has no request kind (hive/haf#360) |
| `tavern` | `.aidev/btracker_tavern.py`: the tavern pattern tests `tests/tavern/patterns-mainnet` (CI's `pattern-test`) against PostgREST over the clone, configured as `docker/docker-compose.yml`'s `backend-postgrest` (schema `btracker_endpoints`, anonymous role `btracker_user`, extra search path `btracker_app`), 4 xdist workers, run from a copy in `test-results/<suite>/tavern/` (the comparator writes each answer beside its test) |
| `rewriter` | `.aidev/btracker_rewriter.py`: `tests/rewriter` (CI's `rewriter-test`) through a postgrest-rewriter image built from `Dockerfile.rewriter` in the checkout, 4 xdist workers, one junit case per test in `rewriter.xml`. In AIDEV's gates the image is the rewriter stack's (`sandbox.compose`, `.aidev/rewriter-stack/compose.yml`, below): the step serves PostgREST over the clone in the runtime container and registers it with the stack's `balance-tracker-postgrest`, the forwarder the nginx template proxies to. Without that stack it builds and runs the image itself through a docker daemon, beside a PostgREST container over the clone (`docker/docker-compose-test.yml`'s image, `POSTGREST_IMAGE` overrides it), both on loopback ports the tests must share. With neither it **reports skipped**, the reason in the junit case |
| `reinstall` | `scripts/install_app.sh` again over the installed, synced schema — an upgrade in place, as CI's `setup-scripts-test` — and the synced block must not move; the history tables' reloptions, reset beforehand, must be back |
| `tavern-mock` | CI's `pattern-test-with-mock-data` in the clone: `tests/mocks/install_mock_data.sh` (as `haf_shared_consumer`) inserts the mock blocks from block 90,000,000 into `hafd.blocks` and `hafd.operations` (with their `hafd.custom_json_types` ids, the `steem.dao`/`hive.fund` accounts, simulated HF24 and HF26 in `hafd.applied_hardforks`, and `hafd.hive_state`/`hafd.contexts` moved to the mock range), the candidate's block processing runs on top of the synced 5M blocks to the last mock block, and `.aidev/btracker_tavern.py` runs `tests/tavern/patterns-mock` as `tavern` runs the mainnet patterns, one case per test in `tavern-mock.xml`, the answers kept in `test-results/<suite>/tavern/patterns-mock/`. The clone keeps the mock blocks, so it comes after every step that expects the chain to end at block 5,000,000 (`tavern`, `rewriter`, `reinstall`, `registry`) and before `uninstall`. Where the consumer may not write one of those tables it **reports skipped**, naming the missing privileges (below) |
| `uninstall` | `scripts/uninstall_app.sh` (without its role statements), the leftover `btracker_endpoints`/`btracker_backend` schemas dropped, the context and the three schemas checked gone, then `install` again from scratch |

The install steps copy `db/ backend/ endpoints/ scripts/` to a scratch directory and
write `scripts/set_version_in_sql.pgsql` there (`git rev-parse HEAD`, or `aidev` when the
checkout has no usable git), because a workflow checkout may have no `.git`.

| Slot | Steps | Shared HAF |
|---|---|---|
| quick | shellcheck, sql-registered, rewriter-map | no |
| coverage | shellcheck, sql-registered | no |
| full, canary | quick's plus install, sync, parallel, parity, regression, maintenance, tavern, rewriter, reinstall, registry, tavern-mock, uninstall | yes |
| baseline | install, sync, parity, regression, tavern | yes |

`static` and `system` are unbound: AIDEV runs neither for a project. `uninstall` needs
a shared HAF whose `hive.app_remove_context` lets a non-admin context owner remove its
index dependencies (hive/haf#371); an older one fails it with `permission denied for
table indexes_constraints`.

## Checking a change while implementing it

Run only the steps the change touches, and leave the whole suite to the workflow: the
`full` gate runs every step after implementation anyway, so a `full` run of your own
(`aidev test run --slot full`, or `aidev test affected`, which adds `full` for any diff
it does not confine to `quick`, even one to `.aidev/README.md` alone) only repeats it,
takes 8 to 10 minutes and outlives the Bash tool's 600 s limit. Use `aidev test run
--slot quick` for the `quick` steps instead. Arguments after `aidev test run --slot full
--` don't narrow it: they are appended after the slot's own step list, so the whole
suite still runs.

| The change | Steps | About |
|---|---|---|
| a shell script | `shellcheck` (`aidev test run --slot quick`) | seconds |
| a `.sql` file added, removed or renamed | `sql-registered` (`aidev test run --slot quick`) | seconds |
| SQL that only has to install: a type, a table, an endpoint's or helper's definition | `install` | 10 s |
| the install or upgrade path: `scripts/install_app.sh`, a schema change, reloptions | `install reinstall`, and `install uninstall` for `scripts/uninstall_app.sh` | under a minute |
| `tests/parity`, or the impacted-balances port it checks (`backend/operation_parsers/`) | `install parity` | under a minute |
| block processing: `db/process_*.sql`, an operation parser | `install sync regression` | 5 to 7 minutes |
| the concurrent massive sync: `db/parallel_sync.sql`, `scripts/btracker_parallel.py`, a processor added or moved | `install sync parallel` | 6 to 9 minutes |
| what a query returns: `endpoints/`, `backend/endpoint_helpers/` | `install sync tavern`, and `tavern-mock` for an endpoint `tests/tavern/patterns-mock` covers | 5 to 7 minutes |
| `tests/mocks`, `tests/tavern/patterns-mock`, or processing of hardfork behaviour after block 5,000,000 | `install sync tavern-mock` | 5 to 7 minutes |
| an endpoint's parameters, `endpoints/rpc_arguments.lua` | `rewriter-map` (`aidev test run --slot quick`) | seconds |
| `Dockerfile.rewriter`, `docker/balance_tracker_nginx.conf.template`, `endpoints/rewrite_rules.conf`, `tests/rewriter` | `install sync rewriter` (`aidev test run --slot full`, or by hand where docker runs, below) | 6 to 8 minutes |
| the history tables, their vacuum requests or `finalize_massive_sync` | `install sync maintenance` | 5 to 7 minutes |

`sync` is the cost: about 4 minutes on a quiet host and up to 10 under load, while
`install`, `parity`, `reinstall` and `uninstall` take seconds to a minute each and
`regression` 1 to 2 minutes. `sync` needs `install`; `parity`, `reinstall` and
`uninstall` need only `install`; `parallel`, `regression`, `maintenance`, `tavern` and
`tavern-mock` need `sync`.
Put every step you want from one sync into one run rather than syncing twice. The steps
after `shellcheck` and `sql-registered` need the shared HAF: run them in the test image
as in [the shared HAF](#the-shared-haf-sandboxexternal) section below, naming the steps,
e.g. `.aidev/run-checks.sh dev install sync regression`; `aidev fixture list` names the
shared HAF's host and port. The result is in `test-results/dev/` (`cases.tsv`, one line
per step with its seconds; `<step>.log`).

A run that includes `sync` can exceed the Bash tool's 600 s limit: start it in the
background (`run_in_background`, output to `$TMPDIR`) and read
`test-results/dev/cases.tsv` when it reports back, rather than waiting it out in one
foreground call or polling it with long `sleep`s. A run the tool kills reports nothing,
and may leave its clone for the provider to reap.

## What the checks cannot see

The checks have the chain up to block 5,000,000 and nothing else. Not covered, and left
to GitLab CI:

- `tests/tavern/patterns-mock` (CI's `pattern-test-with-mock-data`) while the shared
  HAF's consumer may not write the tables `tests/mocks/install_mock_data.sh` writes:
  `tavern-mock` then reports skipped, naming the missing privileges. On 2026-12-04 the
  consumer had INSERT on `hafd.blocks` and `hafd.operations` and UPDATE on
  `hafd.hive_state` and `hafd.contexts`, but no INSERT on `hafd.custom_json_types`,
  `hafd.accounts` or `hafd.applied_hardforks`; the grants are the provider's (haf/haf),
  and the checks never escalate past the consumer. Behaviour of hardforks after block
  5,000,000 (HF24 delayed voting, HF25 recurrent transfers, HF26 RC delegations) is
  tested only by those patterns. CI's mock job also runs
  `tests/maintenance/cleared_accounts_batch.sql` and `withdraw_delayed_vests.sql` over
  the mock blocks; `tavern-mock` does not.
- the JMeter `performance-test` and the python API client tests (they need CI's
  generated client).

A new or changed pattern (`*.pat.json`) is expected output, and an AIDEV worker can only
derive it from existing ones by shape: it has no way to produce a value the chain
gives. For a new pattern, run the checks with the test's `.pat.json` as `{}`: the
comparator writes the actual answer next to the copied test
(`test-results/<suite>/tavern/patterns-mainnet/<endpoint>/<name>.out.json`, or
`patterns-mock/` from `tavern-mock`; where that step is skipped, CI's
`pattern-test-with-mock-data` job writes the same `*.out.json`). **Check
each value against independent data** (a hived node, a block explorer) before it
becomes a pattern: an unchecked `.out.json` records whatever bug the change has as the
expected value.

## The shared HAF (`sandbox.external`)

The slots without `stack: false` declare `sandbox.external: [{name: haf, provider:
haf/haf}]`: a HAF replayed to block 5000000 that an AIDEV session of the `haf` project
hosts for every HAF app's checks. AIDEV hands the suite its address as
`AIDEV_EXTERNAL_HAF_HOST`/`_PORT` and lets the runtime container reach it and nothing
else; when it is down the slot is refused as environmental, naming the provider.

`run-checks.sh` connects as `haf_shared_consumer` (trusted from the fleet LAN, no
password) and, at the first step that needs it:

1. `select haf_shared.clone_run_database('<run id>')` in database `haf_shared` returns
   `run_<run id>`, a copy-on-write clone (about a second); the run id is
   `btracker-<suite>-<UTC time>-<random>`, so concurrent runs never share a clone;
2. grants `CREATE, CONNECT` on the clone to `btracker_owner` and `btracker_user` (the
   shared HAF creates both roles, as `db/builtin_roles.sql` does, and makes the
   consumer a member of `btracker_owner`);
3. installs from the staged copy, whose `db/builtin_roles.sql` is empty (a
   non-superuser cannot run it even when the roles exist) and whose uninstall drops
   no role (`DROP OWNED BY` the app's roles would revoke their grants on every other
   run's clone too, database privileges being cluster-wide);
4. on exit, pass or fail, `haf_shared.drop_run_database('<run id>')`; a clone a killed
   run leaves behind is reaped by the provider.

Each run syncs the candidate's own block processing in its clone instead of starting
from a pre-synced balance tracker: a change to an operation parser has to be replayed
with that parser, and 5M blocks take about 4 minutes.

To run the stack checks by hand against the shared HAF (`aidev session status
haf-shared` shows its endpoint):

```bash
image="$(grep -o 'registry[^"]*aidev-tests@sha256:[0-9a-f]*' .aidev/project.yaml)"
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/w" -w /w \
    -e AIDEV_EXTERNAL_HAF_HOST=<host> -e AIDEV_EXTERNAL_HAF_PORT=<port> "$image" \
    .aidev/run-checks.sh full shellcheck sql-registered install sync parity regression maintenance tavern reinstall
```

The `rewriter` step needs docker as well, and the tests' loopback shared with the
daemon's: add `--network host`, the docker socket, the docker client and the socket's
group, e.g. `--network host -v /var/run/docker.sock:/var/run/docker.sock -v
"$(command -v docker)":/usr/local/bin/docker:ro --group-add "$(stat -c %g
/var/run/docker.sock)"`, and name `install sync rewriter`.

## The rewriter stack (`sandbox.compose`)

Every slot that reaches the shared HAF also starts `.aidev/rewriter-stack/compose.yml`,
which AIDEV builds from the tree under test and connects to the run's network under its
service names:

- `rewriter`: `Dockerfile.rewriter`, the image CI publishes as postgrest-rewriter. Its
  entrypoint is wrapped to keep the container up when openresty exits, so a rewrite
  configuration that does not load fails the `rewriter` step (its `/version` never
  answers) rather than refusing the slot's whole stack.
- `balance-tracker-postgrest`: the name the nginx template proxies to, held by
  `rewriter-stack/upstream.py`. nginx resolves that name when it starts, before the
  clone it would serve exists, so the service is a forwarder: the `rewriter` step starts
  PostgREST over the clone in the runtime container on every interface, sends its port
  to `balance-tracker-postgrest:3001`, and from then on port 3000 forwards to it.

The profile's `sandbox.env` tells the step where the stack is (`BTRACKER_REWRITER_URL`,
`BTRACKER_REWRITER_UPSTREAM`). The tests reach the rewriter as `http://rewriter` and
PostgREST on the runtime's loopback. `baseline` starts the stack without using it: a
slot declaring `stack: false` is given no external service either.

`sandbox` is a protected profile section: a change to this declaration runs under the
approved one until it lands, unless a maintainer approves it for the workflow
(`--approve-sandbox-change`); the compose file and `rewriter-stack/` are the candidate's.

## The test runtime image (`runtime/`)

The checks run in a container with your uid, built from `runtime/Dockerfile` on
hive/common-ci-configuration's `haf-app-test-runner:develop` — the image CI's test jobs
run in — which `project.yaml` declares as a followed base (`environment.base`,
`follow: true`). The tool versions (Python, `bash`, `psql`, `shellcheck`, `postgrest`,
`tavern`, `pytest`, `pytest-xdist`, `psycopg2`) are that image's, defined once in
common-ci-configuration's `docker-bake.hcl`; nothing here pins one. The Dockerfile adds
only hive/tests_api (`validate_response`, the tavern tests' comparator) at the commit of
the `tests_api` submodule (`TESTS_API_COMMIT`) and `haf_app_driver.py` from
hive/common-ci-configuration at `DRIVER_COMMIT` (checksum-pinned). Nothing is installed
at run time.

AIDEV resolves the base tag before every run and rebuilds the Dockerfile on it when the
tag or the Dockerfile moves, so a new runner in common-ci-configuration needs no commit
here. `environment.image` is only the seed pin AIDEV's admission reads; it does not have
to follow the base. When `runtime/Dockerfile` changes (e.g. the `tests_api` submodule or
the driver moves), re-pin the seed **in the same commit**:

```bash
.aidev/runtime/build.sh --push   # registry digest if aidev-<input hash> exists, else build + push
# put the printed repo@sha256:<digest> into project.yaml environment.image
```

To build through a pull-through registry cache near the build host, set
`AIDEV_IMAGE_CACHE_BY_REGION` to `region=host:port` pairs, e.g.
`eu=cache.example.org:5001,*=cache2.example.org:5001`: a pair applies when its region is
a label of the host's FQDN, and `*` applies to any other host. Unset, the image is built
straight from `registry.gitlab.syncad.com`.
