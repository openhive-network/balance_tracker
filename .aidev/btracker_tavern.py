#!/usr/bin/env python3
"""Run one tests/tavern pattern directory against PostgREST over the run's clone.

    btracker_tavern.py OUT_DIR [patterns-mainnet|patterns-mock]

As CI's pattern-test (patterns-mainnet, the default, against the balance tracker
synced to block 5000000) and pattern-test-with-mock-data (patterns-mock, once
tests/mocks/install_mock_data.sh's blocks are processed) run them: each test
POSTs to /rpc/<function> at BTRACKER_ADDRESS:BTRACKER_PORT and hive/tests_api's
validate_response compares the answer with the test's .pat.json. The comparator
writes each answer beside its test, so the tests run from a copy in
OUT_DIR/tavern/<patterns>, which keeps those answers as artefacts; a pass leaves
the other directory's copy alone.

Writes OUT_DIR/tavern.xml (patterns-mainnet) or OUT_DIR/tavern-mock.xml
(patterns-mock), one junit case per tavern test, and exits with pytest's status.
"""
import os
import shutil
import subprocess
import sys

from postgrest import serving

HERE = os.path.dirname(os.path.abspath(__file__))
TAVERN_SOURCE = os.path.join(HERE, "..", "tests", "tavern")
REPORTS = {"patterns-mainnet": "tavern", "patterns-mock": "tavern-mock"}
WORKERS = "4"


def main(out: str, patterns: str) -> int:
    os.makedirs(out, exist_ok=True)
    tavern_dir = os.path.abspath(os.path.join(out, "tavern"))
    shutil.rmtree(os.path.join(tavern_dir, patterns), ignore_errors=True)
    others = [name for name in REPORTS if name != patterns]
    shutil.copytree(TAVERN_SOURCE, tavern_dir, ignore=shutil.ignore_patterns(*others), dirs_exist_ok=True)
    report = REPORTS[patterns]
    with serving(os.path.join(out, f"postgrest-{report}.log")) as base:
        host, port = base.removeprefix("http://").rsplit(":", 1)
        env = dict(os.environ, BTRACKER_ADDRESS=host, BTRACKER_PORT=port, TAVERN_DIR=tavern_dir)
        return subprocess.run(
            [sys.executable, "-m", "pytest", "-n", WORKERS, "-p", "no:cacheprovider",
             "--junitxml", os.path.abspath(os.path.join(out, f"{report}.xml")), patterns],
            cwd=tavern_dir, env=env, check=False,
        ).returncode


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3) or (len(sys.argv) == 3 and sys.argv[2] not in REPORTS):
        sys.exit(f"usage: {sys.argv[0]} OUT_DIR [{'|'.join(REPORTS)}]")
    sys.exit(main(sys.argv[1], sys.argv[2] if len(sys.argv) == 3 else "patterns-mainnet"))
