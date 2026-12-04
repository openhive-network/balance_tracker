#! /bin/bash

# credits: https://gitlab.syncad.com/hive/HAfAH/-/blob/master/scripts/generate_version_sql.bash
# usage: ./generate_version_sql.sh root_project_dir
# example: ./generate_version_sql.sh $PWD
# example: ./generate_version_sql.sh /var/my/sources
# example: ./generate_version_sql.sh /sources/submodules/btracker /sources/.git/modules/submodules/btracker

set -euo pipefail

SCRIPT_DIR="$(dirname "${BASH_SOURCE[0]}")"
PATH_TO_SQL_VERSION_FILE="$SCRIPT_DIR/set_version_in_sql.pgsql"
GIT_WORK_TREE=$1
GIT_DIR=${2:-"$1/.git"}


# An AIDEV publish builds from a `git archive` export with no .git; its image names
# the commit through BTRACKER_GIT_HASH, which install_app.sh applies instead of this file.
if [ ! -e "$GIT_DIR" ]; then
  echo "TRUNCATE TABLE version; INSERT INTO version(git_hash) VALUES ('unspecified (built without git; BTRACKER_GIT_HASH not set)');" > "$PATH_TO_SQL_VERSION_FILE"
  exit 0
fi

# Use $() instead of legacy backtick notation.
# Rationale:  https://www.shellcheck.net/wiki/SC2006
GIT_HASH=$(git --git-dir="$GIT_DIR" --work-tree="$GIT_WORK_TREE" rev-parse HEAD)

echo "TRUNCATE TABLE version; INSERT INTO version(git_hash) VALUES ('$GIT_HASH');" > "$PATH_TO_SQL_VERSION_FILE"