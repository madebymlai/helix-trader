#!/usr/bin/env bash
# Tests scripts/plan-ci.bash on throwaway repositories, each a push or pull
# request whose changed files decide whether the rust job runs.

set -euo pipefail

SCRIPT="$(cd "$(dirname "$0")" && pwd)/plan-ci.bash"
ROOT="$(mktemp -d)"
trap 'rm -rf "$ROOT"' EXIT
# A git hook's variables would point the throwaway repositories at this one
unset GIT_DIR GIT_INDEX_FILE GIT_WORK_TREE
failures=0

commit() {
  git -C "$1" add -A
  git -C "$1" -c user.name=tests -c user.email=tests@example.com -c commit.gpgsign=false \
    commit -qm "$2"
}

# A repository on develop with a README, a guide, a crate and CI
new_repo() {
  local repo="$ROOT/$1"

  mkdir -p "$repo/docs" "$repo/src" "$repo/.github/workflows"
  git -c init.defaultBranch=develop init -q "$repo"
  printf '# Project\n' > "$repo/README.md"
  printf '# Guide\n' > "$repo/docs/guide.md"
  printf '# Module\n' > "$repo/src/README.md"
  printf 'pub fn run() {}\n' > "$repo/src/lib.rs"
  printf '[package]\nname = "project"\n' > "$repo/Cargo.toml"
  printf 'name: ci\n' > "$repo/.github/workflows/ci.yml"
  commit "$repo" "Initial state"
  printf '%s' "$repo"
}

# Plans in the repository and checks the plan says rust=$6
expect() {
  local name="$1" repo="$2" event="$3" base_ref="$4" before="$5" expected="$6"
  local output="$ROOT/$name.output"

  : > "$output"
  (cd "$repo" && EVENT_NAME="$event" BASE_REF="$base_ref" BEFORE_SHA="$before" \
    GITHUB_OUTPUT="$output" bash "$SCRIPT" > /dev/null)

  if [[ "$(cat "$output")" != "rust=$expected" ]]; then
    echo "$name: expected rust=$expected, got '$(cat "$output")'"
    failures=$((failures + 1))
  fi
}

# Pushes a commit of the change the remaining arguments make
push_case() {
  local name="$1" expected="$2" repo base
  shift 2
  repo="$(new_repo "$name")"
  base="$(git -C "$repo" rev-parse HEAD)"
  (cd "$repo" && "$@")
  commit "$repo" "$name"
  expect "$name" "$repo" push "" "$base" "$expected"
}

push_case docs false sh -c 'echo more >> docs/guide.md'
push_case module-readme false sh -c 'echo more >> src/README.md'
push_case other-workflow false sh -c 'echo "name: weekly" > .github/workflows/weekly.yml'
push_case tooling false sh -c 'mkdir scripts && echo "echo" > scripts/check.sh'
push_case rust true sh -c 'echo "pub fn stop() {}" >> src/lib.rs'
push_case ci-workflow true sh -c 'echo "on: push" >> .github/workflows/ci.yml'
push_case docs-and-manifest true sh -c 'echo more >> docs/guide.md && echo "version = \"1.0.0\"" >> Cargo.toml'
push_case deleted-readme true git rm -q README.md

repo="$(new_repo new-branch)"
expect new-branch "$repo" push "" 0000000000000000000000000000000000000000 true
expect unknown-push-base "$repo" push "" 1111111111111111111111111111111111111111 true

# A pull request changing only docs, while develop has moved on with Rust
repo="$(new_repo pull-request)"
base="$(git -C "$repo" rev-parse HEAD)"
echo "pub fn stop() {}" >> "$repo/src/lib.rs"
commit "$repo" "Change Rust on develop"
git -C "$repo" update-ref refs/remotes/origin/develop HEAD
git -C "$repo" switch -qc feature "$base"
echo more >> "$repo/docs/guide.md"
commit "$repo" "Change docs"
expect pull-request "$repo" pull_request develop "" false
expect unknown-base-branch "$repo" pull_request main "" true

if (cd "$repo" && EVENT_NAME=pull_request BASE_REF="" GITHUB_OUTPUT=/dev/null \
  bash "$SCRIPT" > /dev/null 2>&1); then
  echo "missing-base-ref: expected a failure"
  failures=$((failures + 1))
fi

if ((failures > 0)); then
  exit 1
fi

echo "plan-ci.bash: all cases pass"
