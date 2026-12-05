#!/usr/bin/env bash
# Plans CI's jobs from the files a push or pull request changes, writing
# rust=true or rust=false to $GITHUB_OUTPUT. The rust job builds, lints and
# tests the workspace, so it runs unless every changed file still exists and
# builds no Rust: docs and Markdown, the workflows other than ci.yml and the
# GitHub templates, and the pre-commit job's own tooling. A deleted file, a new
# branch or a base that cannot be found runs it. It follows Nautilus'
# scripts/ci/plan.sh.
#
# EVENT_NAME  github.event_name: push or pull_request
# BASE_REF    github.base_ref, the branch a pull request merges into
# BEFORE_SHA  github.event.before, the branch's head before a push

set -euo pipefail

plan() {
  echo "rust=$1" >> "$GITHUB_OUTPUT"
  echo "$2"
  exit 0
}

builds_no_rust() {
  [[ -f "$1" ]] || return 1
  case "$1" in
    .github/workflows/ci.yml) return 1 ;;
    docs/* | *.md | .github/* | scripts/* | .pre-commit-hooks/* | .nautilus-engineering/*) return 0 ;;
    .pre-commit-config.yaml | .nautilus-engineering.lock | .markdownlint.jsonc | .yamllint.yaml | .yamlfmt | .taplo.toml | .gitignore | LICENSE) return 0 ;;
    *) return 1 ;;
  esac
}

if [[ "$EVENT_NAME" == "pull_request" ]]; then
  if [[ -z "${BASE_REF:-}" ]]; then
    echo "::error::BASE_REF is required for pull_request events" >&2
    exit 1
  fi

  base="$(git merge-base "origin/$BASE_REF" HEAD 2> /dev/null)" ||
    plan true "No merge base with origin/$BASE_REF: running the rust job"
else
  base="${BEFORE_SHA:-}"

  if [[ -z "$base" || "$base" =~ ^0+$ ]] || ! git cat-file -e "$base^{commit}" 2> /dev/null; then
    plan true "No base for this push: running the rust job"
  fi
fi

while IFS= read -r file; do
  [[ -z "$file" ]] && continue
  builds_no_rust "$file" || plan true "$file can change the build: running the rust job"
done < <(git diff --no-renames --name-only "$base" HEAD)

plan false "No changed file builds Rust: skipping the rust job"
