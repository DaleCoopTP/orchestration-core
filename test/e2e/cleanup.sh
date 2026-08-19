#!/bin/sh
set -eu

prefix="${E2E_PROJECT_PREFIX:-}"
case "$prefix" in
  orchestration-e2e-*) ;;
  *) printf '%s\n' "refusing unsafe E2E project prefix" >&2; exit 2 ;;
esac

docker compose ls --format json | tr '{' '\n' | sed -n 's/.*"Name":"\([^"]*\)".*/\1/p' | while IFS= read -r project; do
  case "$project" in
    "$prefix"-*)
      docker compose -p "$project" -f compose.yaml -f test/e2e/compose.e2e.yaml down --volumes --remove-orphans
      ;;
  esac
done
