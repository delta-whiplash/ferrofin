#!/usr/bin/env bash
# Requirement traceability gate for a specification's numbered requirements.
#
#   check-requirements.sh
#
# Every id in the specification must appear in the requirements file, and every
# entry marked `proof` must match at least one nextest test whose name carries
# the id as a token, lowercased with `_` and bounded by non-alphanumerics
# (PG-01 -> pg_01, matching pg_01_roundtrip or x_pg_01 but not pg_010). An entry
# marked `todo` is
# reported, not failed, so the gate ratchets as proofs land. Adding a
# requirement to one file and not the other fails.
#
# Paths default to the PostgreSQL/HA specification; the bats test overrides them
# with REQUIREMENTS_SPEC / REQUIREMENTS_FILE.

set -uo pipefail

root=$(git rev-parse --show-toplevel 2>/dev/null || pwd)
spec=${REQUIREMENTS_SPEC:-$root/docs/investigations/postgres-ha-distributed.md}
requirements=${REQUIREMENTS_FILE:-$root/gates/requirements/postgres-ha.txt}

fail=0

doc_ids=$(grep -oE '\b(PG|RT|HA|DT|Q)-[0-9]+\b' "$spec" | sort -u)
file_ids=$(awk 'NF && $1 !~ /^#/ {print $1}' "$requirements" | sort -u)

while read -r id; do
  [ -n "$id" ] || continue
  if ! printf '%s\n' "$file_ids" | grep -qx "$id"; then
    echo "missing from $requirements: $id"
    fail=1
  fi
done <<< "$doc_ids"

while read -r id; do
  [ -n "$id" ] || continue
  if ! printf '%s\n' "$doc_ids" | grep -qx "$id"; then
    echo "not in the specification: $id"
    fail=1
  fi
done <<< "$file_ids"

proof_ids=$(awk 'NF && $1 !~ /^#/ && $2 == "proof" {print $1}' "$requirements")
todo=$(awk 'NF && $1 !~ /^#/ && $2 == "todo" {c++} END {print c+0}' "$requirements")
proof=$(awk 'NF && $1 !~ /^#/ && $2 == "proof" {c++} END {print c+0}' "$requirements")

if [ -n "$proof_ids" ]; then
  if ! tests=$(cargo nextest list --workspace --message-format json 2>/dev/null); then
    echo "cargo nextest list failed; cannot check the proof entries"
    fail=1
  else
    # nextest's JSON lists each test as a key: "name":{"kind":"test",...}.
    tests=$(printf '%s' "$tests" | grep -oE '"[^"]+":\{"kind":"test"' | sed 's/":{.*//; s/^"//')
    while read -r id; do
      [ -n "$id" ] || continue
      needle=$(printf '%s' "$id" | tr 'A-Z-' 'a-z_')
      if ! printf '%s\n' "$tests" | grep -qE "(^|[^a-z0-9])${needle}([^0-9]|$)"; then
        echo "no test proves $id (expected a test name carrying the token ${needle})"
        fail=1
      fi
    done <<< "$proof_ids"
  fi
fi

echo "requirements: $proof proof, $todo todo"
exit "$fail"
