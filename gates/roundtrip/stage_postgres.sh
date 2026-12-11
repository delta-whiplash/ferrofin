#!/usr/bin/env bash
# The PostgreSQL stage of a round-trip route (--via-postgres), sourced by run.sh between Ferrofin's stop and
# the export: the SQLite database Ferrofin left is copied into a scratch PostgreSQL database and back into a
# fresh SQLite file with `ferrofin-server db-migrate` (from the image under test, in a container of its own on
# the host's network), and that file replaces the one the export reads. The Jellyfin boot at the end then
# proves the export still works after SQLite -> PostgreSQL -> SQLite, and every table and row survived it.
# The scratch database is made per route and dropped after it (and by run.sh's cleanup if the run stops
# meanwhile), so concurrent runs never share one; the database the URL names is only where it is created from.
# It uses run.sh's state: route, dst, the settings, TAG, POSTGRES_URL, PG_SCRATCH, MADE, and why[] through
# check and mark.
# shellcheck disable=SC2154  # run.sh sets what this reads

# rt_pg_url_db <url> <database>: the PostgreSQL URL with its database replaced (host, port, user, password
# and options kept).
rt_pg_url_db() {
  python3 - "$1" "$2" <<'PY'
import sys
from urllib.parse import urlsplit, urlunsplit

url, database = sys.argv[1], sys.argv[2]
parts = urlsplit(url)
print(urlunsplit(parts._replace(path="/" + database)))
PY
}

# rt_pg_scratch <run id> <route>: the scratch database of one route of one run: a PostgreSQL identifier (at
# most 63 bytes), the run id shortened so the route stays readable.
rt_pg_scratch() {
  printf 'ferrofin_rt_%s_%s\n' "${1:0:24}" "$2" | tr -c 'a-z0-9_\n' '_' | cut -c1-63
}

# rt_pg_redact <text>: a line with any password in a URL hidden, for the report.
rt_pg_redact() { sed -E 's#(://[^:/@]+:)[^@]*@#\1***@#g' <<<"$1"; }

# rt_pg_psql <psql arguments…>: psql, never prompting for a password (a gate must not wait on a terminal)
# and bounded as a docker call is.
rt_pg_psql() { timeout --kill-after="$RT_KILL_AFTER" "$ROUNDTRIP_DOCKER_TIMEOUT" psql -w -X "$@"; }

# rt_pg_drop: drop the scratch database this run made, if it made one; run.sh's cleanup calls it too, so a
# stopped run leaves none behind. Status 1 (with the database still named) when it cannot be dropped now.
rt_pg_drop() {
  [ -n "$PG_SCRATCH" ] || return 0
  if rt_pg_psql "$POSTGRES_URL" -q -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS \"$PG_SCRATCH\"" >/dev/null 2>&1; then
    PG_SCRATCH=''
    return 0
  fi
  return 1
}

# rt_pg_leg_reason <status> <start> <log> <what>: why one db-migrate container failed, from its status and the
# last line it printed.
rt_pg_leg_reason() {
  local rc=$1 start=$2 log=$3 what=$4 last
  if [ "$rc" = 124 ] || { [ "$rc" = 137 ] && [ $((SECONDS - start)) -ge "$SCAN_TIMEOUT" ]; }; then
    printf '%s had no result within %s s\n' "$what" "$SCAN_TIMEOUT"
    return 0
  fi
  last=$(grep -v '^[[:space:]]*$' "$log" | tail -n 1 | sed 's/^[[:space:]]*//')
  printf '%s failed with status %s%s\n' "$what" "$rc" "${last:+: $(rt_pg_redact "$last")}"
}

# rt_pg_leg <name> <cidfile> <from> <to> <log>: one `db-migrate` in a container of the image under test, the
# route mounted at /route, on the host's network (the database is a service of the host's), its output in
# <log>. Its status.
rt_pg_leg() {
  local name=$1 cid=$2 from=$3 to=$4 log=$5
  MADE+=("$cid")
  rt_run_once "$SCAN_TIMEOUT" "$name" "$cid" "$TAG" --network host -v "$dst:/route" -- \
    db-migrate --from "$from" --to "$to" >"$log" 2>&1
}

# pg_stage: status 0 when the round trip left the database the export reads; 1 (with the reasons in why[])
# when not.
pg_stage() {
  local name cid scratch url rc start last from=${#why[@]}
  scratch=$(rt_pg_scratch "$RUN_ID" "$route")
  if ! url=$(rt_pg_url_db "$POSTGRES_URL" "$scratch"); then
    why+=("cannot read the PostgreSQL URL")
    mark PostgreSQL "the database is copied into PostgreSQL"
    return 1
  fi
  if [ ! -f "$dst/ferrofin/data/jellyfin.db" ]; then
    why+=("no database at $dst/ferrofin/data/jellyfin.db to copy")
    mark PostgreSQL "the database is copied into PostgreSQL"
    return 1
  fi
  if ! { mkdir -p "$dst/pg" && rm -f "$dst/pg/jellyfin.db"; }; then
    why+=("cannot create $dst/pg")
    mark PostgreSQL "the database is copied into PostgreSQL"
    return 1
  fi
  # a scratch database of its own, empty for the copy in: one a stopped run left with this id is dropped first
  if ! rt_pg_psql "$POSTGRES_URL" -q -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS \"$scratch\"" \
      -c "CREATE DATABASE \"$scratch\"" >"$dst/pg-create.log" 2>&1; then
    last=$(rt_pg_redact "$(tail -n 1 "$dst/pg-create.log")")
    why+=("cannot create the scratch database $scratch${last:+: $last}")
    mark PostgreSQL "the database is copied into PostgreSQL"
    return 1
  fi
  PG_SCRATCH=$scratch
  cid=$dst/pg-in.cid name=$(rt_name "$RUN_ID" "$route" postgres-in)
  start=$SECONDS
  rt_pg_leg "$name" "$cid" "sqlite:///route/ferrofin/data/jellyfin.db" "$url" "$dst/pg-in.log"
  rc=$?
  rt_remove "$cid"
  [ "$rc" = 0 ] || why+=("$(rt_pg_leg_reason "$rc" "$start" "$dst/pg-in.log" "the copy into PostgreSQL")")
  mark PostgreSQL "the database is copied into PostgreSQL"
  if [ "${#why[@]}" = "$from" ]; then
    # and back into a fresh file, which the export then reads instead of Ferrofin's
    cid=$dst/pg-out.cid name=$(rt_name "$RUN_ID" "$route" postgres-out)
    start=$SECONDS
    rt_pg_leg "$name" "$cid" "$url" "sqlite:///route/pg/jellyfin.db" "$dst/pg-out.log"
    rc=$?
    rt_remove "$cid"
    [ "$rc" = 0 ] || why+=("$(rt_pg_leg_reason "$rc" "$start" "$dst/pg-out.log" "the copy back to SQLite")")
    mark PostgreSQL "and back to SQLite, which the export reads"
    if [ "${#why[@]}" = "$from" ]; then
      # the native route's data/jellyfin.db is a link to ferrofin.db: write through it, so both stay one
      # file; a stale WAL of the database replaced would be replayed into the returned one
      rm -f -- "$dst/ferrofin/data/jellyfin.db-wal" "$dst/ferrofin/data/jellyfin.db-shm" \
        "$dst/ferrofin/ferrofin.db-wal" "$dst/ferrofin/ferrofin.db-shm"
      if [ -L "$dst/ferrofin/data/jellyfin.db" ]; then
        cp "$dst/pg/jellyfin.db" "$dst/ferrofin/data/jellyfin.db" ||
          why+=("cannot write the returned database through its link")
      else
        mv "$dst/pg/jellyfin.db" "$dst/ferrofin/data/jellyfin.db" ||
          why+=("cannot move the returned database into place")
      fi
    fi
  fi
  rt_pg_drop || echo "roundtrip: cannot drop the scratch database $PG_SCRATCH now; the run's cleanup tries again" >&2
  [ "${#why[@]}" = "$from" ]
}
