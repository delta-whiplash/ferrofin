#!/usr/bin/env sh
# HA-16/HA-17: the chart renders a safe HA deployment and refuses an unsafe one.
#
#   charts/ferrofin/tests/render.sh        (needs helm; no cluster)
set -eu
chart=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
fail=0

expect() { # expect <description> <needle> <text>
    case "$3" in
        *"$2"*) ;;
        *) echo "FAIL: $1 (missing: $2)"; fail=1 ;;
    esac
}
refute() { # refute <description> <needle> <text>
    case "$3" in
        *"$2"*) echo "FAIL: $1 (unexpected: $2)"; fail=1 ;;
    esac
}
refuses() { # refuses <description> <expected message> <helm args...>
    description=$1; message=$2; shift 2
    if out=$(helm template t "$chart" "$@" 2>&1); then
        echo "FAIL: $1 was rendered"; fail=1
    else
        expect "$description refuses: $message" "$message" "$out"
    fi
}

# Default: one replica, SQLite, Recreate, no HA objects.
default=$(helm template t "$chart")
expect "default is Recreate" "type: Recreate" "$default"
refute "no PDB by default" "kind: PodDisruptionBudget" "$default"
refute "no transcode volume by default" "-transcode" "$default"
refute "no database URL by default" "FERROFIN_DATABASE_URL" "$default"

# HA-17: two processes on one SQLite file are refused.
refuses "two replicas on SQLite" "requires database.type: postgres" --set replicaCount=2
# PostgreSQL needs its URL.
refuses "postgres without a URL" "requires database.postgres.existingSecret" \
    --set replicaCount=1 --set database.type=postgres
# Several replicas need the shared transcode volume and an RWX data volume.
refuses "two replicas without a transcode volume" "requires the shared transcode volume" \
    --set replicaCount=2 --set database.type=postgres --set database.postgres.existingSecret=db \
    --set strategy.type=RollingUpdate --set persistence.config.accessMode=ReadWriteMany
refuses "two replicas on an RWO data volume" "requires persistence.config.accessMode: ReadWriteMany" \
    --set replicaCount=2 --set database.type=postgres --set database.postgres.existingSecret=db \
    --set strategy.type=RollingUpdate --set persistence.transcode.enabled=true

# HA-16: the full HA render.
ha=$(helm template t "$chart" \
    --set replicaCount=2 --set database.type=postgres --set database.postgres.existingSecret=db \
    --set persistence.config.accessMode=ReadWriteMany \
    --set persistence.transcode.enabled=true \
    --set strategy.type=RollingUpdate --set podDisruptionBudget.enabled=true)
expect "the PDB is rendered" "kind: PodDisruptionBudget" "$ha"
expect "the PDB keeps one pod" "minAvailable: 1" "$ha"
expect "preferred anti-affinity" "preferredDuringSchedulingIgnoredDuringExecution" "$ha"
expect "no surge, no unavailable" "maxUnavailable: 0" "$ha"
expect "the data volume is RWX" "ReadWriteMany" "$ha"
expect "the transcode PVC is rendered" "-transcode" "$ha"
expect "preStop sleeps" "sleep 10" "$ha"
expect "the grace period" "terminationGracePeriodSeconds: 120" "$ha"
expect "the database URL comes from the Secret" "secretKeyRef" "$ha"
expect "readiness is the drain-aware probe" "path: /health/ready" "$ha"

if [ "$fail" -ne 0 ]; then exit 1; fi
echo "chart render: all HA checks passed"
