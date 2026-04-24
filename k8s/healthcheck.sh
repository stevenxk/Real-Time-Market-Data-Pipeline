#!/usr/bin/env bash
# Automated health check for the Team 18 trading pipeline on MicroK8s.
# Run this on node0 (or any node with `microk8s kubectl`).
#
#   bash healthcheck.sh
#
# Exits 0 if everything looks healthy, 1 otherwise.

set -u
NS="team18"
KUBECTL="${KUBECTL:-microk8s kubectl}"

RED=$'\033[0;31m'
GRN=$'\033[0;32m'
YEL=$'\033[0;33m'
BLU=$'\033[0;34m'
NC=$'\033[0m'

fail=0
section() { printf "\n${BLU}==== %s ====${NC}\n" "$*"; }
ok()      { printf "${GRN}[ OK ]${NC} %s\n" "$*"; }
warn()    { printf "${YEL}[WARN]${NC} %s\n" "$*"; }
err()     { printf "${RED}[FAIL]${NC} %s\n" "$*"; fail=1; }

run() { $KUBECTL -n "$NS" "$@"; }

# ---------------------------------------------------------------
section "Cluster reachability"
if ! $KUBECTL version --short >/dev/null 2>&1; then
    err "Cannot reach the cluster via '$KUBECTL'. Are you on a cluster node?"
    exit 1
fi
ok "kubectl connection works"

# ---------------------------------------------------------------
section "Namespace"
if ! $KUBECTL get ns "$NS" >/dev/null 2>&1; then
    err "Namespace '$NS' does not exist. Apply 00-namespace.yaml first."
    exit 1
fi
ok "Namespace $NS exists"

# ---------------------------------------------------------------
section "Pods"
run get pods -o wide
echo
while read -r name ready status restarts _; do
    [ -z "$name" ] && continue
    case "$status" in
        Running|Completed) ok "$name -> $status (ready=$ready, restarts=$restarts)" ;;
        *)                 err "$name -> $status (ready=$ready, restarts=$restarts)" ;;
    esac
done < <(run get pods --no-headers 2>/dev/null)

# ---------------------------------------------------------------
section "Jobs"
run get jobs
echo
while read -r name completions duration age; do
    [ -z "$name" ] && continue
    done=${completions%%/*}
    want=${completions##*/}
    if [ "$done" = "$want" ]; then
        ok "Job $name completed ($completions)"
    else
        err "Job $name NOT complete ($completions)"
    fi
done < <(run get jobs --no-headers 2>/dev/null)

# ---------------------------------------------------------------
section "Services"
run get svc

# ---------------------------------------------------------------
section "Postgres: databases & tables"
if run exec deploy/postgres -- psql -U postgres -c "\l" 2>/dev/null | grep -q "^ news "; then
    ok "news DB present"
else
    err "news DB missing"
fi
if run exec deploy/postgres -- psql -U postgres -c "\l" 2>/dev/null | grep -q "^ airflow "; then
    ok "airflow DB present"
else
    err "airflow DB missing"
fi

echo
echo "-- Tables in 'news' DB --"
run exec deploy/postgres -- psql -U postgres -d news -c "\dt" 2>/dev/null || warn "Could not list tables in news DB"

echo
echo "-- Row counts --"
for tbl in news trades_ohlcv event_windows anomalies company_summary; do
    cnt=$(run exec deploy/postgres -- psql -U postgres -d news -tAc "SELECT COUNT(*) FROM $tbl" 2>/dev/null || echo "n/a")
    printf "  %-20s = %s\n" "$tbl" "$cnt"
done

# ---------------------------------------------------------------
section "Trade streamer (last 20 log lines)"
run logs -l app=trade-streamer --tail=20 2>/dev/null || warn "no trade-streamer logs"

# ---------------------------------------------------------------
section "Airflow scheduler (last 20 log lines)"
run logs -l app=airflow -c scheduler --tail=20 2>/dev/null || warn "no scheduler logs"

# ---------------------------------------------------------------
section "Airflow webserver (health probe)"
pod=$(run get pod -l app=airflow -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
if [ -n "$pod" ]; then
    if run exec "$pod" -c webserver -- curl -sf http://localhost:8080/health >/dev/null 2>&1; then
        ok "webserver /health returns healthy"
    else
        warn "webserver /health not responding yet"
    fi
else
    err "no airflow pod found"
fi

# ---------------------------------------------------------------
section "Airflow DAG import errors"
if [ -n "$pod" ]; then
    errs=$(run exec "$pod" -c scheduler -- airflow dags list-import-errors 2>/dev/null || true)
    if [ -z "$errs" ] || echo "$errs" | grep -qi "No data found"; then
        ok "No DAG import errors"
    else
        err "DAG import errors detected:"
        echo "$errs"
    fi
    echo
    echo "-- Registered DAGs --"
    run exec "$pod" -c scheduler -- airflow dags list 2>/dev/null | head -20 || true
fi

# ---------------------------------------------------------------
section "MongoDB trade count (best-effort)"
if command -v mongosh >/dev/null 2>&1 && [ -n "${MONGODB_URI:-}" ]; then
    mongosh "$MONGODB_URI" --quiet --eval \
        "print('trades:', db.getSiblingDB(\"trading_data\").trades.countDocuments())" \
        2>/dev/null || warn "mongosh call failed"
else
    warn "mongosh not available or MONGODB_URI not exported; skipping"
fi

# ---------------------------------------------------------------
section "Summary"
if [ "$fail" -eq 0 ]; then
    ok "Pipeline looks healthy."
    echo "   Airflow UI: http://<any-node-ip>:30080   (admin / admin)"
    exit 0
else
    err "One or more checks failed. See messages above."
    exit 1
fi
