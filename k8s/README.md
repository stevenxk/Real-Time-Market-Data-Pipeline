# Kubernetes Deployment — Team 18

All the K8s manifests for the pipeline. Run the commands in the order below.

## What each file does

| File | Purpose |
|---|---|
| `00-namespace.yaml` | Creates the `team18` namespace |
| `01-configmap.yaml` | Non-secret config (hosts, DB names, Airflow settings) |
| `02-secret.template.yaml` | Documentation only — shows what keys the Secret must have |
| `03-watchlist-configmap.yaml` | `watchlist.json` mounted into the trade-streamer |
| `04-postgres.yaml` | Postgres Deployment (4 PVs/PVCs + Service `pg-service`) — reuses LAB5 pattern |
| `10-postgres-init-configmap.yaml` | Curated schema SQL |
| `11-postgres-init-job.yaml` | Creates `news` and `airflow` databases + applies schema |
| `20-trade-streamer.yaml` | Trade streamer Deployment (Finnhub WS → MongoDB) |
| `30-airflow-init-job.yaml` | Airflow DB init + admin user |
| `31-airflow-deployment.yaml` | Airflow webserver + scheduler |
| `32-airflow-service.yaml` | NodePort 30080 for the Airflow UI |
| `airflow/Dockerfile` | Image used by the Airflow Deployment (DAGs baked in) |

## Before you start

Assumed already running on the cluster:

- MongoDB replica set from **LAB6**: `node0` primary, `node1` / `node2` secondary
- Container registry from **LAB7B** at `localhost:32000`

Fill in your credentials once:

```bash
cd ..
cp .env.example .env
# edit .env — fill in the two Finnhub keys and pick a Postgres password
cd k8s
```

---

## Part 1 — Prepare a node for Postgres

Pick one node (e.g. `node0`) to host Postgres. On that node, as root:

```bash
# Create the 4 storage directories that will be mounted into the pod
sudo mkdir -p /var/data/postgres /var/data/hdd0 /var/data/hdd1 /var/data/sdd0
sudo chown -R 999:999 /var/data/postgres /var/data/hdd0 /var/data/hdd1 /var/data/sdd0
```

> Postgres 16 runs as uid 999; the `chown` prevents permission errors on first start.

From `node0` (where `microk8s kubectl` is available), label the chosen node:

```bash
microk8s kubectl label node <node-name> node-role.kubernetes.io/postgres=
```

The PersistentVolumes use `nodeAffinity` to require this label, so the pod lands on the right node.

## Part 2 — Build and push the two images

```bash
# From the k8s/ directory, on a node that can reach localhost:32000

# Trade streamer
docker build -t localhost:32000/trade-streamer:latest ../realtime_ingestion
docker push localhost:32000/trade-streamer:latest

# Airflow (context is PRJ root so we can COPY postgres_/dags/)
docker build -f airflow/Dockerfile -t localhost:32000/airflow-dags:latest ..
docker push localhost:32000/airflow-dags:latest
```

## Part 3 — Apply configs

```bash
kubectl apply -f 00-namespace.yaml
kubectl apply -f 01-configmap.yaml
kubectl apply -f 03-watchlist-configmap.yaml
kubectl apply -f 10-postgres-init-configmap.yaml
```

## Part 4 — Create the Secret from your `.env`

Load the values from `.env` into your current shell, then run `kubectl create secret`:

```bash
set -a
source ../.env
set +a

kubectl -n team18 create secret generic trading-secrets \
  --from-literal=FINNHUB_API_KEY_TRADE="$FINNHUB_API_KEY_TRADE" \
  --from-literal=FINNHUB_API_KEY_NEWS="$FINNHUB_API_KEY_NEWS" \
  --from-literal=MONGODB_URI="$MONGODB_URI" \
  --from-literal=MONGO_URI="$MONGODB_URI" \
  --from-literal=POSTGRES_PASSWORD="$POSTGRES_PASSWORD" \
  --from-literal=POSTGRES_URI="postgresql://$POSTGRES_USER:$POSTGRES_PASSWORD@$POSTGRES_HOST:$POSTGRES_PORT/$POSTGRES_DB_NEWS" \
  --from-literal=AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql://$POSTGRES_USER:$POSTGRES_PASSWORD@$POSTGRES_HOST:$POSTGRES_PORT/$POSTGRES_DB_AIRFLOW"
```

> If the Secret already exists and you need to update it, add `kubectl -n team18 delete secret trading-secrets` before the create line.

## Part 5 — Deploy Postgres

```bash
kubectl apply -f 04-postgres.yaml

# Wait for the pod to be ready (can take ~30s on first boot while it initialises the data dir)
kubectl -n team18 wait --for=condition=ready pod -l app=postgres --timeout=180s

# Quick sanity check
kubectl -n team18 exec -it deploy/postgres -- psql -U postgres -c "\l"
```

> ⚠️ The `POSTGRES_PASSWORD` you put in `.env` is only used the **first time** Postgres initialises its data directory. Changing it later in `.env` will NOT update the password in an already-running Postgres — you'd have to either `ALTER USER postgres PASSWORD ...` via `psql`, or wipe `/var/data/postgres` on the node and redeploy.

## Part 6 — Create the databases and schema

```bash
kubectl apply -f 11-postgres-init-job.yaml
kubectl -n team18 wait --for=condition=complete job/postgres-init --timeout=180s
kubectl -n team18 logs job/postgres-init
```

Expected: `news` and `airflow` DBs created (or reported as already existing on re-runs), then the schema applied.

## Part 7 — Initialise Airflow's metadata DB

```bash
kubectl apply -f 30-airflow-init-job.yaml
kubectl -n team18 wait --for=condition=complete job/airflow-init --timeout=300s
kubectl -n team18 logs job/airflow-init
```

## Part 8 — Deploy the long-running services

```bash
kubectl apply -f 20-trade-streamer.yaml
kubectl apply -f 31-airflow-deployment.yaml
kubectl apply -f 32-airflow-service.yaml
```

## Part 9 — Check everything is up

```bash
kubectl -n team18 get pods,svc,jobs
```

You should see `postgres-...`, `trade-streamer-...`, `airflow-...` all in `Running`, plus the `airflow-webserver` Service exposed on NodePort 30080.

Open the Airflow UI in a browser:

```
http://<any-node-ip>:30080
```

Login: `admin` / `admin`

---

## Inspecting data

```bash
# Trade streamer logs
kubectl -n team18 logs -l app=trade-streamer --tail=50

# Airflow scheduler logs
kubectl -n team18 logs -l app=airflow -c scheduler --tail=50

# Postgres — list databases
kubectl -n team18 exec -it deploy/postgres -- psql -U postgres -c "\l"

# Postgres — count news rows
kubectl -n team18 exec -it deploy/postgres -- psql -U postgres -d news -c "SELECT COUNT(*) FROM news;"

# MongoDB — count OHLCV docs (from any cluster node)
mongosh "$MONGODB_URI" --eval "db.getSiblingDB('trading_data').trades.countDocuments()"
```

## Changing the watchlist

1. Edit `../watchlist.json`
2. Regenerate the ConfigMap:
   ```bash
   kubectl -n team18 create configmap trade-watchlist \
     --from-file=watchlist.json=../watchlist.json \
     --dry-run=client -o yaml | kubectl apply -f -
   ```
3. Restart the trade-streamer:
   ```bash
   kubectl -n team18 rollout restart deployment/trade-streamer
   ```

## Re-deploying after a code change

If you change Python code, rebuild and push the image, then restart:

```bash
# For trade streamer
docker build -t localhost:32000/trade-streamer:latest ../realtime_ingestion
docker push localhost:32000/trade-streamer:latest
kubectl -n team18 rollout restart deployment/trade-streamer

# For a DAG
docker build -f airflow/Dockerfile -t localhost:32000/airflow-dags:latest ..
docker push localhost:32000/airflow-dags:latest
kubectl -n team18 rollout restart deployment/airflow
```

## Tearing it down

Removes everything the PRJ added.

```bash
# Apps
kubectl delete -f 32-airflow-service.yaml    --ignore-not-found
kubectl delete -f 31-airflow-deployment.yaml --ignore-not-found
kubectl delete -f 20-trade-streamer.yaml     --ignore-not-found

# Jobs
kubectl -n team18 delete job postgres-init airflow-init --ignore-not-found

# Postgres (keeps PVs/data on disk because reclaimPolicy is Retain)
kubectl delete -f 04-postgres.yaml --ignore-not-found

# Config / Secret
kubectl -n team18 delete configmap trading-config trade-watchlist postgres-init-sql --ignore-not-found
kubectl -n team18 delete secret trading-secrets --ignore-not-found
```

To also wipe the on-disk Postgres data: as root on the chosen node,
`sudo rm -rf /var/data/postgres/* /var/data/hdd0/* /var/data/hdd1/* /var/data/sdd0/*`

## Secret strategy

`trading-secrets` is **never committed** to git. The real values live only:

1. In `PRJ/.env` (gitignored) on your machine
2. Inside the cluster, after you ran the `kubectl create secret` command in Part 4

The file `02-secret.template.yaml` is documentation only — it shows which keys the Secret must contain. Don't `kubectl apply` it.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Postgres pod stuck `Pending` | No node has the `node-role.kubernetes.io/postgres` label | Label the node (see Part 1) |
| Postgres pod `CrashLoopBackOff` with permission errors | `/var/data/*` directories owned by root | `sudo chown -R 999:999 /var/data/postgres /var/data/hdd0 /var/data/hdd1 /var/data/sdd0` |
| `postgres-init` Job fails: "authentication failed" | Password mismatch between `.env` and existing Postgres data | See the Part 5 warning — either `ALTER USER` or wipe data |
| `ImagePullBackOff` on trade-streamer / airflow | Registry unreachable | Check registry pod is running, and node can reach `localhost:32000` |
| `airflow-init` fails immediately | `airflow` database doesn't exist | Run Part 6 first |
| Airflow UI shows no DAGs | Image not rebuilt after DAG change | See "Re-deploying after a code change" |
| No trades in MongoDB | Markets closed or wrong Finnhub key | `BINANCE:BTCUSDT` streams 24/7; check logs for auth errors |
