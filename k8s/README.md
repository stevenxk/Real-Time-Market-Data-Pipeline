# Kubernetes Deployment — Team 18

All the K8s manifests for the pipeline. Run the commands in the order below.

## What each file does

| File | Purpose |
|---|---|
| `00-namespace.yaml` | Creates the `team18` namespace |
| `01-configmap.yaml` | Non-secret config (hosts, DB names, Airflow settings) |
| `02-secret.template.yaml` | Documentation only — shows what keys the Secret must have |
| `03-watchlist-configmap.yaml` | `watchlist.json` mounted into the trade-streamer |
| `10-postgres-init-configmap.yaml` | Curated schema SQL |
| `11-postgres-init-job.yaml` | Creates `news` and `airflow` databases on the existing Postgres pod |
| `20-trade-streamer.yaml` | Trade streamer Deployment (Finnhub WS → MongoDB) |
| `30-airflow-init-job.yaml` | Airflow DB init + admin user |
| `31-airflow-deployment.yaml` | Airflow webserver + scheduler |
| `32-airflow-service.yaml` | NodePort 30080 for the Airflow UI |
| `airflow/Dockerfile` | Image used by the Airflow Deployment (DAGs baked in) |

## Before you start

Assumed already running on the cluster:

- MongoDB replica set from **LAB6**: `node0` primary, `node1` / `node2` secondary
- PostgreSQL pod from **LAB5** reachable as `pg-service.team18.svc.cluster.local:5432`
- Container registry from **LAB7B** at `localhost:32000`

Fill in your credentials once:

```bash
cd ..
cp .env.example .env
# edit .env — fill in the two Finnhub keys and the Postgres password
cd k8s
```

---

## Part 1 — Build and push the two images

```bash
# From the k8s/ directory, on a node that can reach localhost:32000

# Trade streamer
docker build -t localhost:32000/trade-streamer:latest ../realtime_ingestion
docker push localhost:32000/trade-streamer:latest

# Airflow (context is PRJ root so we can COPY postgres_/dags/)
docker build -f airflow/Dockerfile -t localhost:32000/airflow-dags:latest ..
docker push localhost:32000/airflow-dags:latest
```

## Part 2 — Apply configs

```bash
kubectl apply -f 00-namespace.yaml
kubectl apply -f 01-configmap.yaml
kubectl apply -f 03-watchlist-configmap.yaml
kubectl apply -f 10-postgres-init-configmap.yaml
```

## Part 3 — Create the Secret from your `.env`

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

## Part 4 — Create the databases and schema

```bash
kubectl apply -f 11-postgres-init-job.yaml
kubectl wait --for=condition=complete job/postgres-init -n team18 --timeout=180s
kubectl logs -n team18 job/postgres-init
```

Expected output: two lines saying `news created` / `airflow created` (or `already exists` on re-runs), then `Done.`

## Part 5 — Initialise Airflow's metadata DB

```bash
kubectl apply -f 30-airflow-init-job.yaml
kubectl wait --for=condition=complete job/airflow-init -n team18 --timeout=300s
kubectl logs -n team18 job/airflow-init
```

## Part 6 — Deploy the long-running services

```bash
kubectl apply -f 20-trade-streamer.yaml
kubectl apply -f 31-airflow-deployment.yaml
kubectl apply -f 32-airflow-service.yaml
```

## Part 7 — Check everything is up

```bash
kubectl get pods,svc,jobs -n team18
```

You should see pods for `trade-streamer-...` and `airflow-...` in `Running` state, plus the `airflow-webserver` Service exposed on NodePort 30080.

Open the Airflow UI in a browser:

```
http://<any-node-ip>:30080
```

Login: `admin` / `admin`

---

## Inspecting data

```bash
# Trade streamer logs
kubectl logs -n team18 -l app=trade-streamer --tail=50

# Airflow scheduler logs
kubectl logs -n team18 -l app=airflow -c scheduler --tail=50

# Count OHLCV docs in MongoDB
kubectl exec -it -n team18 <postgres-pod> -- \
  mongosh "$MONGODB_URI" --eval "db.trades.countDocuments()"

# Count news rows in Postgres
kubectl exec -it -n team18 <postgres-pod> -- \
  psql -U postgres -d news -c "SELECT COUNT(*) FROM news;"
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
   kubectl rollout restart deployment/trade-streamer -n team18
   ```

## Re-deploying after a code change

If you change Python code, rebuild and push the image, then restart:

```bash
# For trade streamer
docker build -t localhost:32000/trade-streamer:latest ../realtime_ingestion
docker push localhost:32000/trade-streamer:latest
kubectl rollout restart deployment/trade-streamer -n team18

# For a DAG
docker build -f airflow/Dockerfile -t localhost:32000/airflow-dags:latest ..
docker push localhost:32000/airflow-dags:latest
kubectl rollout restart deployment/airflow -n team18
```

## Tearing it down

Removes everything the PRJ added. Leaves LAB5 Postgres and LAB6 MongoDB untouched.

```bash
kubectl delete -f 32-airflow-service.yaml    --ignore-not-found
kubectl delete -f 31-airflow-deployment.yaml --ignore-not-found
kubectl delete -f 20-trade-streamer.yaml     --ignore-not-found
kubectl delete job postgres-init airflow-init -n team18 --ignore-not-found
kubectl delete configmap trading-config trade-watchlist postgres-init-sql -n team18 --ignore-not-found
kubectl delete secret trading-secrets -n team18 --ignore-not-found
```

The `news` / `airflow` databases on the Postgres pod stay (drop them manually with `psql` if you really want them gone).

## Secret strategy

`trading-secrets` is **never committed** to git. The real values live only:

1. In `PRJ/.env` (gitignored) on your machine
2. Inside the cluster, after you ran the `kubectl create secret` command in Part 3

The file `02-secret.template.yaml` is documentation only — it shows which keys the Secret must contain. Don't `kubectl apply` it.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `ImagePullBackOff` | Registry unreachable | Check the registry pod is running and the node has access to `localhost:32000` |
| `postgres-init` Job fails: authentication failed | `POSTGRES_PASSWORD` in `.env` is wrong | Fix `.env`, re-run Part 3 and Part 4 |
| `airflow-init` fails immediately | The `airflow` database wasn't created | Run Part 4 first |
| Airflow UI shows no DAGs | Image not rebuilt after DAG change | See "Re-deploying after a code change" |
| No trades in MongoDB | Markets closed or wrong Finnhub key | `BINANCE:BTCUSDT` streams 24/7; check logs for auth errors |
