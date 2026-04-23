# Kubernetes Deployment — Team 18 Pipeline

All K8s manifests and the `Makefile` to deploy the pipeline on the cluster.

## Architecture on the cluster

```
                   ┌──── LAB6 MongoDB (node0 primary, node1/2 secondary) ────┐
                   │                                                          │
 Finnhub WS  ──▶ trade-streamer (K8s Deployment)  ──▶  trades collection ─────┘
                                                           │
                                                           ▼
 Finnhub REST  ──▶ Airflow DAG (news_ingestion) ──▶   ┌──────────────────┐
                                                       │ LAB5 PostgreSQL  │
                        Airflow DAGs (5):              │  databases:      │
                         trade_aggregation       ◀─────│   • news         │
                         event_windowing         ◀─────│   • airflow      │
                         anomaly_detection              └──────────────────┘
                         company_summary                        ▲
                                                                │
                            Airflow UI (NodePort 30080) ────────┘
```

## Assumptions already in place on the cluster

- **Namespace** `team18` (will be created by `make` if missing)
- **MongoDB** replica set on `node0:27017,node1:27017,node2:27017` (LAB6)
- **PostgreSQL** pod reachable as `pg-service.team18.svc.cluster.local:5432` (LAB5)
  - User `postgres`, password in your `.env`
  - We create `news` and `airflow` databases on this pod — the existing `sensor_readings` data is untouched
- **Registry** at `localhost:32000` (LAB7B) — build host must have Docker + access to push

## File layout

```
k8s/
├── Makefile                         # all deployment commands
├── README.md                        # this file
├── airflow/
│   └── Dockerfile                   # Airflow image with DAGs baked in
├── 00-namespace.yaml                # namespace: team18
├── 01-configmap.yaml                # non-secret config (hosts, DB names, Airflow core settings)
├── 02-secret.template.yaml          # DOCS ONLY — shows required Secret keys
├── 03-watchlist-configmap.yaml      # symbols mounted as /app/watchlist.json in trade-streamer
├── 10-postgres-init-configmap.yaml  # curated schema SQL
├── 11-postgres-init-job.yaml        # Job: create news + airflow DBs, apply schema
├── 20-trade-streamer.yaml           # Deployment
├── 30-airflow-init-job.yaml         # Job: airflow db init + admin user
├── 31-airflow-deployment.yaml       # webserver + scheduler
└── 32-airflow-service.yaml          # NodePort 30080
```

Manifests are numbered in apply-order. `kubectl apply -f .` respects filename order.

## Prerequisites (one-time)

1. **Fill in `PRJ/.env`** — copy `PRJ/.env.example` and provide:
   - two Finnhub API keys (trade & news — different accounts)
   - the MongoDB URI from LAB6
   - the Postgres password from LAB5
2. **Have `kubectl` configured** to hit the cluster (typically SSH to `node0` then use `microk8s kubectl` — alias or use via a `kubeconfig`).
3. **Be able to `docker push` to `localhost:32000`** (from any node in the cluster).

## Full deploy (one command)

From the cluster node that can build/push images:

```bash
cd k8s/
make build          # build both images
make push           # push to localhost:32000
make up             # config + secrets + postgres-init + airflow-init + apps + airflow
```

Then open `http://<any-node-ip>:30080` (admin / admin).

## Step-by-step (for debugging / first-time)

```bash
make build          # builds: trade-streamer, airflow-dags
make push           # pushes to localhost:32000

make config         # applies namespace + configmaps + schema ConfigMap
make secrets        # reads ../.env and creates the Secret in the cluster

make init-db        # Job: creates `news` and `airflow` DBs, applies schema
make init-airflow   # Job: airflow db init + creates admin user

make apps           # Deployment: trade-streamer
make airflow        # Deployment + Service: webserver + scheduler
```

After first install, re-deploys usually just need:

```bash
make build push
kubectl -n team18 rollout restart deployment/trade-streamer deployment/airflow
```

## Secret strategy (Option 4)

`trading-secrets` is **never committed** to git. Flow:

```
PRJ/.env  (gitignored, local only)
    │
    │  make secrets
    ▼
kubectl create secret generic trading-secrets --from-literal=...
    │
    ▼
trading-secrets  (lives only in the cluster)
```

The file `02-secret.template.yaml` is purely documentation — it shows which keys must be in the Secret, with `REPLACE_ME` placeholders. Don't apply it.

Teammates onboarding:
```bash
cp ../.env.example ../.env
# edit ../.env, fill in real values
make secrets
```

## Useful commands

| Task | Command |
|---|---|
| See everything in the namespace | `make status` |
| Tail trade-streamer logs | `make logs` |
| Tail Airflow scheduler logs | `make logs-airflow` |
| Print UI URL | `make airflow-ui` |
| Re-run the init Jobs | `make init-db` / `make init-airflow` |
| Tear down the PRJ stack (keep LAB5/6 pods) | `make down` |
| Change the watchlist | edit `../watchlist.json` → `make watchlist` → `kubectl rollout restart deployment/trade-streamer -n team18` |

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `ImagePullBackOff` on any pod | Registry not reachable from the node | Verify `localhost:32000` works; check node that `registry` role was applied to |
| `postgres-init` Job fails: "authentication failed" | `POSTGRES_PASSWORD` in `.env` doesn't match LAB5 pod | Check actual password on the existing pg pod, update `.env`, re-run `make secrets init-db` |
| `airflow-init` Job fails immediately | The `airflow` database doesn't exist yet | Run `make init-db` first |
| Airflow UI shows no DAGs | Image not rebuilt after DAG change | `make build-airflow push-airflow && kubectl rollout restart deployment/airflow -n team18` |
| Trade-streamer connects but no data | MongoDB URI wrong, or markets are closed | Logs should say `Connected, streaming trades...`; `BINANCE:BTCUSDT` should always flow |
