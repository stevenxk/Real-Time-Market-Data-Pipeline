# Airflow Deployment Guide

## What's in this folder

```
airflow-deploy/
├── Dockerfile              # Airflow image + DAGs + dependencies
├── dags/
│   ├── config.py           # Shared config (cluster addresses)
│   ├── trade_aggregation_dag.py    # MongoDB -> trade_bars_1m      (every 2 min)
│   ├── news_ingestion_dag.py       # Finnhub -> news table         (hourly)
│   ├── event_windowing_dag.py      # news + trades -> windows      (every 5 min)
│   ├── anomaly_detection_dag.py    # z-score anomaly alerts        (every 5 min)
│   └── company_summary_dag.py      # per-symbol rollup             (every 5 min)
└── k8s/
    ├── airflow-configmap.yaml      # Environment variables
    ├── airflow-init-job.yaml       # One-time: init DB + admin user
    ├── airflow-deployment.yaml     # Runs webserver + scheduler
    └── airflow-service.yaml        # Exposes UI on port 30080
```

## Prerequisites

Before deploying, make sure these are already running in the cluster:
- PostgreSQL (`pg-service` in team18 namespace)
- MongoDB replica set (node0/node1/node2)
- `trading-secrets` Secret (contains FINNHUB_API_KEY)

## Deployment Steps

### Step 1: Create airflow database in PostgreSQL

```bash
kubectl exec -it <postgres-pod-name> -n team18 -- psql -U postgres -c "CREATE DATABASE airflow;"
```

To find the postgres pod name:
```bash
kubectl get pods -n team18 | grep postgres
```

### Step 2: Build and push the Docker image

On the node with Docker access:

```bash
cd airflow-deploy/
docker build -t registry.local:5000/airflow-dags:latest .
docker push registry.local:5000/airflow-dags:latest
```

### Step 3: Apply k8s configs (in order)

```bash
# 1. ConfigMap
kubectl apply -f k8s/airflow-configmap.yaml

# 2. Init job (creates DB tables + admin user)
kubectl apply -f k8s/airflow-init-job.yaml

# 3. Wait for init to finish
kubectl wait --for=condition=complete job/airflow-init -n team18 --timeout=180s

# 4. Deploy Airflow
kubectl apply -f k8s/airflow-deployment.yaml

# 5. Expose the UI
kubectl apply -f k8s/airflow-service.yaml
```

### Step 4: Verify

```bash
# Check pod is running
kubectl get pods -n team18 -l app=airflow

# Check logs
kubectl logs -n team18 -l app=airflow -c scheduler --tail=30
kubectl logs -n team18 -l app=airflow -c webserver --tail=30
```

### Step 5: Access Airflow UI

Open browser:
```
http://<any-node-ip>:30080
```

Login:
- Username: admin
- Password: admin

You should see 5 DAGs. Toggle them ON to start running.

## Troubleshooting

```bash
# Pod not starting?
kubectl describe pod -n team18 -l app=airflow

# DAGs not showing up?
kubectl exec -it <airflow-pod> -n team18 -c scheduler -- airflow dags list

# Re-run init job if it failed
kubectl delete job airflow-init -n team18
kubectl apply -f k8s/airflow-init-job.yaml

# Check if airflow DB exists
kubectl exec -it <postgres-pod> -n team18 -- psql -U postgres -c "\l"
```

## Notes

- Airflow UI login: admin / admin
- Uses LocalExecutor (tasks run inside scheduler, no separate workers)
- All DAG connections use environment variables from the ConfigMap
- To update DAGs: rebuild the Docker image and restart the pod
