# K8s deployment for the trade/news pipeline.
# Run `make help` to see available targets.
SHELL := /bin/bash

# ---- Configuration (override on the command line if needed) --------------
NAMESPACE ?= team18
REGISTRY  ?= localhost:32000
ENV_FILE  ?= ../.env
PRJ_ROOT  := ..
# --------------------------------------------------------------------------

.DEFAULT_GOAL := help
.PHONY: help build build-trade build-airflow push push-trade push-airflow \
        secrets config apply init-db init-airflow apps airflow up down \
        status logs logs-airflow airflow-ui watchlist clean-jobs

## -- Meta -------------------------------------------------------------------

help:  ## Show this help
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

## -- Docker images ---------------------------------------------------------

build: build-trade build-airflow  ## Build both Docker images

build-trade:  ## Build trade-streamer image
	docker build -t $(REGISTRY)/trade-streamer:latest $(PRJ_ROOT)/realtime_ingestion

build-airflow:  ## Build airflow-dags image (context = PRJ root)
	docker build -f airflow/Dockerfile -t $(REGISTRY)/airflow-dags:latest $(PRJ_ROOT)

push: push-trade push-airflow  ## Push both images to the cluster registry

push-trade:
	docker push $(REGISTRY)/trade-streamer:latest

push-airflow:
	docker push $(REGISTRY)/airflow-dags:latest

## -- Secrets & config ------------------------------------------------------

secrets:  ## Create `trading-secrets` in the cluster from PRJ/.env (Option 4)
	@test -f $(ENV_FILE) || { echo "ERROR: $(ENV_FILE) not found. Copy .env.example to .env and fill it in."; exit 1; }
	@kubectl apply -f 00-namespace.yaml
	@set -a; source $(ENV_FILE); set +a; \
	 POSTGRES_URI="postgresql://$$POSTGRES_USER:$$POSTGRES_PASSWORD@$$POSTGRES_HOST:$$POSTGRES_PORT/$$POSTGRES_DB_NEWS"; \
	 AIRFLOW_URI="postgresql://$$POSTGRES_USER:$$POSTGRES_PASSWORD@$$POSTGRES_HOST:$$POSTGRES_PORT/$$POSTGRES_DB_AIRFLOW"; \
	 kubectl -n $(NAMESPACE) delete secret trading-secrets --ignore-not-found; \
	 kubectl -n $(NAMESPACE) create secret generic trading-secrets \
	   --from-literal=FINNHUB_API_KEY_TRADE="$$FINNHUB_API_KEY_TRADE" \
	   --from-literal=FINNHUB_API_KEY_NEWS="$$FINNHUB_API_KEY_NEWS" \
	   --from-literal=MONGODB_URI="$$MONGODB_URI" \
	   --from-literal=MONGO_URI="$$MONGODB_URI" \
	   --from-literal=POSTGRES_PASSWORD="$$POSTGRES_PASSWORD" \
	   --from-literal=POSTGRES_URI="$$POSTGRES_URI" \
	   --from-literal=AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$$AIRFLOW_URI"
	@echo "✓ Secret `trading-secrets` created in namespace $(NAMESPACE)"

config:  ## Apply ConfigMaps (namespace + trading-config + watchlist + init.sql)
	kubectl apply -f 00-namespace.yaml
	kubectl apply -f 01-configmap.yaml
	kubectl apply -f 03-watchlist-configmap.yaml
	kubectl apply -f 10-postgres-init-configmap.yaml

watchlist:  ## Regenerate trade-watchlist ConfigMap from PRJ/watchlist.json
	kubectl -n $(NAMESPACE) create configmap trade-watchlist \
	    --from-file=watchlist.json=$(PRJ_ROOT)/watchlist.json \
	    --dry-run=client -o yaml | kubectl apply -f -

## -- One-shot Jobs ---------------------------------------------------------

init-db:  ## Run the postgres-init Job (creates news + airflow DBs, applies schema)
	kubectl -n $(NAMESPACE) delete job postgres-init --ignore-not-found
	kubectl apply -f 11-postgres-init-job.yaml
	kubectl -n $(NAMESPACE) wait --for=condition=complete job/postgres-init --timeout=180s
	kubectl -n $(NAMESPACE) logs job/postgres-init

init-airflow:  ## Run the airflow-init Job (airflow db init + admin user)
	kubectl -n $(NAMESPACE) delete job airflow-init --ignore-not-found
	kubectl apply -f 30-airflow-init-job.yaml
	kubectl -n $(NAMESPACE) wait --for=condition=complete job/airflow-init --timeout=300s
	kubectl -n $(NAMESPACE) logs job/airflow-init

## -- Long-running services -------------------------------------------------

apps:  ## Deploy the trade-streamer
	kubectl apply -f 20-trade-streamer.yaml

airflow:  ## Deploy Airflow (webserver + scheduler) and its Service
	kubectl apply -f 31-airflow-deployment.yaml
	kubectl apply -f 32-airflow-service.yaml

## -- Orchestration ---------------------------------------------------------

up: config secrets init-db init-airflow apps airflow  ## Full fresh deploy (assumes images already pushed)
	@echo "✓ Stack deployed. UI: http://<any-node>:30080  (admin/admin)"

down:  ## Tear down all PRJ resources (keeps LAB5 Postgres + LAB6 Mongo untouched)
	kubectl -n $(NAMESPACE) delete -f 32-airflow-service.yaml --ignore-not-found
	kubectl -n $(NAMESPACE) delete -f 31-airflow-deployment.yaml --ignore-not-found
	kubectl -n $(NAMESPACE) delete -f 20-trade-streamer.yaml --ignore-not-found
	kubectl -n $(NAMESPACE) delete job postgres-init airflow-init --ignore-not-found
	kubectl -n $(NAMESPACE) delete configmap trading-config trade-watchlist postgres-init-sql --ignore-not-found
	kubectl -n $(NAMESPACE) delete secret trading-secrets --ignore-not-found
	@echo "✓ PRJ resources removed from namespace $(NAMESPACE)"

clean-jobs:  ## Delete completed/failed Jobs only
	kubectl -n $(NAMESPACE) delete job postgres-init airflow-init --ignore-not-found

## -- Diagnostics -----------------------------------------------------------

status:  ## Show pods, services, jobs in the namespace
	kubectl -n $(NAMESPACE) get pods,svc,jobs

logs:  ## Tail logs from trade-streamer
	kubectl -n $(NAMESPACE) logs -f -l app=trade-streamer --tail=100

logs-airflow:  ## Tail logs from airflow scheduler
	kubectl -n $(NAMESPACE) logs -f -l app=airflow -c scheduler --tail=100

airflow-ui:  ## Print the Airflow UI URL (needs node IP)
	@NODE_IP=$$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'); \
	 echo "Airflow UI: http://$$NODE_IP:30080  (admin/admin)"
