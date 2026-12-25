
set shell := ["bash", "-euo", "pipefail", "-c"]

cluster_file := "deploy/cluster.yaml"
context      := "k3d-dev"

default:
    @just --list

# Create or update the cluster (idempotent)
up:
    ctlptl apply -f {{cluster_file}}
    until [ "$(kubectl --context {{context}} get nodes --no-headers 2>/dev/null | wc -l)" -eq 4 ]; do sleep 2; done
    kubectl --context {{context}} wait --for=condition=Ready nodes --all --timeout=120s

# Install ArgoCD and the root app (one-time bootstrap; everything else comes from git)
bootstrap:
    helm repo add argo https://argoproj.github.io/argo-helm --force-update
    helm upgrade --install argocd argo/argo-cd --version 10.17.0 \
      -n argocd --create-namespace -f deploy/argocd/values.yaml --wait
    kubectl --context {{context}} apply -f deploy/root-app.yaml

# ArgoCD admin password + UI on http://localhost:8080
argocd-ui:
    @kubectl --context {{context}} -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d; echo
    kubectl --context {{context}} -n argocd port-forward svc/argocd-server 8080:80

# Delete the cluster only (keeps the registry and its cached images)
down:
    ctlptl delete cluster {{context}}

# Recreate from scratch
reset: down up
# Restart ArgoCD after laptop sleep
argocd-wake:
    kubectl --context {{context}} -n argocd rollout restart deploy,statefulset


# Show cluster and node state
status:
    ctlptl get clusters
    kubectl --context {{context}} get nodes -o wide

# Lab dashboard: start/stop/kill ingest, run the sim and oha, watch the numbers (http://localhost:8800)
lab:
    python3 tools/lab/lab.py

# Same lab, but ingest / sim / trigger run from their Docker images via compose.yaml (step 9)
lab-containers:
    LAB_RUNTIME=containers python3 tools/lab/lab.py

# Build the three images (ingest, trigger, detector-sim)
images:
    docker compose --profile tools build
