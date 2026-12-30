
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

# Build images, push them to the local registry with an immutable tag (the git commit, plus -dirty
# if that service's code has uncommitted changes), and write the tag into
# deploy/tier0/kustomization.yaml. Commit + push that file and ArgoCD rolls the pods.
#   just push                 both services
#   just push trigger         only the trigger (ingest keeps its current tag)
push *svcs="ingest trigger":
    #!/usr/bin/env bash
    set -euo pipefail
    for svc in {{svcs}}; do
        tag=$(git rev-parse --short HEAD)
        git diff --quiet HEAD -- $svc || tag="$tag-dirty"
        docker compose build $svc
        docker tag tier0-$svc 127.0.0.1:5005/tier0-$svc:$tag
        docker push -q 127.0.0.1:5005/tier0-$svc:$tag
        # the newTag line two lines below "name: tier0-<svc>" (name, newName, newTag)
        sed -i "/name: tier0-$svc\$/{n;n;s/newTag: .*/newTag: $tag/}" deploy/tier0/kustomization.yaml
        echo "pushed tier0-$svc:$tag"
    done
    echo "now: git commit deploy/tier0/kustomization.yaml && git push"

# Lab against the k3d cluster: ingest/trigger/Redpanda are pods; Start/Stop scale them, kill -9 deletes the pod
lab-k8s:
    LAB_RUNTIME=k8s python3 tools/lab/lab.py

# After an interrupted full replay: resend only the event_ids the trigger hasn't counted.
# (Run it once the replay has finished. Duplicates are harmless: the trigger skips them.)
replay-gaps node=`kubectl --context k3d-dev get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'`:
    #!/usr/bin/env bash
    set -euo pipefail
    kubectl --context k3d-dev -n tier0 cp -c trigger trigger-0:/state/checkpoint.npz /tmp/tier0-ck.npz
    (cd drills/d2 && go build -o bin/d2 .)
    cd trigger && uv run gaps.py /tmp/tier0-ck.npz | while read -r start count; do
        echo "resending event_id $start .. $((start + count - 1))"
        (cd ../detector-sim && .venv/bin/python sim.py --rate 0 --start "$start" --limit "$count" 2>/dev/null) \
            | ../drills/d2/bin/d2 -workers 16 -url http://{{node}}:30090/events 2>&1 | tail -1
    done

# Compare the cluster trigger's histogram with the offline one (step 8's proof, on the full replay)
compare-k8s:
    kubectl --context k3d-dev -n tier0 cp -c trigger trigger-0:/state/checkpoint.npz /tmp/tier0-ck.npz
    cd trigger && uv run compare.py --checkpoint /tmp/tier0-ck.npz

# Step 13: read every Parquet file in MinIO and check it against the trigger (4 checks, MATCH/MISMATCH)
lake-check:
    cd trigger && AWS_ACCESS_KEY_ID=tier0 AWS_SECRET_ACCESS_KEY=tier0-lab-only uv run lake_check.py \
        --catalog-dsn postgresql://tier0:tier0-lab-only@localhost:5432/tier0 --api http://localhost:8094

lake-check-k8s node=`kubectl --context k3d-dev get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'`:
    #!/usr/bin/env bash
    set -euo pipefail
    pw=$(kubectl --context k3d-dev -n tier0 get secret catalog-app -o jsonpath='{.data.password}' | base64 -d)
    cd trigger && AWS_ACCESS_KEY_ID=tier0 AWS_SECRET_ACCESS_KEY=tier0-lab-only uv run lake_check.py \
        --trigger http://{{node}}:30092 --s3-endpoint http://{{node}}:30910 \
        --catalog-dsn "postgresql://tier0:$pw@{{node}}:30543/tier0" --api http://{{node}}:30094

# Step 15: ask the query API (try: just api-query "min_pt=20&max_eta=2.4"); run it twice: cold, then warm
api-query q="" node=`kubectl --context k3d-dev get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'`:
    curl -s "http://{{node}}:30094/histogram?{{q}}" | python3 -c "import json,sys; d=json.load(sys.stdin); d.pop('counts',None); print(json.dumps(d, indent=1))"

# Step 14: psql into the catalog's primary (try: select seq, rows, writes from lake_files order by seq desc limit 5;)
# (the primary is whichever pod CNPG labelled instanceRole=primary: after a failover it moves)
catalog-psql:
    #!/usr/bin/env bash
    pod=$(kubectl --context k3d-dev -n tier0 get pod -l cnpg.io/cluster=catalog,cnpg.io/instanceRole=primary -o name)
    echo "primary: $pod"
    kubectl --context k3d-dev -n tier0 exec -it $pod -c postgres -- psql -U postgres tier0

# Step 16: the dev loop. Tilt builds and runs dev copies of ingest/trigger/api in namespace tier0-dev
# (own topic, S3 prefix and catalog table; ArgoCD never touches it). Edit a .py file: live in seconds.
dev:
    tilt up --context k3d-dev

# Stop the dev loop and delete what Tilt created (the namespace's PVC too). The dev lake stays in
# MinIO/Postgres; `just dev-reset` empties it.
dev-down:
    tilt down --context k3d-dev
    kubectl --context k3d-dev delete namespace tier0-dev --ignore-not-found

# Empty the dev lake (prefix dev-dimuons, table lake_files_dev) and the dev topic. Run after dev-down.
dev-reset node=`kubectl --context k3d-dev get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'`:
    #!/usr/bin/env bash
    set -euo pipefail
    cd trigger && AWS_ACCESS_KEY_ID=tier0 AWS_SECRET_ACCESS_KEY=tier0-lab-only uv run python -c "import lake; L = lake.Lake('http://{{node}}:30910', 'tier0', 'dev-dimuons'); L.s3.delete_dir_contents('tier0/dev-dimuons', missing_dir_ok=True); print('dev objects deleted')"
    pod=$(kubectl --context k3d-dev -n tier0 get pod -l cnpg.io/cluster=catalog,cnpg.io/instanceRole=primary -o name)
    kubectl --context k3d-dev -n tier0 exec $pod -c postgres -- psql -U postgres tier0 -c 'DROP TABLE IF EXISTS lake_files_dev'
    kubectl --context k3d-dev -n tier0 exec redpanda-0 -- rpk topic delete raw-events-dev || true

# The 8 checks on the dev lake (Tilt forwards the dev trigger to :18092 and the dev API to :18094)
lake-check-dev node=`kubectl --context k3d-dev get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'`:
    #!/usr/bin/env bash
    set -euo pipefail
    pw=$(kubectl --context k3d-dev -n tier0 get secret catalog-app -o jsonpath='{.data.password}' | base64 -d)
    cd trigger && AWS_ACCESS_KEY_ID=tier0 AWS_SECRET_ACCESS_KEY=tier0-lab-only uv run lake_check.py \
        --trigger http://localhost:18092 --s3-endpoint http://{{node}}:30910 --s3-prefix dev-dimuons \
        --catalog-dsn "postgresql://tier0:$pw@{{node}}:30543/tier0" --catalog-table lake_files_dev --api http://localhost:18094

# D3: all unit tests (Go + Python). The catalog tests skip without a Postgres: see test-pg.
test:
    cd ingest && go vet ./... && go test -count=1 ./...
    cd trigger && uv run pytest -q

# D3: the catalog tests too, against a throwaway Postgres container (deleted afterwards)
test-pg:
    #!/usr/bin/env bash
    set -euo pipefail
    docker run -d --rm --name tier0-test-pg -p 25433:5432 -e POSTGRES_USER=tier0 -e POSTGRES_PASSWORD=test -e POSTGRES_DB=tier0 postgres:17-alpine >/dev/null
    trap 'docker stop tier0-test-pg >/dev/null' EXIT
    until docker exec tier0-test-pg pg_isready -U tier0 >/dev/null 2>&1; do sleep 1; done
    cd trigger && TEST_PG_DSN=postgresql://tier0:test@localhost:25433/tier0 uv run pytest -q

# T00.5: the ledger's full report, all four books (sent · in Kafka · counted · written to storage)
ledger-k8s start="0" count="61540413" node=`kubectl --context k3d-dev get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'`:
    #!/usr/bin/env bash
    set -euo pipefail
    pw=$(kubectl --context k3d-dev -n tier0 get secret catalog-app -o jsonpath='{.data.password}' | base64 -d)
    cd trigger && AWS_ACCESS_KEY_ID=tier0 AWS_SECRET_ACCESS_KEY=tier0-lab-only uv run ledger.py report \
        --url http://{{node}}:30093 --start {{start}} --count {{count}} --lake --trigger http://{{node}}:30092 \
        --s3-endpoint http://{{node}}:30910 --catalog-dsn "postgresql://tier0:$pw@{{node}}:30543/tier0"
