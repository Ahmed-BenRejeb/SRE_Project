# Step 16: the fast edit loop.   just dev  (= tilt up)   ·   UI: http://localhost:10350   ·   just dev-down
#
# Without Tilt, a change to trigger.py reaches the cluster as: docker build → push → edit the tag in
# git → commit → push → ArgoCD notices (≤ 3 min) → rolling update. Minutes, and a commit per typo.
# With Tilt: save the file → Tilt copies it INTO the running container (live_update) and restarts
# the process. Seconds, no commit. Only for the dev copy in namespace tier0-dev (deploy/dev/).
#
# How Tilt finds the registry: the cluster publishes it in ConfigMap kube-public/local-registry-hosting
# (KEP-1755), so images are pushed to 127.0.0.1:5005 and pulled by the nodes as ctlptl-registry:5000.

allow_k8s_contexts('k3d-dev')     # refuse to run against any other cluster (e.g. a real one by mistake)
load('ext://restart_process', 'docker_build_with_restart')

# The dev pods need the MinIO keys and the catalog password, which live in namespace tier0. A pod can
# only read Secrets from its own namespace, so copy them (stripped of tier0-only metadata).
# echo_off/quiet: don't print the secret values in Tilt's log.
COPY_SECRET = """kubectl --context k3d-dev -n tier0 get secret %s -o json | python3 -c '
import json, sys
s = json.load(sys.stdin)
s["metadata"] = {"name": s["metadata"]["name"], "namespace": "tier0-dev"}
print(json.dumps(s))'"""
k8s_yaml('deploy/dev/dev.yaml')
for name in ['minio-creds', 'catalog-app']:
    k8s_yaml(local(COPY_SECRET % name, quiet=True, echo_off=True))

# Python services: live_update = copy the changed .py files into /app/trigger and restart the
# process (the restart_process wrapper). A change to the dependencies needs a real image build.
PY_UPDATE = [
    fall_back_on(['trigger/pyproject.toml', 'trigger/uv.lock', 'trigger/Dockerfile']),
    sync('trigger/', '/app/trigger/'),
]
PY_IGNORE = ['trigger/.venv', 'trigger/state', 'trigger/__pycache__', 'trigger/*.png']
docker_build_with_restart('tier0-trigger-dev', 'trigger',
    entrypoint=['python', 'trigger.py', '--brokers', 'redpanda.tier0.svc.cluster.local:9092',
                '--topic', 'raw-events-dev', '--group', 'trigger-dev', '--addr', '0.0.0.0:8092',
                '--checkpoint', '/state/checkpoint.npz', '--png', '/tmp/dimuon_dev.png',
                '--lake-rows', '20000', '--lake-age', '15'],      # small files: dev runs send few events
    live_update=PY_UPDATE, ignore=PY_IGNORE)
docker_build_with_restart('tier0-api-dev', 'trigger', entrypoint=['python', 'api.py', '--addr', '0.0.0.0:8094'],
    live_update=PY_UPDATE, ignore=PY_IGNORE)
# Go: no live_update (a compiled binary); a full build is ~10 s thanks to the layer cache.
docker_build('tier0-ingest-dev', 'ingest', ignore=['ingest/bin'])

# Port forwards: the dev copy on localhost, so it never needs NodePorts (30090... are the real ones).
k8s_resource('ingest-dev', port_forwards='18090:8090', labels=['dev'])
k8s_resource('trigger-dev', port_forwards='18092:8092', labels=['dev'], resource_deps=['ingest-dev'])
k8s_resource('api-dev', port_forwards='18094:8094', labels=['dev'], resource_deps=['trigger-dev'])

# Buttons in the Tilt UI (manual: they run when you click them).
local_resource('send-20k-events', labels=['tools'], auto_init=False, trigger_mode=TRIGGER_MODE_MANUAL,
    cmd='cd detector-sim && uv run sim.py --rate 0 --start $(shuf -i 0-61000000 -n 1) --limit 20000 --url http://localhost:18090/events 2>&1 | tail -1',
    resource_deps=['ingest-dev'])
local_resource('lake-check-dev', labels=['tools'], auto_init=False, trigger_mode=TRIGGER_MODE_MANUAL,
    cmd='just lake-check-dev', resource_deps=['api-dev'])
local_resource('api-query-dev', labels=['tools'], auto_init=False, trigger_mode=TRIGGER_MODE_MANUAL,
    cmd='curl -s "http://localhost:18094/histogram?min_pt=20" | python3 -c "import json,sys; d=json.load(sys.stdin); d.pop(\'counts\',None); print(d)"',
    resource_deps=['api-dev'])
