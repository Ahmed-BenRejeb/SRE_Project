"""Game master (T14 in miniature): break-fix levels for the tier0 pipeline, played in the lab.

SPOILERS BELOW. Don't read this file if you want to play: the lab shows a level's hints one at a
time and its solution only when you ask.

Each level: inject ONE fault (kubectl), show only the pager message, hints on request, a check that
tests the system (not your commands), a solution with the mechanism, and a revert. Faults are all
reversible and never touch the proven data (topic, lake, catalog contents). State and a log of
exactly what was done live in .gamemaster/ (git-ignored).
"""

import json
import subprocess
import time
import urllib.request
from pathlib import Path

CTX = "k3d-dev"
NS = "tier0"
STATE_DIR = Path(__file__).resolve().parent.parent.parent / ".gamemaster"
STATE = STATE_DIR / "state.json"


def sh(*args, stdin=None, timeout=90):
    r = subprocess.run(["kubectl", "--context", CTX, *args], input=stdin, capture_output=True, text=True, timeout=timeout)
    return r.returncode, (r.stdout + r.stderr).strip()


def node_ip():
    return sh("get", "nodes", "-o", "jsonpath={.items[0].status.addresses[?(@.type=='InternalIP')].address}")[1]


def http(url, timeout=20):
    t = time.time()
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.status, r.read(), time.time() - t
    except urllib.error.HTTPError as e:
        return e.code, e.read(), time.time() - t
    except Exception as e:  # noqa: BLE001 (refused, timeout...)
        return 0, str(e).encode(), time.time() - t


def netpol(name, ports):
    """An egress NetworkPolicy for the API pods that allows ONLY these ports (everything else denied)."""
    plist = ", ".join("{port: %s, protocol: %s}" % (p, proto) for p, proto in ports)
    return f"""apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {{name: {name}, namespace: {NS}}}
spec:
  podSelector: {{matchLabels: {{app: api}}}}
  policyTypes: [Egress]
  egress:
    - ports: [{plist}]
"""


def restart_api():
    """New API pods, so new connections (a policy doesn't cut connections that already exist).
    Then WAIT before anyone queries: k3s's policy enforcer learns a new pod's IP a few seconds
    after it starts; a query in that window opens a connection the policy never covers, and it
    stays open (found while testing this level: the 'fault' did nothing)."""
    sh("-n", NS, "rollout", "restart", "deploy/api")
    sh("-n", NS, "rollout", "status", "deploy/api", "--timeout=120s", timeout=130)
    time.sleep(20)


def api_broken(tries=3):
    """The network levels must really break the API before the level starts. Returns True once
    GET /histogram answers something other than 200; restarts the API pods between tries."""
    for i in range(tries):
        code, _, _ = http(f"http://{node_ip()}:30094/histogram", timeout=20)
        if code != 200:
            return True
        restart_api()
    return False


def check_api_ok():
    code, body, dt = http(f"http://{node_ip()}:30094/histogram")
    return code == 200, f"GET /histogram → HTTP {code} in {dt:.2f} s"


# ---------------------------------------------------------------------------------------------
def _inject_l1():
    return [sh("-n", NS, "scale", "deploy/ingest", "--replicas=0")]


def _revert_l1():
    return [sh("-n", NS, "scale", "deploy/ingest", "--replicas=1")]


def _check_l1():
    code, _, dt = http(f"http://{node_ip()}:30090/stats", timeout=5)
    return code == 200, f"GET ingest /stats on :30090 → HTTP {code}" + ("" if code else " (no answer)")


def _redis(*cmd):
    return sh("-n", NS, "exec", "deploy/redis", "--", "redis-cli", *cmd)


def _inject_l2():
    return [_redis("config", "set", "maxmemory", "1mb")]


def _revert_l2():
    return [_redis("config", "set", "maxmemory", "64mb")]


def _check_l2():
    url = f"http://{node_ip()}:30094/histogram"
    http(url, timeout=60)                          # warm up (fills the cache if it can hold it)
    code, body, dt = http(url, timeout=60)
    try:
        d = json.loads(body)
        ok = code == 200 and d["cache"]["misses"] == 0 and d["ms"] < 300
        return ok, f"2nd identical query: {d['cache']['hits']} hits / {d['cache']['misses']} misses, {d['ms']} ms"
    except (ValueError, KeyError):
        return False, f"HTTP {code}"


def _inject_l3():
    r = sh("apply", "-f", "-", stdin=netpol("api-egress", [(53, "UDP"), (53, "TCP"), (9000, "TCP"), (6379, "TCP")]))
    time.sleep(5)
    restart_api()                                   # "this morning's deploy": new pods, new connections
    return [r, ("symptom", api_broken())]


def _revert_l3():
    return [sh("-n", NS, "delete", "networkpolicy", "api-egress", "--ignore-not-found")]


# (A NetworkPolicy without port 53 does NOT block DNS on this k3s: tested, lookups still worked.
#  So this level takes CoreDNS away instead.)
def _inject_l4():
    r = sh("-n", "kube-system", "scale", "deploy/coredns", "--replicas=0")
    sh("-n", "kube-system", "wait", "--for=delete", "pod", "-l", "k8s-app=kube-dns", "--timeout=60s", timeout=70)
    restart_api()                                   # new pods must look names up: nobody answers
    return [r, ("symptom", api_broken())]


def _revert_l4():
    r = sh("-n", "kube-system", "scale", "deploy/coredns", "--replicas=1")
    sh("-n", "kube-system", "rollout", "status", "deploy/coredns", "--timeout=90s", timeout=100)
    return [r]


def _check_l4():
    ok_api, detail = check_api_ok()
    _, ready = sh("-n", "kube-system", "get", "deploy", "coredns", "-o", "jsonpath={.status.readyReplicas}")
    return ok_api and (ready or "0") != "0", f"{detail} · coredns ready: {ready or 0}"


def _inject_l5():
    return [sh("-n", NS, "annotate", "cluster", "catalog", "cnpg.io/hibernation=on", "--overwrite")]


def _revert_l5():
    return [sh("-n", NS, "annotate", "cluster", "catalog", "cnpg.io/hibernation=off", "--overwrite")]


def _check_l5():
    ok_api, detail = check_api_ok()
    _, ready = sh("-n", NS, "get", "cluster", "catalog", "-o", "jsonpath={.status.readyInstances}")
    return ok_api and ready.strip() == "2", f"{detail} · catalog ready instances: {ready or 0}/2"


LEVELS = [
    dict(id="l1", stars=1, title="Nobody home",
         page="🚨 The detector's sender reports that every POST /events to ingest fails: connection refused on <node-ip>:30090. Nothing has been stored since the page fired.",
         hints=["Is anything listening behind that port? A NodePort only forwards to pods behind a Service.",
                "kubectl -n tier0 get deploy,pods,endpoints: compare what the Deployment wants with what is running.",
                "Why didn't ArgoCD (selfHeal) put it back by itself? Read deploy/apps/tier0.yaml, the ignoreDifferences part."],
         solution="""**Cause:** ingest was scaled to 0 replicas (`kubectl -n tier0 scale deploy/ingest --replicas=0`).

**How to find it:** `kubectl -n tier0 get deploy ingest` shows `0/0`; `kubectl -n tier0 get endpoints ingest` is empty. A Service with no ready endpoints has nothing to forward to, so kube-proxy rejects the connection: "connection refused", fast, not a timeout.

**Fix:** `kubectl -n tier0 scale deploy/ingest --replicas=1` (or the lab's Start on the ingest card). Check: `curl http://<node-ip>:30090/stats`.

**Why GitOps didn't save you:** the tier0 ArgoCD app *ignores* `/spec/replicas` on purpose, so the lab (and later an autoscaler) can change it. The cost: a wrong replica count is drift ArgoCD will never fix. That's a design trade-off you chose.

**Prevention:** alert on `kube_deployment_status_replicas_available{deployment="ingest"} == 0` or `up{job="ingest"} == 0`; an HPA with `minReplicas: 1` owns the count instead of humans.""",
         inject=_inject_l1, revert=_revert_l1, check=_check_l1),
    dict(id="l2", stars=2, title="Cold cache",
         page="🚨 Users say the query API has become slow: it used to answer in ~30 ms, now it takes seconds. The answers look correct.",
         hints=["Correct but slow: which part of a query makes it fast or slow without changing the result?",
                "The API tells you what it did: the 'cache' field in its answer, GET /stats on :30094, or Grafana's 'cache hit ratio' panel.",
                "Redis is up and answering. What decides whether Redis keeps a key? Try redis-cli INFO memory and INFO stats (evicted_keys).",
                "Compare the running config (redis-cli CONFIG GET maxmemory) with deploy/tier0/redis.yaml."],
         solution="""**Cause:** Redis's memory cap was lowered at runtime: `redis-cli CONFIG SET maxmemory 1mb` (the manifest says 64mb).

**Mechanism:** 159 per-file histograms × ~12 KB ≈ 1.9 MB don't fit in 1 MB. With `allkeys-lru`, Redis evicts keys as fast as the API writes them, so every query misses and re-reads all 159 files from MinIO: seconds instead of ~20 ms. Answers stay correct: a cache only changes speed.

**How to find it:** the API's answer says `cache: {hits: 0, misses: 159}` every time; Grafana's hit ratio drops to 0; `redis-cli INFO stats` shows `evicted_keys` climbing; `CONFIG GET maxmemory` → 1048576.

**Fix:** `kubectl -n tier0 exec deploy/redis -- redis-cli CONFIG SET maxmemory 64mb`, or `kubectl -n tier0 rollout restart deploy/redis` (the args restore 64mb; the cache is empty after, one slow query refills it).

**Why GitOps didn't see it:** the change lives inside the running process, not in any Kubernetes object. ArgoCD compares objects, so runtime config drift is invisible to it.

**Prevention:** alert on the cache hit ratio, and on `redis_evicted_keys_total` rising.""",
         inject=_inject_l2, revert=_revert_l2, check=_check_l2),
    dict(id="l3", stars=2, title="The wall",
         page="🚨 Since this morning's deploy of the query API, every GET /histogram answers 503. Ingest, the trigger and the lake look fine.",
         hints=["A 503 from the API means it couldn't reach one of its dependencies. The 503's body and the API's logs say which one.",
                "kubectl -n tier0 logs deploy/api. Then test from inside an API pod: can it open a connection to catalog-ro:5432?",
                "The database is healthy and other pods reach it. What in Kubernetes can filter traffic between pods? kubectl get networkpolicy -A",
                "Why did it break exactly at a deploy, even if the rule was older? Think about connections that already existed."],
         solution="""**Cause:** a NetworkPolicy `api-egress` on the API pods allows egress only to DNS (53), MinIO (9000) and Redis (6379): Postgres (5432) is denied.

**Mechanism:** once a pod is selected by an egress policy, everything not listed is denied (k3s enforces it, here as a refused connection). The API can't reach `catalog-ro` → it can't know which files exist → 503.

**Why "at the deploy":** connections opened *before* a policy exists keep working (connection tracking lets established flows through). The old API pods had a long-lived catalog connection; the deploy created new pods whose new connections were refused. Policy changes often seem to break things "later", at the next restart.

**How to find it:** the 503 body names the psycopg error; `kubectl -n tier0 exec deploy/api -- python -c "import socket; socket.create_connection(('catalog-ro',5432),3)"` fails; `kubectl -n tier0 get networkpolicy` shows `api-egress`.

**Fix:** delete it (`kubectl -n tier0 delete networkpolicy api-egress`) or add port 5432 to it.

**Why GitOps didn't remove it:** ArgoCD prunes only resources it manages. An object created by hand is outside git: ArgoCD doesn't own it and doesn't show it as drift. Cluster objects outside git are invisible to GitOps.""",
         inject=_inject_l3, revert=_revert_l3, check=check_api_ok),
    dict(id="l4", stars=3, title="No phone book",
         page="🚨 The query API answers 503 after a routine restart, with a different error than a refused connection. Ingest and the trigger seem fine.",
         hints=["Read the exact error text in the 503 body or kubectl -n tier0 logs deploy/api.",
                "'could not translate host name' / 'Name or service not known': who turns catalog-ro into an IP address inside the cluster?",
                "Cluster DNS is a Deployment in kube-system behind the kube-dns Service (10.43.0.10:53). Is it running? kubectl -n kube-system get deploy,pods",
                "Why does only the API fail, while the trigger and the ledger keep working? Think about when each of them looked names up."],
         solution="""**Cause:** cluster DNS was switched off: `kubectl -n kube-system scale deploy/coredns --replicas=0`, then the API was restarted.

**Mechanism:** every pod's `/etc/resolv.conf` points at `10.43.0.10`, the `kube-dns` Service. With no CoreDNS pods behind it, lookups time out, so `catalog-ro`, `redis` and `minio` can't be turned into IPs: psycopg says `could not translate host name "catalog-ro"` → 503. The ports are fine; only the names are gone.

**Why only the API:** the trigger, the ledger and ingest looked their names up when they started and still hold those connections; a connection, once open, doesn't need DNS again. The restarted API pods had to look everything up and failed. DNS outages hit whatever restarts or reconnects next: they spread slowly, which makes them confusing.

**How to find it:** the exact error text (a name-resolution error, not "connection refused"); `kubectl -n tier0 exec deploy/api -- python -c "import socket; socket.gethostbyname('catalog-ro')"` fails; `kubectl -n kube-system get deploy coredns` → 0/0.

**Fix:** `kubectl -n kube-system scale deploy/coredns --replicas=1` (the API reconnects on the next request).

**Prevention and GitOps:** CoreDNS is a k3s add-on, not in our git, so ArgoCD never sees it. Run ≥ 2 replicas with a PodDisruptionBudget, and alert when kube-dns has no ready endpoints. The classic saying: "It's always DNS".""",
         inject=_inject_l4, revert=_revert_l4, check=_check_l4),
    dict(id="l5", stars=3, title="Asleep",
         page="🚨 The query API answers 503 and Grafana's catalog panels went blank. Nobody deployed anything and no pod is crash-looping.",
         hints=["Which dependency's pods are missing? kubectl -n tier0 get pods",
                "The catalog pods aren't crashing: they don't exist. Who creates them? (Not a Deployment, not a StatefulSet.)",
                "kubectl -n tier0 get cluster catalog -o yaml: read status and metadata.annotations.",
                "CloudNativePG can shut a cluster down on purpose while keeping its disks. What's that feature called?"],
         solution="""**Cause:** the CNPG cluster was **hibernated**: `kubectl -n tier0 annotate cluster catalog cnpg.io/hibernation=on`.

**Mechanism:** hibernation makes the operator delete the Postgres pods but keep their PVCs (data intact). No pods → `catalog-ro` and `catalog-rw` have no endpoints → the API can't list files → 503; Grafana's Postgres metrics vanish because there's nothing to scrape. The trigger would also fail to commit catalog rows (and keep its rows pending, then pause) if events were flowing.

**How to find it:** no `catalog-*` pods in `kubectl get pods`; `kubectl get cluster catalog` shows the hibernated condition; the annotation is on the Cluster object.

**Fix:** `kubectl -n tier0 annotate cluster catalog cnpg.io/hibernation=off --overwrite`; the operator recreates the pods from the same PVCs (about a minute), then the API answers again.

**Why GitOps didn't fix it:** the annotation isn't in git's manifest, and an *extra* field on a live object isn't drift for ArgoCD's comparison. And the operator obeyed it: with operators, the custom resource is the control panel, and anyone who can edit it can stop the database.""",
         inject=_inject_l5, revert=_revert_l5, check=_check_l5),
]
BY_ID = {lv["id"]: lv for lv in LEVELS}


# ---------------------------------------------------------------------------------------------
def _load():
    try:
        return json.loads(STATE.read_text())
    except (OSError, ValueError):
        return {"active": None, "solved": {}}


def _save(st):
    STATE_DIR.mkdir(exist_ok=True)
    STATE.write_text(json.dumps(st, indent=1))


def _log(msg):
    STATE_DIR.mkdir(exist_ok=True)
    with open(STATE_DIR / "game-log.txt", "a") as f:
        f.write(time.strftime("%F %T ") + msg + "\n")


def public():
    """What the lab shows: levels without faults or solutions, plus the active game's progress."""
    st = _load()
    out = {"levels": [dict(id=lv["id"], stars=lv["stars"], title=lv["title"], n_hints=len(lv["hints"]),
                           solved=st["solved"].get(lv["id"])) for lv in LEVELS], "active": None}
    a = st.get("active")
    if a:
        lv = BY_ID[a["id"]]
        out["active"] = dict(id=a["id"], title=lv["title"], page=lv["page"], started=a["started"],
                             hints=lv["hints"][:a["hints"]], solution=lv["solution"] if a.get("solution") else None)
    return out


def start(level_id):
    lv = BY_ID.get(level_id)
    if not lv:
        return {"error": "no such level"}
    st = _load()
    if st.get("active"):                            # one fault at a time: undo the previous one first
        _log(f"revert {st['active']['id']} (starting {level_id})")
        BY_ID[st["active"]["id"]]["revert"]()
    _log(f"inject {level_id}: {lv['title']}")
    res = lv["inject"]()
    _log(f"  -> {res}")
    if ("symptom", False) in res:                   # the fault didn't take effect: undo, don't start a fake level
        lv["revert"]()
        _log(f"  symptom not reproduced: reverted {level_id}")
        return {"error": "the fault didn't take effect (the API still answers); reverted. Try again."}
    st["active"] = {"id": level_id, "started": time.time(), "hints": 0, "solution": False}
    _save(st)
    return public()


def hint(level_id):
    st = _load()
    a = st.get("active")
    if not a or a["id"] != level_id:
        return {"error": "start this level first"}
    a["hints"] = min(len(BY_ID[level_id]["hints"]), a["hints"] + 1)
    _save(st)
    return public()


def solution(level_id):
    st = _load()
    a = st.get("active")
    if not a or a["id"] != level_id:
        return {"error": "start this level first"}
    a["solution"] = True
    _save(st)
    return public()


def check(level_id):
    st = _load()
    a = st.get("active")
    if not a or a["id"] != level_id:
        return {"error": "start this level first"}
    ok, detail = BY_ID[level_id]["check"]()
    _log(f"check {level_id}: {'FIXED' if ok else 'not yet'} ({detail})")
    res = {"fixed": ok, "detail": detail}
    if ok:
        took = time.time() - a["started"]
        st["solved"][level_id] = {"seconds": round(took), "hints": a["hints"], "solution": a["solution"]}
        st["active"] = None
        _save(st)
        res.update(seconds=round(took), hints=a["hints"])
    return res


def give_up(level_id):
    st = _load()
    a = st.get("active")
    if not a or a["id"] != level_id:
        return {"error": "this level isn't running"}
    _log(f"give up {level_id}: revert")
    res = BY_ID[level_id]["revert"]()
    st["active"] = None
    _save(st)
    return dict(public(), reverted=str(res))
