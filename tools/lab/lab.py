"""Tier-0 lab: start/stop/kill pipeline pieces from a browser and watch the numbers.

    python3 tools/lab/lab.py                         # then open http://localhost:8800
    LAB_RUNTIME=containers python3 tools/lab/lab.py  # step 9: ingest/sim/trigger via docker compose
    LAB_RUNTIME=k8s python3 tools/lab/lab.py         # steps 10-11: ingest/trigger/Redpanda are pods on k3d

Standard library only. It runs the real binaries (ingest, detector-sim, d2, oha, and anything
declared in pipeline.json) as child processes, scrapes JSON counters (GET /stats) and the sim's
and d2's stderr once per second, and serves index.html plus a small JSON API.
It is a teaching tool, not part of the pipeline.
"""

import html
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs
from urllib.request import urlopen

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gamemaster  # noqa: E402  (break-fix levels; spoilers inside)

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
PIPELINE = Path(os.environ["LAB_PIPELINE"]) if os.environ.get("LAB_PIPELINE") else HERE / "pipeline.json"
# "local": ingest, sim and trigger run as processes on this machine (steps 3-8).
# "containers": the same programs run from their images, via compose.yaml (step 9).
RUNTIME = os.environ.get("LAB_RUNTIME", "local")
COMPOSE = ["docker", "compose"]
SIM_CONTAINER = os.environ.get("COMPOSE_PROJECT_NAME", "tier0") + "-sim-lab"   # name of the lab's sim run
KUBE_CONTEXT = os.environ.get("KUBE_CONTEXT", "k3d-dev")
K8S_NS = "tier0"
# What the lab may scale from the browser (kind/name -> label of its pods). Nothing else.
K8S_WORKLOADS = {"deployment/ingest": "app=ingest", "statefulset/trigger": "app=trigger",
                 "statefulset/redpanda": "app=redpanda", "statefulset/ledger": "app=ledger"}


def kubectl(*args, timeout=6):
    return subprocess.run(["kubectl", "--context", KUBE_CONTEXT, "-n", K8S_NS, *args],
                          capture_output=True, text=True, timeout=timeout)


def k8s_node_ip():
    """Any node's IP works for a NodePort: kube-proxy opens the port on every node. On Linux the
    k3d nodes are Docker containers on a bridge network your laptop can reach directly."""
    try:
        r = subprocess.run(["kubectl", "--context", KUBE_CONTEXT, "get", "nodes", "-o",
                            "jsonpath={.items[0].status.addresses[?(@.type=='InternalIP')].address}"],
                           capture_output=True, text=True, timeout=6)
        return r.stdout.strip() or "127.0.0.1"
    except (OSError, subprocess.TimeoutExpired):
        return "127.0.0.1"


NODE_IP = k8s_node_ip() if RUNTIME == "k8s" else None
INGEST_DIR = ROOT / "ingest"
INGEST_BIN = INGEST_DIR / "bin" / "ingest"
D2_DIR = ROOT / "drills" / "d2"
D2_BIN = D2_DIR / "bin" / "d2"
SIM_DIR = ROOT / "detector-sim"
SIM_PY = SIM_DIR / ".venv" / "bin" / "python"
INGEST_PORT = int(os.environ.get("INGEST_PORT", "8090"))
LAB_PORT = int(os.environ.get("LAB_PORT", "8800"))
INGEST_URL = f"http://{NODE_IP}:30090" if RUNTIME == "k8s" else f"http://localhost:{INGEST_PORT}"
D2_QUEUE = 100

# A valid v1 event for load tests (oha sends the same body every time).
OHA_BODY = json.dumps({
    "v": 1, "dataset": "oha", "event_id": 1, "sent_at_ns": 1,
    "muons": [{"pt": 10.5, "eta": -0.4, "phi": -0.27, "charge": 1},
              {"pt": 16.3, "eta": 0.35, "phi": 2.54, "charge": -1}],
}, separators=(",", ":"))

# sim stderr. The accepted/rejected/failed part only exists when the sim POSTs itself (--url).
SIM_LINE = re.compile(r"sent=([\d,]+) rate=[\d,]+/s max_lag=([\d.]+)ms"
                      r"(?: accepted=([\d,]+) rejected=([\d,]+) failed=([\d,]+))?")
SIM_DONE = re.compile(r"done: sent=([\d,]+) .*?/s\)"
                      r"(?: accepted=([\d,]+) rejected=([\d,]+) failed=([\d,]+))?")
D2_LINE = re.compile(r"accepted=(\d+) \(\+\d+/s\) rejected=(\d+) failed=(\d+) queued=(\d+)")
D2_DONE = re.compile(r"done: workers=\d+ read=(\d+) accepted=(\d+) rejected=(\d+) failed=(\d+) abandoned=(\d+)")
INGEST_FINAL = re.compile(r"final: accepted=(\d+) rejected=(\d+)")


def num(s):
    return int(s.replace(",", "")) if s else 0


def port_busy(port):
    with socket.socket() as s:
        s.settimeout(0.2)
        return s.connect_ex(("127.0.0.1", port)) == 0


def alive(p):
    return p is not None and p.poll() is None


PROM_LINE = re.compile(r'^([a-zA-Z_:][\w:]*)(?:\{([^}]*)\})?\s+(\S+)')


def parse_prom(text):
    """Prometheus text format -> list of (name, {label: value}, float). Comments skipped."""
    out = []
    for line in text.splitlines():
        if not line or line[0] == "#":
            continue
        m = PROM_LINE.match(line)
        if m:
            labels = dict(re.findall(r'(\w+)="([^"]*)"', m[2] or ""))
            try:
                out.append((m[1], labels, float(m[3])))
            except ValueError:
                pass
    return out


def kafka_view(samples, topic):
    """Per-partition high watermarks and per-group committed offsets for one topic (Redpanda metrics)."""
    parts, groups, produced, fetched = {}, {}, 0, 0
    for name, lb, v in samples:
        if lb.get("redpanda_topic") != topic:
            continue
        if name == "redpanda_kafka_max_offset":
            parts[int(lb["redpanda_partition"])] = int(v)
        elif name == "redpanda_kafka_consumer_group_committed_offset":
            groups.setdefault(lb["redpanda_group"], {})[int(lb["redpanda_partition"])] = int(v)
        elif name == "redpanda_kafka_records_produced_total":
            produced += int(v)
        elif name == "redpanda_kafka_records_fetched_total":
            fetched += int(v)
    lag = {g: sum(max(0, hw - offs.get(p, 0)) for p, hw in parts.items()) for g, offs in groups.items()}
    stats = {"messages": sum(parts.values()), "produced": produced, "fetched": fetched,
             "partitions": len(parts), "groups": len(groups), "max_lag": max(lag.values(), default=0)}
    return {"topic": topic, "partitions": parts, "groups": groups, "lag": lag}, stats


def go_build(src_dir, out, log):
    log("lab", f"building {src_dir.relative_to(ROOT)} (go build)")
    b = subprocess.run(["go", "build", "-o", str(out), "."], cwd=src_dir, capture_output=True, text=True)
    if b.returncode:
        log("lab", b.stderr)
        return f"go build of {src_dir.relative_to(ROOT)} failed, see log"
    return None


class Lab:
    def __init__(self):
        self.lock = threading.Lock()
        self.t0 = time.time()
        self.logs = deque(maxlen=400)       # (seq, t, source, line)
        self.log_seq = 0
        self.samples = deque(maxlen=900)    # one per second: 15 minutes of history
        self.ingest = self.sim = self.d2 = self.oha = None
        self.ingest_launch_ns = 0
        self.k8s = None                     # last snapshot of pods/controllers/events (k8s runtime)
        self.generic = {}                   # node id -> Popen, for pipeline.json "process" nodes
        self.generic_stats = {}             # node id -> last JSON from its stats_url
        self.kafka = {}                     # node id -> {partitions, groups, lag} for "kafka" nodes
        self.ingest_live = None             # last /stats answer from ingest
        self.ingest_closed = 0              # accepted, summed over ingest processes that ended
        self._ingest_final = None
        self.cur = self._zero()             # counters of the current sim run
        self.prev = self._zero()            # summed over finished runs (keeps charts continuous)
        self.sender = "python"
        self.run = None                     # the sim run in progress
        self.runs = deque(maxlen=20)        # finished sim runs, newest first
        self.oha_runs = deque(maxlen=30)
        self.external = None
        self._pipe_mtime = 0
        self.pipeline = {}
        threading.Thread(target=self._sampler, daemon=True).start()
        if RUNTIME == "k8s":
            threading.Thread(target=self._k8s_watcher, daemon=True).start()

    @staticmethod
    def _zero():
        return {"sent": 0, "accepted": 0, "rejected": 0, "failed": 0, "lag": 0.0,
                "queued": 0, "abandoned": 0}

    # ---------- helpers ----------
    def log(self, source, line):
        with self.lock:
            self.log_seq += 1
            self.logs.append((self.log_seq, round(time.time() - self.t0, 1), source, line.rstrip()))

    def _pump(self, stream, source, parse=None):
        for raw in stream:
            line = raw.decode(errors="replace")
            self.log(source, line)
            if parse:
                parse(line)

    def load_pipeline(self):
        try:
            m = PIPELINE.stat().st_mtime
            if m != self._pipe_mtime:
                self.pipeline = json.loads(PIPELINE.read_text())
                if RUNTIME == "k8s":    # a node's "k8s" block replaces its fields; {node} = a node IP
                    for n in self.pipeline.get("nodes", []):
                        if "k8s" in n:
                            n.update(json.loads(json.dumps(n.pop("k8s")).replace("{node}", NODE_IP)))
                self.pipeline["version"] = m
                self._pipe_mtime = m
        except (OSError, json.JSONDecodeError) as e:
            self.pipeline = {"nodes": [], "edges": [], "error": str(e), "version": -1}
        return self.pipeline

    def node(self, nid):
        return next((n for n in self.load_pipeline().get("nodes", []) if n["id"] == nid), None)

    def kafka_count(self):
        """Messages in the topic of the first 'kafka' node (sum of partition high watermarks), or None."""
        for nid, view in self.kafka.items():
            return sum(view["partitions"].values())
        return None

    def ingest_total(self):
        # ingest_live stays set after the process dies, until _watch_ingest moves its count into
        # ingest_closed (under the lock). So the total never dips and jumps back: no fake spikes.
        live = self.ingest_live["accepted"] if self.ingest_live else 0
        return self.ingest_closed + live

    # ---------- ingest ----------
    def start_ingest(self):
        if RUNTIME == "k8s":
            return self.k8s_scale("deployment/ingest", 1)
        if alive(self.ingest):
            return "ingest is already running"
        if port_busy(INGEST_PORT):
            return (f"port {INGEST_PORT} is used by another process (your own `go run`?). "
                    f"Stop it first: lab-managed ingest needs the port.")
        self.ingest_live = None
        k = next((n["kafka"] for n in self.load_pipeline().get("nodes", []) if n.get("kafka")), None)
        self.ingest_launch_ns = time.time_ns()
        if RUNTIME == "containers":
            # `up --build` rebuilds the image if the code changed (the container twin of `go build`),
            # then stays attached: it exits when the container exits, like a child process would.
            cmd = COMPOSE + ["up", "--build", "--no-deps", "--no-log-prefix", "ingest"]
            env = dict(os.environ, TOPIC=k["topic"] if k else "raw-events", INGEST_PORT=str(INGEST_PORT))
            self.log("lab", "$ " + " ".join(cmd))
            self.ingest = subprocess.Popen(cmd, cwd=ROOT, env=env,
                                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            out = self.ingest.stdout
        else:
            err = go_build(INGEST_DIR, INGEST_BIN, self.log)
            if err:
                return err
            cmd = [str(INGEST_BIN), "-addr", f":{INGEST_PORT}"]
            if k:   # one source of truth: ingest produces to the topic the topic view shows
                cmd += ["-topic", k["topic"], "-brokers", k.get("brokers", "localhost:19092")]
            self.log("lab", "$ " + " ".join(cmd[1:]).join(["ingest ", ""]))
            self.ingest = subprocess.Popen(cmd,
                                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            out = self.ingest.stderr
        proc = self.ingest
        threading.Thread(target=self._pump, args=(out, "ingest", self._ingest_line),
                         daemon=True).start()
        threading.Thread(target=self._watch_ingest, args=(proc,), daemon=True).start()
        return None

    def _ours(self, st):
        """Is this /stats answer from the ingest we started? Locally: same pid. In a container the
        pid is always 1, so: started after we launched it (same kernel clock inside and outside)."""
        if RUNTIME == "containers":
            return st.get("started_ns", 0) >= self.ingest_launch_ns
        return st.get("pid") == self.ingest.pid

    def _ingest_line(self, line):
        m = INGEST_FINAL.search(line)
        if m:
            with self.lock:
                self._ingest_final = int(m.group(1))

    def _watch_ingest(self, proc):
        self._ingest_final = None
        code = proc.wait()
        time.sleep(0.2)                                   # let the stderr pump read the last line
        with self.lock:
            if self._ingest_final is not None:            # graceful: exact final count
                self.ingest_closed += self._ingest_final
                note = f"ingest exited (code {code}); final count {self._ingest_final} is exact"
            else:                                         # killed: only the last scrape is known
                last = self.ingest_live["accepted"] if self.ingest_live else 0
                self.ingest_closed += last
                if self.run:
                    self.run["exact"] = False
                note = (f"ingest died (code {code}) without a final count; using last scrape "
                        f"({last}). Anything it accepted after that scrape is unknown.")
            self.ingest_live = None
        self.log("lab", note)

    def stop_ingest(self, sig):
        if RUNTIME == "k8s":
            # Stop = desired replicas 0: the controller deletes the pod; the kubelet sends SIGTERM,
            # waits terminationGracePeriodSeconds, then SIGKILL. kill -9 = a real crash (see cri_kill).
            return self.k8s_scale("deployment/ingest", 0) if sig == signal.SIGTERM else self.cri_kill("app=ingest")
        if not alive(self.ingest):
            return "ingest is not running"
        if RUNTIME == "containers":
            # Signal the container, not the `compose up` client: docker stop = SIGTERM, then
            # SIGKILL after stop_grace_period; docker kill -s SIGKILL = no warning at all.
            cmd = COMPOSE + (["stop", "ingest"] if sig == signal.SIGTERM else ["kill", "-s", "SIGKILL", "ingest"])
            self.log("lab", "$ " + " ".join(cmd))
            threading.Thread(target=subprocess.run, args=(cmd,), kwargs={"cwd": ROOT, "capture_output": True},
                             daemon=True).start()
            return None
        self.log("lab", f"sending {sig.name} to ingest (pid {self.ingest.pid})")
        self.ingest.send_signal(sig)
        return None

    # ---------- sim (+ optional d2 pool) ----------
    def start_sim(self, rate, start, limit, sender, workers):
        if alive(self.sim) or alive(self.d2):
            return "a sim run is already going"
        if RUNTIME == "local" and not SIM_PY.exists():
            return "detector-sim/.venv missing: run `uv sync` in detector-sim/"
        if sender == "d2":
            err = go_build(D2_DIR, D2_BIN, self.log)
            if err:
                return err
        if RUNTIME == "containers":
            # -T: no TTY, so the sim's stdout is a pipe (d2 reads it). The sim reaches ingest by its
            # service name on the compose network; d2 runs on the host and uses the published port.
            cmd = COMPOSE + ["run", "--rm", "-T", "--build", "--no-deps", "--name", SIM_CONTAINER, "sim",
                             "--rate", str(rate), "--start", str(start)]
            url = "http://ingest:8090/events"
        else:
            cmd = [str(SIM_PY), "sim.py", "--rate", str(rate), "--start", str(start)]
            url = f"{INGEST_URL}/events"
        if limit:
            cmd += ["--limit", str(limit)]
        if sender == "python":
            cmd += ["--url", url]
        with self.lock:
            for k in ("sent", "accepted", "rejected", "failed"):
                self.prev[k] += self.cur[k]
            self.cur = self._zero()
            self.sender = sender
            self.run = {"rate": rate, "start": start, "limit": limit, "sender": sender,
                        "workers": workers if sender == "d2" else 1, "t_start": time.time(),
                        "ingest_base": self.ingest_total(), "kafka_base": self.kafka_count(),
                        "exact": True, "oha_during": False}
        if sender == "d2":
            self.log("lab", "$ " + " ".join(cmd[1:]) + f" | d2 -workers {workers}")
            self.sim = subprocess.Popen(cmd, cwd=ROOT if RUNTIME == "containers" else SIM_DIR,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            self.d2 = subprocess.Popen([str(D2_BIN), "-workers", str(workers), "-queue", str(D2_QUEUE),
                                        "-url", f"{INGEST_URL}/events"],
                                       stdin=self.sim.stdout, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            self.sim.stdout.close()          # d2 now owns the read end; sim gets SIGPIPE if d2 dies
            threading.Thread(target=self._pump, args=(self.d2.stderr, "d2", self._d2_line), daemon=True).start()
        else:
            self.log("lab", "$ " + " ".join(cmd[1:]))
            self.d2 = None
            self.sim = subprocess.Popen(cmd, cwd=ROOT if RUNTIME == "containers" else SIM_DIR,
                                        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        threading.Thread(target=self._pump, args=(self.sim.stderr, "sim", self._sim_line), daemon=True).start()
        threading.Thread(target=self._watch_sim, args=(self.sim, self.d2), daemon=True).start()
        return None

    def _sim_line(self, line):
        m = SIM_LINE.search(line) or SIM_DONE.search(line)
        if not m:
            return
        with self.lock:
            if m.re is SIM_LINE:
                self.cur["sent"], self.cur["lag"] = num(m[1]), float(m[2])
                if m[3] is not None:
                    self.cur.update(accepted=num(m[3]), rejected=num(m[4]), failed=num(m[5]))
            else:
                self.cur["sent"], self.cur["lag"] = num(m[1]), 0.0
                if m[2] is not None:
                    self.cur.update(accepted=num(m[2]), rejected=num(m[3]), failed=num(m[4]))

    def _d2_line(self, line):
        m = D2_LINE.search(line)
        if m:
            with self.lock:
                self.cur.update(accepted=int(m[1]), rejected=int(m[2]), failed=int(m[3]), queued=int(m[4]))
        m = D2_DONE.search(line)
        if m:
            with self.lock:
                self.cur.update(accepted=int(m[2]), rejected=int(m[3]), failed=int(m[4]),
                                abandoned=int(m[5]), queued=0)

    def _watch_sim(self, sim, d2):
        sim.wait()
        if d2 is not None:
            d2.wait()                       # the pool drains the pipe after the sim ends
        time.sleep(1.5)                     # one more ingest scrape after the last request
        with self.lock:
            r, self.run = self.run, None
            if r is None:
                return
            r.update(t_end=time.time(), sent=self.cur["sent"], sim_accepted=self.cur["accepted"],
                     rejected=self.cur["rejected"], failed=self.cur["failed"],
                     abandoned=self.cur["abandoned"],
                     ingest_received=self.ingest_total() - r["ingest_base"])
            k = self.kafka_count()
            r["kafka_received"] = (k - r["kafka_base"]) if k is not None and r["kafka_base"] is not None else None
            self.runs.appendleft(r)
        self.log("lab", f"run finished: sender got accepted={r['sim_accepted']}, "
                        f"ingest received {r['ingest_received']}")

    def stop_sim(self):
        if not alive(self.sim) and not alive(self.d2):
            return "sim is not running"
        if alive(self.sim) and RUNTIME == "containers":
            subprocess.run(["docker", "kill", "--signal", "INT", SIM_CONTAINER], capture_output=True)
        elif alive(self.sim):
            self.sim.send_signal(signal.SIGINT)   # sim prints its summary; d2 then sees EOF and drains
        elif alive(self.d2):
            self.d2.send_signal(signal.SIGINT)
        return None

    # ---------- oha ----------
    def start_oha(self, conc, seconds):
        if alive(self.oha):
            return "a load test is already running"
        if (RUNTIME == "k8s" and self._scrape(f"{INGEST_URL}/stats") is None) or \
                (RUNTIME != "k8s" and not port_busy(INGEST_PORT)):
            return "nothing is listening on the ingest port"
        cmd = ["oha", "-z", f"{seconds}s", "-c", str(conc), "-m", "POST",
               "-H", "Content-Type: application/json", "-d", OHA_BODY,
               "--no-tui", "--output-format", "json", f"{INGEST_URL}/events"]
        with self.lock:
            if self.run:
                self.run["oha_during"] = True
        self.log("lab", f"$ oha -z {seconds}s -c {conc} -m POST <valid event> {INGEST_URL}/events")
        self.oha = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        threading.Thread(target=self._watch_oha, args=(self.oha, conc, seconds), daemon=True).start()
        return None

    def _watch_oha(self, proc, conc, seconds):
        out, err = proc.communicate()
        try:
            d = json.loads(out)
        except json.JSONDecodeError:
            self.log("oha", (err or out).decode(errors="replace")[:500])
            return
        s, p = d["summary"], d.get("latencyPercentiles", {})
        r = {"conc": conc, "seconds": seconds, "rps": s["requestsPerSec"],
             "avg_ms": (s.get("average") or 0) * 1e3, "p99_ms": (p.get("p99") or 0) * 1e3,
             "codes": d.get("statusCodeDistribution", {}), "errors": d.get("errorDistribution", {})}
        r["little_rps"] = conc / (r["avg_ms"] / 1e3) if r["avg_ms"] else 0
        with self.lock:
            self.oha_runs.appendleft(r)
            if self.run:
                self.run["oha_during"] = True
        self.log("oha", f"c={conc}: {r['rps']:,.0f} req/s, avg {r['avg_ms']:.3f} ms, "
                        f"p99 {r['p99_ms']:.3f} ms, status {r['codes']}")

    # ---------- generic components from pipeline.json ----------
    def generic_action(self, nid, action):
        n = self.node(nid)
        if not n or "process" not in n:
            return f"{nid}: no 'process' in pipeline.json"
        # In container mode a node may declare a "container" variant (compose commands) instead.
        spec = n["container"] if RUNTIME == "containers" and "container" in n else n["process"]
        p = self.generic.get(nid)
        if action == "start":
            if alive(p):
                return f"{nid} is already running"
            cwd = ROOT / spec.get("cwd", ".")
            self.log("lab", f"$ {' '.join(spec['cmd'])}   (in {cwd.relative_to(ROOT)})")
            try:
                k = next((x["kafka"] for x in self.load_pipeline().get("nodes", []) if x.get("kafka")), None)
                env = dict(os.environ, TOPIC=k["topic"] if k else "raw-events")   # compose.yaml reads ${TOPIC}
                env.update(spec.get("env", {}))     # e.g. the trigger's MinIO credentials (step 13)
                p = subprocess.Popen(spec["cmd"], cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            except OSError as e:
                return f"{nid}: {e}"
            self.generic[nid] = p
            threading.Thread(target=self._pump, args=(p.stdout, nid), daemon=True).start()
            threading.Thread(target=lambda: self.log("lab", f"{nid} exited (code {p.wait()})"),
                             daemon=True).start()
            return None
        custom = spec.get("stop_cmd" if action == "term" else "kill_cmd")
        if custom and custom[0] == "lab:crikill":
            return self.cri_kill(custom[1])
        if custom:
            # e.g. Docker: the container is a child of the Docker daemon, not of `docker run`,
            # so signalling the client process would not reliably stop (and never kills) the container.
            self.log("lab", "$ " + " ".join(custom))
            r = subprocess.run(custom, capture_output=True, text=True)
            if r.returncode:
                return f"{nid}: {(r.stderr or r.stdout).strip()}"
            return None
        if not alive(p):
            return f"{nid} is not running"
        p.send_signal(signal.SIGTERM if action == "term" else signal.SIGKILL)
        return None

    # ---------- Kubernetes (k8s runtime) ----------
    def k8s_scale(self, workload, replicas):
        if workload not in K8S_WORKLOADS or not 0 <= replicas <= 5:
            return f"not allowed: scale {workload} {replicas}"
        cmd = ["scale", workload, f"--replicas={replicas}"]
        self.log("lab", "$ kubectl -n tier0 " + " ".join(cmd))
        r = kubectl(*cmd)
        return (r.stderr or r.stdout).strip() if r.returncode else None

    def k8s_delete_pod(self, pod):
        if not re.fullmatch(r"(ingest|trigger|redpanda|ledger)-[\w-]+", pod):
            return f"not allowed: delete pod {pod}"
        self.log("lab", f"$ kubectl -n tier0 delete pod {pod} --wait=false")
        r = kubectl("delete", "pod", pod, "--wait=false")
        return (r.stderr or r.stdout).strip() if r.returncode else None

    def cri_kill(self, selector):
        """A real kill -9. `kubectl delete pod --force --grace-period=0` is NOT one: the kubelet
        still sends SIGTERM first. So go under Kubernetes, to the container runtime on the node:
        k3d nodes are Docker containers, so `docker exec <node> crictl stop -t 0 <id>` = SIGKILL.
        The pod stays; the kubelet restarts the container in it (RESTARTS +1, exit code 137)."""
        r = kubectl("get", "pods", "-l", selector, "-o", "json")
        pods = [p for p in json.loads(r.stdout or "{}").get("items", [])
                if p.get("status", {}).get("containerStatuses") and not p["metadata"].get("deletionTimestamp")]
        if not pods:
            return f"no running pod with {selector}"
        p = pods[0]
        node = p["spec"]["nodeName"]
        cid = p["status"]["containerStatuses"][0].get("containerID", "").split("://")[-1]
        if not cid:
            return f"{p['metadata']['name']}: no container to kill yet"
        self.log("lab", f"$ docker exec {node} crictl stop -t 0 {cid[:12]}   (SIGKILL {p['metadata']['name']})")
        r = subprocess.run(["docker", "exec", node, "crictl", "stop", "-t", "0", cid], capture_output=True, text=True)
        return (r.stderr or r.stdout).strip() if r.returncode else None

    def _k8s_watcher(self):
        """Every 2 s: pods (where, state, restarts), controllers (desired vs ready), recent events."""
        nodes, nodes_at = [], 0
        while True:
            try:
                if time.time() - nodes_at > 15:
                    r = subprocess.run(["kubectl", "--context", KUBE_CONTEXT, "get", "nodes", "-o", "json"],
                                       capture_output=True, text=True, timeout=6)
                    nodes = [{"name": n["metadata"]["name"],
                              "role": "control-plane" if "node-role.kubernetes.io/control-plane" in n["metadata"].get("labels", {}) else "worker",
                              "ready": any(c["type"] == "Ready" and c["status"] == "True" for c in n["status"]["conditions"])}
                             for n in json.loads(r.stdout)["items"]]
                    nodes_at = time.time()
                pods = json.loads(kubectl("get", "pods", "-o", "json").stdout)["items"]
                ctrls = json.loads(kubectl("get", "deployments,statefulsets", "-o", "json").stdout)["items"]
                evs = json.loads(kubectl("get", "events", "-o", "json").stdout)["items"]
                now = time.time()
                snap = {"nodes": nodes, "pods": [], "controllers": [], "events": [], "ready": {}}
                for p in pods:
                    st, md = p.get("status", {}), p["metadata"]
                    cs = st.get("containerStatuses") or []
                    ics = st.get("initContainerStatuses") or []
                    state = st.get("phase", "?")
                    for c in ics:
                        w = c.get("state", {}).get("waiting") or c.get("state", {}).get("running")
                        if not c.get("ready") and w is not None:
                            state = "Init: " + (c["state"]["waiting"]["reason"] if c["state"].get("waiting") else c["name"])
                    for c in cs:
                        if c.get("state", {}).get("waiting"):
                            state = c["state"]["waiting"]["reason"]
                    if md.get("deletionTimestamp"):
                        state = "Terminating"
                    ready = bool(cs) and all(c.get("ready") for c in cs)
                    app = md.get("labels", {}).get("app", "")
                    if ready and not md.get("deletionTimestamp"):
                        snap["ready"][app] = snap["ready"].get(app, 0) + 1
                    last = (cs[0].get("lastState", {}).get("terminated") or {}) if cs else {}
                    snap["pods"].append({
                        "name": md["name"], "app": app, "node": p["spec"].get("nodeName"), "state": state,
                        "ready": ready, "restarts": sum(c.get("restartCount", 0) for c in cs),
                        "last_exit": f"{last.get('exitCode')} {last.get('reason', '')}".strip() if last else "",
                        "pvc": [v["persistentVolumeClaim"]["claimName"] for v in p["spec"].get("volumes", []) if "persistentVolumeClaim" in v],
                        "owner": (md.get("ownerReferences") or [{}])[0].get("kind", ""), "ip": st.get("podIP", "")})
                for c in ctrls:
                    snap["controllers"].append({"kind": c["kind"], "name": c["metadata"]["name"],
                                                "want": c["spec"].get("replicas", 0),
                                                "ready": c.get("status", {}).get("readyReplicas", 0) or 0})
                def ts(e):
                    return e.get("lastTimestamp") or e.get("eventTime") or e["metadata"].get("creationTimestamp") or ""
                for e in sorted(evs, key=ts)[-16:][::-1]:
                    o = e.get("involvedObject", {})
                    snap["events"].append({"t": ts(e)[11:19], "type": e.get("type", ""), "reason": e.get("reason", ""),
                                           "obj": f"{o.get('kind', '').lower()}/{o.get('name', '')}",
                                           "msg": (e.get("message") or "")[:160], "count": e.get("count") or 1})
                with self.lock:
                    self.k8s = snap
            except (OSError, ValueError, KeyError, subprocess.TimeoutExpired) as ex:
                with self.lock:
                    self.k8s = {"error": f"kubectl: {ex}"}
            time.sleep(2)

    # ---------- sampling ----------
    def _scrape(self, url):
        try:
            with urlopen(url, timeout=0.5) as r:
                return json.load(r)
        except (OSError, ValueError):
            return None

    def _sampler(self):
        while True:
            time.sleep(1.0)
            ingest_stats = self._scrape(f"{INGEST_URL}/stats") if (alive(self.ingest) or RUNTIME == "k8s") else None
            gen, kafka = {}, {}
            for n in self.load_pipeline().get("nodes", []):
                if n.get("kafka"):
                    k = n["kafka"]
                    try:
                        with urlopen(k["prom_url"], timeout=0.5) as r:
                            view, st = kafka_view(parse_prom(r.read().decode()), k["topic"])
                        gen[n["id"]], kafka[n["id"]] = st, view
                    except (OSError, ValueError, KeyError):
                        pass
                elif n.get("stats_url") and not n.get("builtin"):
                    st = self._scrape(n["stats_url"])
                    if st is not None:
                        gen[n["id"]] = st
            with self.lock:
                # only accept a scrape from the ingest process that is running now (not a stale
                # answer from one that died while we were scraping it)
                note = None
                if RUNTIME == "k8s":
                    # No child process to watch: the pod can be replaced or its container restarted
                    # behind our back. A new started_ns = a new ingest process; fold the old count in.
                    multi = (self.k8s or {}).get("ready", {}).get("ingest", 0) > 1
                    prev = self.ingest_live
                    if ingest_stats and not multi:
                        if prev and prev.get("started_ns") != ingest_stats.get("started_ns"):
                            self.ingest_closed += prev["accepted"]
                            if self.run:
                                self.run["exact"] = False
                            note = (f"ingest restarted (new process, pid {ingest_stats.get('pid')}): added the old "
                                    f"one's last scraped count {prev['accepted']}; anything after that scrape is unknown")
                        self.ingest_live = ingest_stats
                elif ingest_stats and alive(self.ingest) and self._ours(ingest_stats):
                    self.ingest_live = ingest_stats
                self.generic_stats = gen
                self.kafka = kafka
                if RUNTIME == "k8s":
                    n_ing = (self.k8s or {}).get("ready", {}).get("ingest", 0)
                    self.external = (f"{n_ing} ingest pods behind one Service: each /stats answer comes from a random "
                                     f"pod, so the lab can't add them up (per-pod counters: step 12, Prometheus)"
                                     if n_ing > 1 else None)
                else:
                    self.external = (None if alive(self.ingest) or not port_busy(INGEST_PORT)
                                     else f"port {INGEST_PORT} is in use by a process the lab didn't start")
                c, p = self.cur, self.prev
                if note:
                    self.logs.append((self.log_seq + 1, round(time.time() - self.t0, 1), "lab", note))
                    self.log_seq += 1
                self.samples.append({
                    "t": round(time.time() - self.t0, 1),
                    "sim_sent": p["sent"] + c["sent"],
                    "sim_acc": p["accepted"] + c["accepted"],
                    "sim_rej": p["rejected"] + c["rejected"],
                    "sim_failed": p["failed"] + c["failed"],
                    "lag": c["lag"] if alive(self.sim) else 0.0,
                    "queued": c["queued"] if alive(self.d2) else 0,
                    "ingest_accepted": self.ingest_total(),
                    "sim_up": alive(self.sim) or alive(self.d2),
                    "oha_up": alive(self.oha),
                    "gen": {k: {f: v for f, v in st.items() if isinstance(v, (int, float))}
                            for k, st in gen.items()},
                })

    def state(self, since, pipe_version):
        pipe = self.load_pipeline()
        with self.lock:
            run = dict(self.run) if self.run else None
            if run:
                run.update(sent=self.cur["sent"], sim_accepted=self.cur["accepted"],
                           failed=self.cur["failed"], rejected=self.cur["rejected"],
                           ingest_received=self.ingest_total() - run["ingest_base"])
                k = self.kafka_count()
                run["kafka_received"] = (k - run["kafka_base"]) if k is not None and run["kafka_base"] is not None else None
            return {
                "procs": {"ingest": alive(self.ingest) or (RUNTIME == "k8s" and bool((self.k8s or {}).get("ready", {}).get("ingest"))),
                          "sim": alive(self.sim), "d2": alive(self.d2),
                          "oha": alive(self.oha), **{k: alive(v) for k, v in self.generic.items()}},
                "sender": self.sender, "d2_queue": D2_QUEUE, "runtime": RUNTIME, "k8s": self.k8s, "node_ip": NODE_IP,
                "ingest": self.ingest_live, "external": self.external, "sim": dict(self.cur),
                "generic": self.generic_stats, "kafka": self.kafka,
                "run": run, "runs": list(self.runs), "oha_runs": list(self.oha_runs),
                "samples": list(self.samples),
                "logs": [l for l in self.logs if l[0] > since],
                "pipeline": pipe if str(pipe.get("version")) != pipe_version else None,
            }

    def shutdown(self):
        for p in (self.sim, self.d2, self.oha, self.ingest, *self.generic.values()):
            if alive(p):
                p.send_signal(signal.SIGINT if p is self.sim else signal.SIGTERM)


LAB = Lab()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):          # keep the terminal quiet
        pass

    def _json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path, _, query = self.path.partition("?")
        q = dict(kv.split("=", 1) for kv in query.split("&") if "=" in kv)
        if path in ("/", "/index.html"):
            body = (HERE / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif path == "/api/state":
            self._json(LAB.state(int(q.get("since", 0)), q.get("pv", "")))
        elif path == "/api/game":              # game master: levels + the active game (no spoilers)
            self._json(gamemaster.public())
        elif path == "/api/snippet":
            self._json(*snippet(parse_qs(query)))
        elif path == "/guide":                 # the project guide, a page of its own
            body = (HERE / "guide.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif path == "/api/guide":
            # list of guide pages: file name + its first "# " heading
            pages = []
            for f in sorted(GUIDE.glob("*.md")):
                first = next((l[2:].strip() for l in f.read_text().splitlines() if l.startswith("# ")), f.stem)
                pages.append({"file": f.name, "title": first})
            self._json(pages)
        elif path.startswith("/api/guide/"):
            name = path.rsplit("/", 1)[1]
            f = GUIDE / name
            if not re.fullmatch(r"[\w.-]+\.md", name) or not f.is_file():
                return self._json({"error": "not found"}, 404)
            body = f.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/markdown; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif path in STATIC:
            body = (HERE / path.lstrip("/")).read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", STATIC[path] + "; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif path == "/code":
            code, page = code_page(parse_qs(query))
            body = page.encode()
            self.send_response(code)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self._json({"error": "not found"}, 404)

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        try:
            args = json.loads(self.rfile.read(n) or b"{}")
        except json.JSONDecodeError:
            return self._json({"error": "request body is not JSON"}, 400)
        routes = {
            "/api/ingest/start": lambda: LAB.start_ingest(),
            "/api/ingest/term": lambda: LAB.stop_ingest(signal.SIGTERM),
            "/api/ingest/kill": lambda: LAB.stop_ingest(signal.SIGKILL),
            "/api/sim/start": lambda: LAB.start_sim(float(args.get("rate", 1000)), int(args.get("start", 0)),
                                                    int(args.get("limit") or 0),
                                                    "d2" if args.get("sender") == "d2" else "python",
                                                    max(1, int(args.get("workers", 8)))),
            "/api/sim/stop": lambda: LAB.stop_sim(),
            "/api/oha": lambda: LAB.start_oha(int(args.get("conc", 1)), int(args.get("seconds", 5))),
            "/api/k8s/scale": lambda: LAB.k8s_scale(str(args.get("workload", "")), int(args.get("replicas", -1))),
            "/api/k8s/delete": lambda: LAB.k8s_delete_pod(str(args.get("pod", ""))),
        }
        g = re.fullmatch(r"/api/game/(start|hint|check|solution|giveup)", self.path)
        if g:   # game master: these run kubectl and may take a minute (rollouts); answered when done
            fn = {"start": gamemaster.start, "hint": gamemaster.hint, "check": gamemaster.check,
                  "solution": gamemaster.solution, "giveup": gamemaster.give_up}[g[1]]
            try:
                return self._json(fn(str(args.get("id", ""))))
            except Exception as e:  # noqa: BLE001: show it in the page instead of dropping the request
                return self._json({"error": f"{type(e).__name__}: {e}"}, 500)
        m = re.fullmatch(r"/api/proc/([\w-]+)/(start|term|kill)", self.path)
        if m:
            err = LAB.generic_action(m[1], m[2])
        elif self.path in routes:
            err = routes[self.path]()
        else:
            return self._json({"error": "not found"}, 404)
        if err:
            LAB.log("lab", err)
        self._json({"error": err}, 400 if err else 200)


SNIPPET_FILES = {".py", ".go", ".yaml", ".yml", ".json", ".toml", ".md"}
GUIDE = ROOT / "docs" / "guide"          # the project guide, one markdown file per step
STATIC = {"/code-theme.css": "text/css", "/highlight.js": "text/javascript"}   # served from tools/lab/


def snippet(q):
    """Lines of a repo file for the hover-code popups: the first line containing `find`, then `n`
    lines. Read from disk on every request, so the lab always shows the code as it is now.
    Read-only, and only source files inside the repo."""
    rel, find = q.get("file", [""])[0], q.get("find", [""])[0]
    n = max(1, min(80, int(q.get("n", ["20"])[0])))
    p = (ROOT / rel).resolve()
    if ROOT not in p.parents or not p.is_file() or (p.suffix not in SNIPPET_FILES and p.name not in ("Dockerfile", "justfile", "Tiltfile")):
        return {"error": f"not allowed: {rel}"}, 403
    lines = p.read_text(errors="replace").splitlines()
    i = next((k for k, line in enumerate(lines) if find in line), None)
    if i is None:
        return {"error": f"{rel}: no line contains {find!r} (the code changed?)"}, 404
    return {"file": rel, "abs": str(p), "start": i + 1, "lines": lines[i:i + n]}, 200


def source_file(rel):
    """Resolve a repo-relative path for the full-file viewer; None if it isn't an allowed source file."""
    p = (ROOT / rel).resolve()
    ok = ROOT in p.parents and p.is_file() and (p.suffix in SNIPPET_FILES or p.name in ("Dockerfile", "justfile", "Tiltfile"))
    return p if ok else None


def code_page(q):
    """GET /code?file=trigger/trigger.py&from=57&to=75 : the whole file, line-numbered, the snippet
    range highlighted and scrolled into view. Same allow-list as /api/snippet."""
    rel = q.get("file", [""])[0]
    p = source_file(rel)
    if p is None:
        return 403, f"<p>not allowed: {html.escape(rel)}</p>"
    a, b = int(q.get("from", ["0"])[0] or 0), int(q.get("to", ["0"])[0] or 0)
    src = json.dumps({"file": rel, "text": p.read_text(errors="replace"), "from": a, "to": b}).replace("</", "<\\/")
    return 200, f"""<!doctype html><html><head><meta charset="utf-8"><title>{html.escape(rel)}</title><style>
:root {{ --bg:#fff; --fg:#161a2e; --dim:#a0a6bf; --hl:#fff4d6; --bd:#e4e7f2; }}
:root[data-theme=dark] {{ --bg:#0e1120; --fg:#e9ebf5; --dim:#5f6684; --hl:#3a3115; --bd:#272c44; }}
body {{ margin:0; background:var(--bg); color:var(--fg); font:13px/1.55 "JetBrains Mono", ui-monospace, monospace; }}
header {{ position:sticky; top:0; background:var(--bg); border-bottom:1px solid var(--bd); padding:10px 16px; font-family:Inter,sans-serif; z-index:1; }}
header a {{ color:inherit; margin-left:14px; font-size:12px; }}
table {{ border-collapse:collapse; width:100%; }} td {{ padding:0 10px; vertical-align:top; }}
td.n {{ width:1%; text-align:right; user-select:none; }} td.n a {{ color:var(--dim); text-decoration:none; }}
pre {{ margin:0; white-space:pre-wrap; }} tr.hl {{ background:var(--hl); }}
</style><link rel="stylesheet" href="/code-theme.css">
<script>try{{document.documentElement.dataset.theme=localStorage.getItem('lab-theme')||'light'}}catch(e){{}}</script>
<script defer src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/highlight.min.js"></script>
<script defer src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/languages/dockerfile.min.js"></script>
<script src="/highlight.js"></script>
</head><body>
<header><b>{html.escape(rel)}</b> <span style="color:var(--dim)">· lines {a}–{b} highlighted · read live from disk</span>
<a href="vscode://file{html.escape(str(p))}:{a or 1}">open in VS Code</a></header>
<table id="t"></table>
<script>
const SRC = {src};
// highlight.js loads with `defer`, so render once the page (and it) has loaded
window.addEventListener('DOMContentLoaded', () => {{
document.getElementById('t').innerHTML = hlLines(SRC.text, SRC.file).map((l, i) => {{ const k = i + 1;
  return `<tr id="L${{k}}"${{k >= SRC.from && k <= SRC.to ? ' class="hl"' : ''}}><td class="n"><a href="#L${{k}}">${{k}}</a></td><td><pre>${{l || ' '}}</pre></td></tr>`; }}).join('');
const r = document.getElementById(location.hash.slice(1) || 'L' + Math.max(1, SRC.from - 6)); if (r) r.scrollIntoView();
}});
</script></body></html>"""


def _raise_interrupt(signum, frame):
    raise KeyboardInterrupt


def main():
    # SIGTERM (and SIGINT, which a background shell may have ignored) both mean: stop
    # the lab AND every process it started, so no orphaned ingest keeps holding the port.
    signal.signal(signal.SIGTERM, _raise_interrupt)
    signal.signal(signal.SIGINT, _raise_interrupt)
    srv = ThreadingHTTPServer(("127.0.0.1", LAB_PORT), Handler)
    print(f"Tier-0 lab on http://localhost:{LAB_PORT}  (Ctrl-C stops it and everything it started)")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        LAB.shutdown()
        srv.server_close()


if __name__ == "__main__":
    sys.exit(main())
