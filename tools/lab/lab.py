"""Tier-0 lab: start/stop/kill pipeline pieces from a browser and watch the numbers.

    python3 tools/lab/lab.py            # then open http://localhost:8800

Standard library only. It runs the real binaries (ingest, detector-sim, oha) as child
processes, scrapes ingest's GET /stats and the sim's stderr once per second, and serves
index.html plus a small JSON API. It is a teaching tool, not part of the pipeline.
"""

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
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
INGEST_DIR = ROOT / "ingest"
INGEST_BIN = INGEST_DIR / "bin" / "ingest"
SIM_DIR = ROOT / "detector-sim"
SIM_PY = SIM_DIR / ".venv" / "bin" / "python"
INGEST_PORT = int(os.environ.get("INGEST_PORT", "8090"))
LAB_PORT = int(os.environ.get("LAB_PORT", "8800"))
INGEST_URL = f"http://localhost:{INGEST_PORT}"

# A valid v1 event for load tests (oha sends the same body every time).
OHA_BODY = json.dumps({
    "v": 1, "dataset": "oha", "event_id": 1, "sent_at_ns": 1,
    "muons": [{"pt": 10.5, "eta": -0.4, "phi": -0.27, "charge": 1},
              {"pt": 16.3, "eta": 0.35, "phi": 2.54, "charge": -1}],
}, separators=(",", ":"))

SIM_LINE = re.compile(
    r"sent=([\d,]+) rate=[\d,]+/s max_lag=([\d.]+)ms"
    r" accepted=([\d,]+) rejected=([\d,]+) failed=([\d,]+)")
SIM_DONE = re.compile(
    r"done: sent=([\d,]+) .* accepted=([\d,]+) rejected=([\d,]+) failed=([\d,]+)")
INGEST_FINAL = re.compile(r"final: accepted=(\d+) rejected=(\d+)")


def num(s):
    return int(s.replace(",", ""))


class Lab:
    def __init__(self):
        self.lock = threading.Lock()
        self.t0 = time.time()
        self.logs = deque(maxlen=400)       # (seq, t, source, line)
        self.log_seq = 0
        self.samples = deque(maxlen=900)    # one per second: 15 minutes of history
        self.ingest = None                  # Popen
        self.sim = None                     # Popen
        self.oha = None                     # Popen
        self.ingest_live = None             # last /stats answer
        self.ingest_closed = 0              # accepted, summed over ingest processes that ended
        self.ingest_exact = True            # False once an ingest died without a final count
        self.sim_now = {"sent": 0, "accepted": 0, "rejected": 0, "failed": 0, "lag": 0.0}
        self.sim_total_prev = 0             # sent by finished sim runs (keeps the chart continuous)
        self.sim_acc_prev = self.sim_rej_prev = self.sim_failed_prev = 0
        self.run = None                     # the sim run in progress
        self.runs = deque(maxlen=20)        # finished sim runs, newest first
        self.oha_runs = deque(maxlen=30)
        self.external = None                # message if something else owns the ingest port
        threading.Thread(target=self._sampler, daemon=True).start()

    # ---------- helpers ----------
    def log(self, source, line):
        with self.lock:
            self.log_seq += 1
            self.logs.append((self.log_seq, round(time.time() - self.t0, 1), source, line.rstrip()))

    def _pump(self, proc, source, parse=None):
        for raw in proc.stderr:
            line = raw.decode(errors="replace")
            self.log(source, line)
            if parse:
                parse(line)

    @staticmethod
    def alive(p):
        return p is not None and p.poll() is None

    def ingest_total(self):
        live = self.ingest_live["accepted"] if self.ingest_live and self.alive(self.ingest) else 0
        return self.ingest_closed + live

    # ---------- ingest ----------
    def start_ingest(self):
        if self.alive(self.ingest):
            return "ingest is already running"
        if port_busy(INGEST_PORT):
            return (f"port {INGEST_PORT} is used by another process (your own `go run`?). "
                    f"Stop it first: lab-managed ingest needs the port.")
        self.log("lab", "building ingest (go build)")
        b = subprocess.run(["go", "build", "-o", str(INGEST_BIN), "."], cwd=INGEST_DIR,
                           capture_output=True, text=True)
        if b.returncode:
            self.log("lab", b.stderr)
            return "go build failed, see log"
        self.ingest_live = None
        self.ingest = subprocess.Popen([str(INGEST_BIN), "-addr", f":{INGEST_PORT}"],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        proc = self.ingest
        threading.Thread(target=self._pump, args=(proc, "ingest", self._ingest_line),
                         daemon=True).start()
        threading.Thread(target=self._watch_ingest, args=(proc,), daemon=True).start()
        return None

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
                self.ingest_exact = False
                if self.run:
                    self.run["exact"] = False
                note = (f"ingest died (code {code}) without a final count; using last scrape "
                        f"({last}). Anything it accepted after that scrape is unknown.")
            self.ingest_live = None
        self.log("lab", note)

    def stop_ingest(self, sig):
        if not self.alive(self.ingest):
            return "ingest is not running"
        self.log("lab", f"sending {sig.name} to ingest (pid {self.ingest.pid})")
        self.ingest.send_signal(sig)
        return None

    # ---------- sim ----------
    def start_sim(self, rate, start, limit):
        if self.alive(self.sim):
            return "sim is already running"
        if not SIM_PY.exists():
            return "detector-sim/.venv missing: run `uv sync` in detector-sim/"
        cmd = [str(SIM_PY), "sim.py", "--rate", str(rate), "--start", str(start),
               "--url", f"{INGEST_URL}/events"]
        if limit:
            cmd += ["--limit", str(limit)]
        with self.lock:
            self.sim_total_prev += self.sim_now["sent"]
            self.sim_acc_prev += self.sim_now["accepted"]
            self.sim_rej_prev += self.sim_now["rejected"]
            self.sim_failed_prev += self.sim_now["failed"]
            self.sim_now = {"sent": 0, "accepted": 0, "rejected": 0, "failed": 0, "lag": 0.0}
            self.run = {"rate": rate, "start": start, "limit": limit, "t_start": time.time(),
                        "ingest_base": self.ingest_total(), "exact": True, "oha_during": False}
        self.log("lab", "$ " + " ".join(cmd[1:]))
        self.sim = subprocess.Popen(cmd, cwd=SIM_DIR, stdout=subprocess.DEVNULL,
                                    stderr=subprocess.PIPE)
        threading.Thread(target=self._pump, args=(self.sim, "sim", self._sim_line),
                         daemon=True).start()
        threading.Thread(target=self._watch_sim, args=(self.sim,), daemon=True).start()
        return None

    def _sim_line(self, line):
        m = SIM_LINE.search(line)
        if m:
            with self.lock:
                self.sim_now = {"sent": num(m[1]), "lag": float(m[2]), "accepted": num(m[3]),
                                "rejected": num(m[4]), "failed": num(m[5])}
        m = SIM_DONE.search(line)
        if m:
            with self.lock:
                self.sim_now.update(sent=num(m[1]), accepted=num(m[2]), rejected=num(m[3]),
                                    failed=num(m[4]), lag=0.0)

    def _watch_sim(self, proc):
        proc.wait()
        time.sleep(1.5)                     # one more ingest scrape after the last request
        with self.lock:
            r, self.run = self.run, None
            if r is None:
                return
            r.update(t_end=time.time(), sent=self.sim_now["sent"],
                     sim_accepted=self.sim_now["accepted"], rejected=self.sim_now["rejected"],
                     failed=self.sim_now["failed"],
                     ingest_received=self.ingest_total() - r["ingest_base"])
            self.runs.appendleft(r)
        self.log("lab", f"sim run finished: sim says accepted={r['sim_accepted']}, "
                        f"ingest received {r['ingest_received']}")

    def stop_sim(self):
        if not self.alive(self.sim):
            return "sim is not running"
        self.sim.send_signal(signal.SIGINT)   # SIGINT: the sim prints its final summary
        return None

    # ---------- oha ----------
    def start_oha(self, conc, seconds):
        if self.alive(self.oha):
            return "a load test is already running"
        if not self.alive(self.ingest) and not port_busy(INGEST_PORT):
            return "nothing is listening on the ingest port"
        cmd = ["oha", "-z", f"{seconds}s", "-c", str(conc), "-m", "POST",
               "-H", "Content-Type: application/json", "-d", OHA_BODY,
               "--no-tui", "--output-format", "json", f"{INGEST_URL}/events"]
        with self.lock:
            if self.run:
                self.run["oha_during"] = True
        self.log("lab", f"$ oha -z {seconds}s -c {conc} -m POST <valid event> {INGEST_URL}/events")
        self.oha = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        threading.Thread(target=self._watch_oha, args=(self.oha, conc, seconds),
                         daemon=True).start()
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
             "codes": d.get("statusCodeDistribution", {}),
             "errors": d.get("errorDistribution", {})}
        r["little_rps"] = conc / (r["avg_ms"] / 1e3) if r["avg_ms"] else 0
        with self.lock:
            self.oha_runs.appendleft(r)
        self.log("oha", f"c={conc}: {r['rps']:,.0f} req/s, avg {r['avg_ms']:.3f} ms, "
                        f"p99 {r['p99_ms']:.3f} ms, status {r['codes']}")
        with self.lock:
            if self.run:
                self.run["oha_during"] = True

    # ---------- sampling ----------
    def _sampler(self):
        while True:
            time.sleep(1.0)
            stats = None
            if self.alive(self.ingest):
                try:
                    with urlopen(f"{INGEST_URL}/stats", timeout=0.5) as r:
                        stats = json.load(r)
                except (OSError, ValueError):
                    stats = None
            with self.lock:
                if stats:
                    self.ingest_live = stats
                self.external = (None if self.alive(self.ingest) or not port_busy(INGEST_PORT)
                                 else f"port {INGEST_PORT} is in use by a process the lab "
                                      f"didn't start")
                self.samples.append({
                    "t": round(time.time() - self.t0, 1),
                    "sim_sent": self.sim_total_prev + self.sim_now["sent"],
                    "sim_failed": self.sim_failed_prev + self.sim_now["failed"],
                    "sim_acc": self.sim_acc_prev + self.sim_now["accepted"],
                    "sim_rej": self.sim_rej_prev + self.sim_now["rejected"],
                    "sim_up": self.alive(self.sim),
                    "oha_up": self.alive(self.oha),
                    "lag": self.sim_now["lag"] if self.alive(self.sim) else 0.0,
                    "ingest_accepted": self.ingest_total(),
                    "ingest_up": self.alive(self.ingest),
                })

    def state(self, since):
        with self.lock:
            run = dict(self.run) if self.run else None
            if run:
                run.update(sent=self.sim_now["sent"], sim_accepted=self.sim_now["accepted"],
                           failed=self.sim_now["failed"], rejected=self.sim_now["rejected"],
                           ingest_received=self.ingest_total() - run["ingest_base"])
            return {
                "procs": {"ingest": self.alive(self.ingest), "sim": self.alive(self.sim),
                          "oha": self.alive(self.oha)},
                "ingest": self.ingest_live, "ingest_exact": self.ingest_exact,
                "external": self.external, "sim": self.sim_now,
                "run": run, "runs": list(self.runs), "oha_runs": list(self.oha_runs),
                "samples": list(self.samples),
                "logs": [l for l in self.logs if l[0] > since],
            }

    def shutdown(self):
        for p in (self.sim, self.oha, self.ingest):
            if self.alive(p):
                p.send_signal(signal.SIGINT if p is self.sim else signal.SIGTERM)


def port_busy(port):
    with socket.socket() as s:
        s.settimeout(0.2)
        return s.connect_ex(("127.0.0.1", port)) == 0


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
        if self.path == "/" or self.path.startswith("/index.html"):
            body = (HERE / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path.startswith("/api/state"):
            since = int(self.path.partition("since=")[2] or 0)
            self._json(LAB.state(since))
        elif self.path == "/img/offline":
            img = ROOT / "docs" / "img" / "dimuon_offline.png"
            body = img.read_bytes() if img.exists() else b""
            self.send_response(200 if body else 404)
            self.send_header("Content-Type", "image/png")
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
            "/api/sim/start": lambda: LAB.start_sim(float(args.get("rate", 1000)),
                                                    int(args.get("start", 0)),
                                                    int(args.get("limit") or 0)),
            "/api/sim/stop": lambda: LAB.stop_sim(),
            "/api/oha": lambda: LAB.start_oha(int(args.get("conc", 1)),
                                              int(args.get("seconds", 5))),
        }
        if self.path not in routes:
            return self._json({"error": "not found"}, 404)
        err = routes[self.path]()
        if err:
            LAB.log("lab", err)
        self._json({"error": err}, 400 if err else 200)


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
