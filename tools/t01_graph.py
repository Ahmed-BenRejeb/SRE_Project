"""T01 graph: one beam-fill run, from Prometheus, as small multiples (one measure per panel, each on
its own y-axis; no dual axes). Reference lines: the latency SLO and the memory limit.

    cd trigger && uv run ../tools/t01_graph.py --start 2026-12-31T01:20 --end 2026-12-31T02:30 \
        --out ../docs/img/t01-fills.png [--prom http://<node-ip>:30900] [--ns tier0-load]
"""
import argparse
import datetime as dt
import json
import subprocess
import urllib.parse
import urllib.request

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402

INK, INK2, GRID, SERIES, REF = "#1d2433", "#5b6b8c", "#e6e9f1", "#2a6fdb", "#c2410c"


def node_ip() -> str:
    return subprocess.run(["kubectl", "--context", "k3d-dev", "get", "nodes", "-o",
                           "jsonpath={.items[0].status.addresses[?(@.type=='InternalIP')].address}"],
                          capture_output=True, text=True, check=True).stdout.strip()


def query(prom: str, q: str, start: float, end: float, step: int = 15):
    url = f"{prom}/api/v1/query_range?" + urllib.parse.urlencode(dict(query=q, start=start, end=end, step=step))
    res = json.load(urllib.request.urlopen(url, timeout=30))["data"]["result"]
    pts = {}
    for series in res:
        for t, v in series["values"]:
            if v != "NaN":
                pts[float(t)] = pts.get(float(t), 0.0) + float(v)
    ts = sorted(pts)
    xs, ys = [], []
    for i, t in enumerate(ts):   # no scrape for > 2 steps (e.g. ingest dead): break the line, don't bridge it
        if i and t - ts[i - 1] > 2 * step:
            xs.append(dt.datetime.fromtimestamp(ts[i - 1] + step)); ys.append(float("nan"))
        xs.append(dt.datetime.fromtimestamp(t)); ys.append(pts[t])
    return xs, ys


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--prom", default=None)
    ap.add_argument("--ns", default="tier0-load")
    ap.add_argument("--title", default="T01 · beam fills against tier0-load")
    a = ap.parse_args()
    prom = a.prom or f"http://{node_ip()}:30900"
    start, end = (dt.datetime.fromisoformat(x).timestamp() for x in (a.start, a.end))
    ns = a.ns
    panels = [
        ("accepted (202) per second", f'sum(rate(ingest_requests_total{{namespace="{ns}",code="202"}}[1m]))', 1, None, "events/s"),
        ("refused (503) per second (a dead ingest refuses connections instead: not counted here)", f'sum(rate(ingest_requests_total{{namespace="{ns}",code="503"}}[1m]))', 1, None, "requests/s"),
        ("p99 of accepted requests", f'histogram_quantile(0.99, sum by (le) (rate(ingest_request_duration_seconds_bucket{{namespace="{ns}",code="202"}}[1m])))', 1000, (50, "SLO 50 ms"), "ms"),
        ("trigger lag (messages behind)", f'sum(max by (redpanda_partition) (redpanda_kafka_max_offset{{redpanda_topic="raw-events-load"}})) - sum(trigger_next_offset{{namespace="{ns}"}})', 1, None, "messages"),
        ("ingest memory", f'sum(container_memory_working_set_bytes{{namespace="{ns}",container="ingest"}})', 1 / 2**20, (256, "limit 256 Mi"), "MiB"),
    ]
    fig, axes = plt.subplots(len(panels), 1, figsize=(11, 2.1 * len(panels)), sharex=True)
    for ax, (title, q, scale, ref, unit) in zip(axes, panels):
        x, y = query(prom, q, start, end)
        ax.plot(x, [v * scale for v in y], color=SERIES, linewidth=1.6)
        if ref:
            ax.axhline(ref[0], color=REF, linewidth=1, linestyle=(0, (4, 3)))
            ax.text(x[0] if x else 0, ref[0], f" {ref[1]}", color=REF, fontsize=8, va="bottom")
        ax.set_title(title, loc="left", fontsize=10, color=INK, fontweight="bold")
        ax.set_ylabel(unit, fontsize=8, color=INK2)
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_ylim(bottom=0)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        for side in ("left", "bottom"):
            ax.spines[side].set_color(GRID)
        ax.tick_params(colors=INK2, labelsize=8)
    axes[-1].xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    fig.suptitle(a.title, x=0.01, ha="left", fontsize=12, color=INK, fontweight="bold")
    fig.tight_layout()
    fig.savefig(a.out, dpi=130)
    print(f"wrote {a.out}")


if __name__ == "__main__":
    main()
