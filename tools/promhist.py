"""Quantiles of a Prometheus histogram over ONE time window, straight from a /metrics endpoint.
No Prometheus needed: take a snapshot before, run the load, then diff (bucket deltas, linear
interpolation inside the bucket, like histogram_quantile()). Used for T00.5 freshness and T01.

    python3 tools/promhist.py snap URL METRIC > before.json
    ... run the load ...
    python3 tools/promhist.py diff before.json URL METRIC     → n, p50, p99 of that window
"""
import json
import re
import sys
import urllib.request


def buckets(url: str, metric: str) -> dict:
    txt = urllib.request.urlopen(url, timeout=10).read().decode()
    b = {}
    pat = r"^" + re.escape(metric) + r'_bucket\{(?:[a-z_]+="[^"]*",)*le="([^"]+)"(?:,[a-z_]+="[^"]*")*\} (\S+)$'
    for m in re.finditer(pat, txt, re.M):          # summed over other labels (e.g. code)
        le = float("inf") if m.group(1) == "+Inf" else float(m.group(1))
        b[le] = b.get(le, 0.0) + float(m.group(2))
    return dict(sorted(b.items()))


def quantile(d: dict, p: float) -> float:
    les = list(d)
    want, prev_le, prev_c = p * d[les[-1]], 0.0, 0.0
    for le in les:
        if d[le] >= want:
            if le == float("inf"):
                return prev_le                      # beyond the last bucket: report its edge
            return prev_le + (le - prev_le) * (want - prev_c) / max(d[le] - prev_c, 1e-9)
        prev_le, prev_c = le, d[le]
    return float("nan")


if __name__ == "__main__":
    if sys.argv[1] == "snap":
        print(json.dumps({str(k): v for k, v in buckets(sys.argv[2], sys.argv[3]).items()}))
    else:
        before = {float(k): v for k, v in json.load(open(sys.argv[2])).items()}
        now = buckets(sys.argv[3], sys.argv[4])
        d = {k: now[k] - before.get(k, 0.0) for k in now}
        n = d[float("inf")]
        print(f"n={int(n):,} p50={quantile(d, .5) * 1000:.1f} ms p99={quantile(d, .99) * 1000:.1f} ms" if n else "n=0")
