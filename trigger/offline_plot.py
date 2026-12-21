"""Step 1: offline dimuon mass spectrum from the CMS 2012 open data file.

Usage: uv run offline_plot.py [--max-events N]
"""

import argparse
import time
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # no display needed, write a PNG
import matplotlib.pyplot as plt
import numpy as np
import uproot

from physics import BRANCHES, invariant_mass, select_dimuon

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "Run2012BC_DoubleMuParked_Muons.root"
OUT = ROOT / "docs" / "img" / "dimuon_offline.png"

# 0.25 GeV to 300 GeV, evenly spaced on a log axis.
BINS = np.logspace(np.log10(0.25), np.log10(300), 3000)

PEAKS = {  # name: mass in GeV (PDG)
    "η": 0.548, "ρ/ω": 0.78, "φ": 1.019, "J/ψ": 3.097, "ψ'": 3.686, "Υ": 9.46, "Z": 91.19,
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-events", type=int, default=None)
    ap.add_argument("--step", default="100 MB", help="chunk size read per iteration")
    args = ap.parse_args()

    counts = np.zeros(len(BINS) - 1, dtype=np.int64)
    seen = selected = 0
    t0 = time.time()

    # Stream the file in chunks; never hold all 61M events in RAM.
    tree = uproot.open(DATA)["Events"]
    for chunk in tree.iterate(BRANCHES, step_size=args.step, entry_stop=args.max_events):
        seen += len(chunk)
        dimu = select_dimuon(chunk)
        selected += len(dimu)
        counts += np.histogram(invariant_mass(dimu), bins=BINS)[0]
        print(f"\r{seen:>11,} events read, {selected:>11,} dimuon pairs, "
              f"{seen / (time.time() - t0):,.0f} ev/s", end="", flush=True)
    print()

    fig, ax = plt.subplots(figsize=(11, 6))
    ax.stairs(counts, BINS, color="#1f4e79")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("Dimuon invariant mass  m(μ⁺μ⁻)  [GeV]")
    ax.set_ylabel("Events per bin")
    ax.set_title(f"CMS Open Data 2012 · {seen:,} collisions · {selected:,} opposite-charge pairs")
    top = counts.max()
    for name, m in PEAKS.items():
        ax.annotate(name, (m, top), ha="center", fontsize=11)
    ax.set_xlim(BINS[0], BINS[-1])
    ax.set_ylim(top=top * 3)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT, dpi=130, bbox_inches="tight")
    print(f"saved {OUT}  ({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
