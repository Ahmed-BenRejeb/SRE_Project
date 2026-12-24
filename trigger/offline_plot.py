"""Step 1: offline dimuon mass spectrum from the CMS 2012 open data file.

Usage: uv run offline_plot.py [--max-events N]
"""

import argparse
import time
from pathlib import Path

import numpy as np
import uproot

from physics import BINS, BRANCHES, invariant_mass, select_dimuon
from plotting import save_plot

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "Run2012BC_DoubleMuParked_Muons.root"
OUT = ROOT / "docs" / "img" / "dimuon_offline.png"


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

    save_plot(counts, f"CMS Open Data 2012 · {seen:,} collisions · {selected:,} opposite-charge pairs", OUT)
    print(f"saved {OUT}  ({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
