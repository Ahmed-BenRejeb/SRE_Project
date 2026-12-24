"""Step 8 check: does the live histogram equal the offline one, bin for bin?

Reads the trigger's checkpoint (histogram + the bitmap of event_ids it contains), recomputes the
offline histogram from the ROOT file over *exactly those* event_ids, and diffs them twice:
  1. offline with the same constant muon mass as the trigger  -> must be identical (0 bins differ)
  2. offline with the file's own Muon_mass (your step 1 plot)   -> differs by a handful of events

Usage:  uv run compare.py [--checkpoint ../trigger/state/checkpoint.npz]
Stop the trigger first (or wait for its next checkpoint) so the file covers what you sent.
"""

import argparse
import time
from pathlib import Path

import awkward as ak
import numpy as np
import uproot

from physics import BINS, BRANCHES, MUON_MASS, invariant_mass, select_dimuon

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "Run2012BC_DoubleMuParked_Muons.root"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--checkpoint", type=Path, default=ROOT / "trigger" / "state" / "checkpoint.npz")
    args = ap.parse_args()

    z = np.load(args.checkpoint)
    live = z["counts"]
    seen = np.unpackbits(z["seen"], count=int(z["n_ids"])).astype(bool)
    ids = np.flatnonzero(seen)
    if len(ids) == 0:
        raise SystemExit("checkpoint contains no events")
    lo, hi = int(ids[0]), int(ids[-1]) + 1
    print(f"live: {len(ids):,} events (ids {lo:,}..{hi - 1:,}), {int(live.sum()):,} pairs in range")

    ref_const = np.zeros_like(live)
    ref_file = np.zeros_like(live)
    pairs = 0
    t0 = time.time()
    tree = uproot.open(DATA)["Events"]
    for chunk, report in tree.iterate(BRANCHES, entry_start=lo, entry_stop=hi, step_size="100 MB", report=True):
        chunk = chunk[seen[report.tree_entry_start:report.tree_entry_stop]]  # only ids the trigger saw
        dimu = select_dimuon(chunk)
        pairs += len(dimu)
        ref_file += np.histogram(invariant_mass(dimu), bins=BINS)[0]
        const = ak.with_field(dimu, ak.full_like(dimu.Muon_mass, MUON_MASS), "Muon_mass")
        ref_const += np.histogram(invariant_mass(const), bins=BINS)[0]
    print(f"offline over the same ids: {pairs:,} opposite-charge pairs  ({time.time() - t0:.0f}s)")

    for name, ref in [("offline, same muon mass", ref_const), ("offline, file Muon_mass (step 1)", ref_file)]:
        diff = live - ref
        nbins = int(np.count_nonzero(diff))
        print(f"vs {name:34s}: {nbins} of {len(diff)} bins differ, "
              f"{int(np.abs(diff).sum())} entries off, totals {int(live.sum()):,} vs {int(ref.sum()):,}")
    exact = not np.any(live - ref_const)
    print("MATCH: live == offline, bin for bin" if exact else "MISMATCH: see above")
    raise SystemExit(0 if exact else 1)



if __name__ == "__main__":
    main()
