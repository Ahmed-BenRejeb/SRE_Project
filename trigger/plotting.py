"""Draw the dimuon spectrum. Shared by offline_plot.py (step 1) and trigger.py (step 8)."""

import os
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # no display needed, write a PNG
import matplotlib.pyplot as plt

from physics import BINS

PEAKS = {  # name: mass in GeV (PDG)
    "η": 0.548, "ρ/ω": 0.78, "φ": 1.019, "J/ψ": 3.097, "ψ'": 3.686, "Υ": 9.46, "Z": 91.19,
}


def save_plot(counts, title: str, out: Path) -> None:
    """Write the log-log spectrum to `out` atomically (tmp file + rename), so a reader such as
    the lab page never loads a half-written PNG."""
    fig, ax = plt.subplots(figsize=(11, 6))
    ax.stairs(counts, BINS, color="#1f4e79")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("Dimuon invariant mass  m(μ⁺μ⁻)  [GeV]")
    ax.set_ylabel("Events per bin")
    ax.set_title(title)
    top = max(int(counts.max()), 1)
    for name, m in PEAKS.items():
        ax.annotate(name, (m, top), ha="center", fontsize=11)
    ax.set_xlim(BINS[0], BINS[-1])
    ax.set_ylim(top=top * 3)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp.png")
    fig.savefig(tmp, dpi=130, bbox_inches="tight")
    plt.close(fig)
    os.replace(tmp, out)
