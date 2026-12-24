"""Dimuon physics shared by the offline plot and the live trigger.

Pure functions: arrays in, arrays out. No I/O, so the offline script (step 1) and the
Kafka consumer (step 8) produce identical numbers from identical events.
"""

import awkward as ak
import numpy as np

# Branches we need from the CMS NanoAOD file.
BRANCHES = ["nMuon", "Muon_pt", "Muon_eta", "Muon_phi", "Muon_mass", "Muon_charge"]

# Histogram binning shared by the offline plot and the live trigger: 0.25 to 300 GeV, evenly
# spaced on a log axis (3000 edges = 2999 bins). Both MUST use the same edges to compare bin by bin.
BINS = np.logspace(np.log10(0.25), np.log10(300), 3000)

# The event message carries no mass (every muon has the same one). PDG value, stored as float32
# like the file's own Muon_mass branch. The file's values wobble around this (NanoAOD stores
# mass with reduced precision); measured effect: 2 of 3,739,831 pairs land in a different bin.
MUON_MASS = np.float32(0.1056583755)


def select_dimuon(events: ak.Array) -> ak.Array:
    """Keep events with exactly two muons of opposite charge."""
    two = events.nMuon == 2
    events = events[two]
    opposite = events.Muon_charge[:, 0] != events.Muon_charge[:, 1]
    return events[opposite]


def to_cartesian(pt, eta, phi, mass):
    """Detector coordinates (pt, eta, phi, m) -> four-vector (E, px, py, pz)."""
    px = pt * np.cos(phi)
    py = pt * np.sin(phi)
    pz = pt * np.sinh(eta)
    e = np.sqrt(px**2 + py**2 + pz**2 + mass**2)
    return e, px, py, pz


def invariant_mass(events: ak.Array) -> np.ndarray:
    """Invariant mass (GeV) of the two muons in each selected event.

    m^2 = (E1 + E2)^2 - |p1 + p2|^2, which is the same in every reference frame.
    """
    return pair_mass(*[
        (events.Muon_pt[:, i].to_numpy(), events.Muon_eta[:, i].to_numpy(),
         events.Muon_phi[:, i].to_numpy(), events.Muon_mass[:, i].to_numpy())
        for i in (0, 1)
    ])


def pair_mass(mu1, mu2) -> np.ndarray:
    """Invariant mass of muon pairs. mu1, mu2 = (pt, eta, phi, mass) arrays, float32 as stored.

    Inputs are widened to float64 here, in one place, so the offline and live paths do
    bit-identical arithmetic: same inputs -> same mass -> same bin.
    """
    v1 = to_cartesian(*(np.asarray(a, dtype=np.float32).astype(np.float64) for a in mu1))
    v2 = to_cartesian(*(np.asarray(a, dtype=np.float32).astype(np.float64) for a in mu2))
    e, px, py, pz = (v1[k] + v2[k] for k in range(4))
    m2 = e**2 - (px**2 + py**2 + pz**2)
    return np.sqrt(np.clip(m2, 0, None))
