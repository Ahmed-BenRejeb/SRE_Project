"""Dimuon physics shared by the offline plot and the live trigger.

Pure functions: arrays in, arrays out. No I/O, so the offline script (step 1) and the
Kafka consumer (step 8) produce identical numbers from identical events.
"""

import awkward as ak
import numpy as np

# Branches we need from the CMS NanoAOD file.
BRANCHES = ["nMuon", "Muon_pt", "Muon_eta", "Muon_phi", "Muon_mass", "Muon_charge"]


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
    mu = [
        to_cartesian(
            events.Muon_pt[:, i].to_numpy().astype(np.float64),
            events.Muon_eta[:, i].to_numpy().astype(np.float64),
            events.Muon_phi[:, i].to_numpy().astype(np.float64),
            events.Muon_mass[:, i].to_numpy().astype(np.float64),
        )
        for i in (0, 1)
    ]
    e, px, py, pz = (mu[0][k] + mu[1][k] for k in range(4))
    m2 = e**2 - (px**2 + py**2 + pz**2)
    return np.sqrt(np.clip(m2, 0, None))
