"""D3: the physics the whole project is judged by. If this is wrong, every MATCH is a match of wrong numbers."""
import numpy as np

from physics import BINS, MUON_MASS, pair_mass


def mass(pt1, eta1, phi1, pt2, eta2, phi2):
    m = np.float32(MUON_MASS)
    return float(pair_mass(([pt1], [eta1], [phi1], [m]), ([pt2], [eta2], [phi2], [m]))[0])


def test_back_to_back_pair_is_twice_the_momentum():
    # Two muons of 45.6 GeV flying apart at eta=0: m ≈ 2 × 45.6 = 91.2 GeV, the Z boson.
    assert abs(mass(45.6, 0, 0, 45.6, 0, np.pi) - 91.2) < 0.01


def test_matches_the_textbook_formula():
    # For massless-ish muons: m² ≈ 2 pt1 pt2 (cosh Δη − cos Δφ). Checks our cartesian route.
    pt1, eta1, phi1, pt2, eta2, phi2 = 20.0, 0.5, 0.3, 15.0, -1.2, 2.0
    approx = np.sqrt(2 * pt1 * pt2 * (np.cosh(eta1 - eta2) - np.cos(phi1 - phi2)))
    assert abs(mass(pt1, eta1, phi1, pt2, eta2, phi2) - approx) / approx < 1e-3


def test_mass_does_not_depend_on_the_order_of_the_muons():
    a, b = (20.0, 0.5, 0.3), (15.0, -1.2, 2.0)
    assert mass(*a, *b) == mass(*b, *a)


def test_bins_cover_the_peaks_we_expect_to_see():
    assert len(BINS) == 3000 and BINS[0] == np.float64(0.25) and abs(BINS[-1] - 300) < 1e-9
    for peak in (3.097, 9.46, 91.19):                       # J/psi, Upsilon, Z
        assert BINS[0] < peak < BINS[-1]
