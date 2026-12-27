# 01 · The offline plot: the physics and the reference answer

## What we built
`trigger/offline_plot.py` reads the CMS file directly (no pipeline), keeps events with **exactly 2
muons of opposite charge**, computes their **invariant mass**, and draws a log-log histogram
(`docs/img/dimuon_offline.png`). Its numbers are the **ground truth** every later step must match.

## The physics in four lines
- A muon is a heavy cousin of the electron. The detector measures each one's transverse momentum
  `pt`, direction (`eta`, `phi`) and charge.
- When a particle decays into a μ⁺μ⁻ pair, the pair's **invariant mass**
  `m² = (E₁+E₂)² − |p₁+p₂|²` equals that particle's mass, whatever its speed.
- So a histogram of pair masses shows **peaks** at known particles: η, ρ/ω, φ, J/ψ (3.1 GeV), ψ′,
  Υ(1S, 2S, 3S) (~10 GeV), Z (91 GeV), on top of a smooth background.
- The hump around 25 GeV is a **trigger artifact**: the detector only recorded events above a
  momentum threshold, which shapes the low-mass region.

## Decisions
| decision | why |
|---|---|
| read in chunks (`tree.iterate`, 100 MB) | 61.5M events don't fit comfortably in RAM; constant memory |
| compute in float64 from float32 inputs | the shared `physics.py` does the exact same arithmetic live, so results are bit-identical |
| 2,999 log-spaced bins, 0.25–300 GeV | peaks span 3 orders of magnitude; log bins give each peak similar resolution |
| shared `physics.py` (`BINS`, `pair_mass`) | offline and live use **one** implementation: same inputs → same bin |

## Try it
```bash
cd trigger
uv run offline_plot.py --max-events 2000000     # ~2 s; writes docs/img/dimuon_offline.png
uv run offline_plot.py                          # all 61.5M events, ~32 s
```
Open `docs/img/dimuon_offline.png`. Find J/ψ (3.1), Υ (~9.5) and Z (91).

## Break it
| do this | expect | see it |
|---|---|---|
| in `physics.py`, change `select_dimuon` to keep **same-charge** pairs (`==` instead of `!=`), run with `--max-events 2000000` | peaks vanish, only a smooth background: real resonances decay to opposite charges | the PNG |
| change `BINS` to 300 linear bins | J/ψ squeezed into one bin, Z fine: the reason for log bins | the PNG |
Undo with `git checkout trigger/physics.py`.

## Measured
61,540,413 events → **24,067,843** opposite-charge pairs, 32 s for the whole file.

## Check
1. Why does the invariant mass not depend on how fast the decaying particle moved?
2. Why must offline and live share `physics.py` instead of each having its own copy of the formula?

## Files
`trigger/offline_plot.py` · `trigger/physics.py` · `trigger/plotting.py`
