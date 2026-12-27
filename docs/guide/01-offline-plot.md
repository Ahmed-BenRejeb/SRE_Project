# 01 · The offline plot: the physics and the reference answer

## Slowly, step by step

```mermaid
flowchart TD
    A[("ROOT file<br/>61.5M collisions")]:::file --> B["read 100 MB at a time<br/>(never all at once)"]:::sim
    B --> C{"exactly 2 muons?"}:::trg
    C -->|no| X["skip"]:::bad
    C -->|yes| D{"charges + and − ?"}:::trg
    D -->|no| X
    D -->|yes| E["mass = √((E₁+E₂)² − |p₁+p₂|²)"]:::trg
    E --> G["find its bar (bin)<br/>and add 1"]:::trg
    G --> H["log-log plot:<br/>peaks = particles"]:::ok
    classDef sim fill:#dbeafe,stroke:#257de0,stroke-width:2px,color:#0b2a55
    classDef ing fill:#ffe8d9,stroke:#f47230,stroke-width:2px,color:#5a2300
    classDef kaf fill:#d5f5ec,stroke:#00a383,stroke-width:2px,color:#00392c
    classDef trg fill:#dcf5dc,stroke:#008a17,stroke-width:2px,color:#063d0c
    classDef led fill:#f7ead0,stroke:#9a6400,stroke-width:2px,color:#3d2800
    classDef k8s fill:#e9e3ff,stroke:#6a4ce2,stroke-width:2px,color:#24135c
    classDef file fill:#e6e9f1,stroke:#5b6b8c,stroke-width:2px,color:#1d2433
    classDef bad fill:#fde2e2,stroke:#dc3c3d,stroke-width:2px,color:#5c0c0c
    classDef ok fill:#dcf5dc,stroke:#0a9a20,stroke-width:2px,color:#063d0c
```

1. **What is in the file?** One row per collision. For each, the list of muons the detector saw: how hard each moved sideways (`pt`), in which direction (`eta`, `phi`), and its charge (+1 or −1).
2. **Why muons in pairs?** Some short-lived particles (J/ψ, Υ, Z) decay into exactly one μ⁺ and one μ⁻. If we find such a pair, it may come from one of them.
3. **The invariant mass.** From the two muons' energies and momenta, one formula gives a single number: the mass of whatever produced them. It doesn't depend on how fast that thing was moving.
4. **The histogram.** We cut the mass axis (0.25–300 GeV) into 2,999 bars, logarithmic so small and big masses both get detail, and add 1 to the bar of each pair's mass.
5. **What we see.** Most pairs are random combinations, which make a smooth background. Where a real particle exists, many pairs pile up at the same mass: a **peak**. J/ψ at 3.1 GeV, Υ near 9.5, Z at 91.
6. **Why it matters for the pipeline.** This result (24,067,843 pairs) is the answer key. Every later step must reproduce it exactly.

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
