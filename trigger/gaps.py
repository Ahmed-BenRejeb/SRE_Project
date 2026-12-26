"""Which event_ids are NOT in the trigger's histogram yet? Prints them as ranges: `start count`.

Reads the trigger's checkpoint and walks its "seen" bitmap (one yes/no per event_id) looking for
runs of "no". Used by `just replay-gaps` to resend only what's missing after an interrupted
replay (laptop asleep, failed requests). Resending is safe: anything already counted is skipped
by the trigger as a duplicate.

Usage:  uv run gaps.py CHECKPOINT [--total 61540413]
"""

import argparse

import numpy as np


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("checkpoint")
    ap.add_argument("--total", type=int, default=61_540_413, help="event_ids 0..total-1 should all be present")
    args = ap.parse_args()

    z = np.load(args.checkpoint)
    seen = np.unpackbits(z["seen"], count=int(z["n_ids"])).astype(bool)[: args.total]
    missing = ~seen
    # np.diff on the 0/1 array marks where a run of "missing" starts (+1) and ends (-1).
    edges = np.diff(np.concatenate([[0], missing.view(np.int8), [0]]))
    starts, ends = np.flatnonzero(edges == 1), np.flatnonzero(edges == -1)
    for a, b in zip(starts, ends):
        print(a, b - a)                       # one line per gap: first missing id, how many
    print(f"# {int(missing.sum()):,} of {args.total:,} event_ids missing, in {len(starts)} gaps",
          file=__import__("sys").stderr)


if __name__ == "__main__":
    main()
