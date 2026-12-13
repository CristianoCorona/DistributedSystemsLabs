"""Draws the chart of the benchmark: mean hops per lookup against N.

Usage: python3 cmd/bench/plot.py bench-results   (needs matplotlib)

Reads results.csv from the results directory and writes hops.png next to it.
"""
import csv
import sys

import matplotlib

matplotlib.use("Agg")  # no display needed
import matplotlib.pyplot as plt

out = sys.argv[1] if len(sys.argv) > 1 else "bench-results"
LABELS = {
    "chord": "Chord",
    "kad-plain": "Chord+Kademlia, naive",
    "kad": "Chord+Kademlia, with piggyback",
}

rows = list(csv.DictReader(open(f"{out}/results.csv")))
fig, ax = plt.subplots(figsize=(6, 4))
for impl, label in LABELS.items():
    points = [(int(r["n"]), float(r["hops_mean"])) for r in rows if r["impl"] == impl]
    if points:
        ax.plot(*zip(*points), marker="o", label=label)
ax.set_xscale("log", base=2)
ax.set_xlabel("nodes in the ring (N)")
ax.set_ylabel("mean hops per lookup")
ax.set_ylim(bottom=0)
ax.grid(alpha=0.3)
ax.legend()
fig.tight_layout()
fig.savefig(f"{out}/hops.png", dpi=150)
print(f"wrote {out}/hops.png")
