"""Plots the results of cmd/bench (needs matplotlib).

Usage: python3 cmd/bench/plot.py bench-results

Reads lookups.csv, static.csv and summary.md from the results directory and
writes PNG charts next to them.
"""
import csv
import os
import re
import sys
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")  # no display needed
import matplotlib.pyplot as plt

out = sys.argv[1] if len(sys.argv) > 1 else "bench-results"
IMPLS = ["chord", "kad-plain", "kad"]
LABELS = {"chord": "Chord", "kad-plain": "Chord+Kademlia, plain", "kad": "Chord+Kademlia, improved"}
COLORS = {"chord": "#1f77b4", "kad-plain": "#ff7f0e", "kad": "#2ca02c"}


def mean(v):
    return sum(v) / len(v) if v else float("nan")


def pct(v, p):
    v = sorted(v)
    return v[int(p / 100 * (len(v) - 1))] if v else float("nan")


rows = list(csv.DictReader(open(os.path.join(out, "lookups.csv"))))
stable = defaultdict(list)  # (impl, n) -> rows
for r in rows:
    if r["phase"] == "stable":
        stable[(r["impl"], int(r["n"]))].append(r)
sizes = sorted({n for _, n in stable})

# 1. Sequential steps and RPCs per lookup.
fig, axes = plt.subplots(1, 2, figsize=(11, 4))
for impl in IMPLS:
    ns = [n for n in sizes if (impl, n) in stable]
    axes[0].plot(ns, [mean([int(r["steps"]) for r in stable[(impl, n)]]) for n in ns], "o-", label=LABELS[impl], color=COLORS[impl])
    axes[1].plot(ns, [mean([int(r["rpcs"]) for r in stable[(impl, n)]]) for n in ns], "o-", label=LABELS[impl], color=COLORS[impl])
for ax, title in zip(axes, ["Sequential round trips per lookup (mean)", "RPCs per lookup (mean)"]):
    ax.set_xscale("log", base=2)
    ax.set_xticks(sizes, [str(n) for n in sizes])
    ax.set_xlabel("nodes N")
    ax.set_title(title)
    ax.grid(alpha=0.3)
axes[0].legend()
fig.tight_layout()
fig.savefig(os.path.join(out, "steps.png"), dpi=150)

# 2. Latency with the artificial per-RPC delay.
fig, ax = plt.subplots(figsize=(6, 4))
for impl in IMPLS:
    ns = [n for n in sizes if (impl, n) in stable]
    lat = [[float(r["latency_ms"]) for r in stable[(impl, n)]] for n in ns]
    ax.plot(ns, [mean(l) for l in lat], "o-", label=LABELS[impl] + " (mean)", color=COLORS[impl])
    ax.plot(ns, [pct(l, 95) for l in lat], "o--", label=LABELS[impl] + " (p95)", color=COLORS[impl], alpha=0.5)
ax.set_xscale("log", base=2)
ax.set_xticks(sizes, [str(n) for n in sizes])
ax.set_xlabel("nodes N")
ax.set_ylabel("lookup latency (ms)")
ax.set_title("Lookup latency, 20 ms per RPC")
ax.grid(alpha=0.3)
ax.legend(fontsize=7)
fig.tight_layout()
fig.savefig(os.path.join(out, "latency.png"), dpi=150)

# 3. Static analysis: ring positions between the XOR-closest node and the owner.
hist = defaultdict(dict)  # n -> gap -> count
for r in csv.DictReader(open(os.path.join(out, "static.csv"))):
    hist[int(r["n"])][int(r["gap"])] = int(r["count"])
fig, axes = plt.subplots(1, 2, figsize=(11, 4))
for n in [64, 1024, 100000]:
    if n in hist:
        total = sum(hist[n].values())
        gaps = sorted(hist[n])
        axes[0].bar([g + {64: -0.25, 1024: 0, 100000: 0.25}[n] for g in gaps], [hist[n][g] / total for g in gaps], width=0.25, label=f"N={n}")
axes[0].set_yscale("log")
axes[0].set_xlabel("|ring positions| from XOR-closest node to owner")
axes[0].set_ylabel("fraction of keys")
axes[0].set_title("Length of the plain linear phase")
axes[0].legend()
ns = sorted(hist)
axes[1].plot(ns, [sum(g * c for g, c in hist[n].items()) / sum(hist[n].values()) for n in ns], "o-", label="mean")
axes[1].plot(ns, [max(hist[n]) for n in ns], "s-", label="max (40,000 keys)")
axes[1].set_xscale("log")
axes[1].set_xlabel("nodes N")
axes[1].set_title("Linear phase length vs ring size")
axes[1].grid(alpha=0.3)
axes[1].legend()
fig.tight_layout()
fig.savefig(os.path.join(out, "linear_phase.png"), dpi=150)

# 4. Failures: correct answers right after killing nodes.
fail = defaultdict(list)  # (impl, n, frac, phase) -> rows
for r in rows:
    if r["phase"] != "stable":
        fail[(r["impl"], int(r["n"]), float(r["kill_frac"]), r["phase"])].append(r)
fracs = sorted({k[2] for k in fail})
if fracs:
    fig, axes = plt.subplots(1, len(fracs), figsize=(5.5 * len(fracs), 4), squeeze=False)
    for ax, frac in zip(axes[0], fracs):
        width = 0.27
        for i, impl in enumerate(IMPLS):
            vals = []
            for n in sizes:
                rs = fail.get((impl, n, frac, "after-kill"), [])
                vals.append(100 * mean([r["correct"] == "true" for r in rs]) if rs else 0)
            ax.bar([j + (i - 1) * width for j in range(len(sizes))], vals, width, label=LABELS[impl], color=COLORS[impl])
        ax.set_xticks(range(len(sizes)), [str(n) for n in sizes])
        ax.set_xlabel("nodes N")
        ax.set_ylim(0, 105)
        ax.set_ylabel("% lookups returning the live owner")
        ax.set_title(f"Right after killing {int(frac * 100)}% of the nodes")
        ax.grid(alpha=0.3, axis="y")
    axes[0][0].legend(fontsize=7, loc="lower left")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "failures.png"), dpi=150)

# 5. Maintenance traffic, from the summary table.
maint = {}
for line in open(os.path.join(out, "summary.md")):
    cells = [c.strip() for c in line.split("|")]
    if len(cells) > 15 and cells[1] in IMPLS and cells[2].isdigit():
        maint[(cells[1], int(cells[2]))] = (float(cells[-2]), float(cells[-3]))  # (RPC/node/s, table size)
if maint:
    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    for impl in IMPLS:
        ns = [n for n in sizes if (impl, n) in maint]
        axes[0].plot(ns, [maint[(impl, n)][0] for n in ns], "o-", label=LABELS[impl], color=COLORS[impl])
        axes[1].plot(ns, [maint[(impl, n)][1] for n in ns], "o-", label=LABELS[impl], color=COLORS[impl])
    for ax, title in zip(axes, ["Maintenance RPCs per node per second (idle ring)", "Distinct nodes in the routing table"]):
        ax.set_xscale("log", base=2)
        ax.set_xticks(sizes, [str(n) for n in sizes])
        ax.set_xlabel("nodes N")
        ax.set_title(title)
        ax.grid(alpha=0.3)
    axes[0].legend()
    fig.tight_layout()
    fig.savefig(os.path.join(out, "resources.png"), dpi=150)

print("charts written to", out)
