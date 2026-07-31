"""Render fan-out latency curves from results/fanout.json."""
import json
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

with open("results/fanout.json") as f:
    rows = json.load(f)

n = [r["subscribers"] for r in rows]
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.2))

for key, label, style in [("p50_ms", "p50", "o-"), ("p90_ms", "p90", "s-"), ("p99_ms", "p99", "^-")]:
    ax1.plot(n, [r[key] for r in rows], style, label=label)
ax1.set_xlabel("subscribers (all watching one project)")
ax1.set_ylabel("commit-to-delivery latency (ms)")
ax1.set_title("Fan-out latency vs subscriber count")
ax1.set_yscale("log")
ax1.grid(True, which="both", alpha=0.3)
ax1.legend()

ax2.plot(n, [r["deliveries_per_sec"] for r in rows], "o-", color="tab:green")
ax2.set_xlabel("subscribers")
ax2.set_ylabel("deliveries / second")
ax2.set_title("Delivery throughput")
ax2.grid(True, alpha=0.3)

fig.suptitle("pgsieve: one write fanned out to N permission-scoped SSE subscribers", y=1.02)
fig.tight_layout()
fig.savefig("results/fanout.png", dpi=150, bbox_inches="tight")
print("wrote results/fanout.png")
