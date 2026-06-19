# Day 17 Dashboard

This folder contains a static, rebuildable dashboard for the lab.

Run:

```bash
python dashboard/build_dashboard.py
```

Then open:

```text
dashboard/index.html
```

The dashboard is generated from the real lab modules, not hand-written numbers:

- Medallion counts from Bronze, quarantine, Silver, and Gold
- Agent trace summary, eval rows, and DPO preference pairs
- Point-in-time versus leaky feature comparison
- Knowledge graph edges and multi-hop answer
- Saved `verify.py` and `pytest` evidence from `submission/`
