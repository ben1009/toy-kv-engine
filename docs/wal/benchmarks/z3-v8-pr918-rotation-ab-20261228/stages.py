#!/usr/bin/env python3
"""Recompute PR #918 Z3 rotation A/B summaries from archived CSV/JSON."""

from __future__ import annotations

import csv
import json
import statistics as st
from pathlib import Path

HERE = Path(__file__).resolve().parent

INTERVALS = [
    ("closed->open", "closed", "open"),
    ("closed->drained", "closed", "drained"),
    ("sync->synced", "sync", "synced"),
    ("boundary->done", "boundary", "boundary_done"),
    ("prepare->prepared", "prepare", "prepared"),
    ("join->joined", "join", "joined"),
    ("finish->finished", "finish", "finished"),
    ("finished->prepared", "finished", "prepared"),
    ("digest->digested", "digest", "digested"),
    ("prepared->manifest1", "prepared", "manifest1"),
    ("manifest1->done", "manifest1", "manifest1_done"),
    ("sidecar->done", "sidecar", "sidecar_done"),
    ("sidecar_done->manifest2", "sidecar_done", "manifest2"),
    ("digest2->digested2", "digest2", "digested2"),
    ("manifest2->done", "manifest2", "manifest2_done"),
    ("successor->installed", "successor", "installed"),
    ("create->created", "create", "created"),
    ("switch->switched", "switch", "switched"),
]


def main() -> None:
    rows = list(csv.DictReader((HERE / "runs.csv").open()))
    events = json.loads((HERE / "events.json").read_text())
    tails = {r["run_id"]: r for r in csv.DictReader((HERE / "tails.csv").open())}

    for cell in ("seg1g", "seg512m"):
        print(f"=== {cell} ===")
        for arm in ("a", "b"):
            rs = sorted(
                (r for r in rows if r["cell"] == cell and r["arm"] == arm),
                key=lambda r: int(r["rep"]),
            )
            def mean(key: str) -> float:
                return st.mean(float(r[key]) for r in rs)

            total_slow = sum(int(tails[r["run_id"]]["slow_gt50ms"]) for r in rs)
            total_n = sum(int(tails[r["run_id"]]["n"]) for r in rs)
            gates = [g for r in rs for g in events[r["run_id"]]["gates"]]
            incs = [ic for r in rs for ic in events[r["run_id"]]["incs"]]
            print(
                f"Arm {arm.upper()}: tps={mean('tps'):.1f} p99={mean('p99_ms'):.2f} "
                f"p999={mean('p999_ms'):.2f} p9999={mean('p9999_ms'):.2f} "
                f"max_mean={mean('max_ms'):.2f} max_worst={max(float(r['max_ms']) for r in rs):.2f} "
                f"slow={total_slow}/{total_n} rss={mean('peak_rss_mib'):.2f} "
                f"bw={mean('dev_bw_mib_s'):.2f} qd={mean('dev_avg_qd'):.3f} "
                f"cpu_us_op={mean('cpu_us_per_op'):.2f}"
            )
            print(
                f"  rotations={len(gates)} inc_hits={sum(1 for x in incs if x['inc'] == 1)} "
                f"fallbacks={sum(1 for x in incs if x['inc'] != 1)} "
                f"quota_pauses={sum(int(x['quota_pauses']) for x in incs)} "
                f"tail_mean_kb={st.mean(x['tail_bytes'] for x in incs)/1e3:.1f} "
                f"est_mem_max_mb={max(x['est_mem'] for x in incs)/1e6:.2f} "
                f"seal_bytes_mean_mb={st.mean(x['seal_bytes'] for x in incs)/1e6:.2f}"
            )
            for name, start, end in INTERVALS:
                vals = [(g[end] - g[start]) / 1e6 for g in gates if start in g and end in g]
                if vals:
                    print(
                        f"  {name:24s} mean={st.mean(vals):7.3f} "
                        f"min={min(vals):7.3f} max={max(vals):7.3f} (n={len(vals)})"
                    )

        ra = {int(r["rep"]): r for r in rows if r["cell"] == cell and r["arm"] == "a"}
        rb = {int(r["rep"]): r for r in rows if r["cell"] == cell and r["arm"] == "b"}
        print("Paired B vs A:")
        for key, lower_better in [
            ("tps", False),
            ("p999_ms", True),
            ("p9999_ms", True),
            ("max_ms", True),
            ("slow_gt50ms", True),
            ("peak_rss_mib", True),
            ("cpu_us_per_op", True),
        ]:
            ma = st.mean(float(ra[i][key]) for i in range(1, 5))
            mb = st.mean(float(rb[i][key]) for i in range(1, 5))
            pct = (mb - ma) / ma * 100.0
            wins = sum(
                1
                for i in range(1, 5)
                if (
                    float(rb[i][key]) < float(ra[i][key])
                    if lower_better
                    else float(rb[i][key]) > float(ra[i][key])
                )
            )
            print(f"  {key:14s} {ma:10.2f} -> {mb:10.2f} ({pct:+6.2f}%, {wins}/4)")


if __name__ == "__main__":
    main()
