#!/usr/bin/env python3
"""Reproduce waits.csv from an extracted PR #952 Z3 A/B archive.

For every diagnostic run (`suite == "diag"`), computes wall and CPU mean and
nearest-rank p99 latencies for `lane_admission_wait`, `sequencer_wait`, and
their per-sample sum (`combined = lane_admission_wait + sequencer_wait` over
completed producer samples).
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
import sys
from pathlib import Path

FIELDNAMES = (
    "run_id",
    "selected",
    "dropped",
    "completed",
    "lane_wall_mean_ns",
    "lane_wall_p99_ns",
    "sequencer_wall_mean_ns",
    "sequencer_wall_p99_ns",
    "combined_wall_mean_ns",
    "combined_wall_p99_ns",
    "lane_cpu_mean_ns",
    "lane_cpu_p99_ns",
    "sequencer_cpu_mean_ns",
    "sequencer_cpu_p99_ns",
    "combined_cpu_mean_ns",
    "combined_cpu_p99_ns",
)


def summarize_run(row: dict[str, str], record: dict) -> dict[str, object]:
    attr = record["result"]["wal_pipeline"]["wal_cpu_attribution"]
    samples = [sample for sample in attr["producer_samples"] if sample["completed"]]
    if attr["sample_every"] != 256 or not samples:
        raise ValueError(f"{row['run_id']}: expected sample_every=256 and non-empty completed samples")

    out: dict[str, object] = {
        "run_id": row["run_id"],
        "selected": attr["selected_producer_samples"],
        "dropped": attr["dropped_producer_samples"],
        "completed": len(samples),
    }

    arm = row["arm"]
    for kind in ("wall", "cpu"):
        lane_key = f"lane_admission_wait_{kind}_ns"
        seq_key = f"sequencer_wait_{kind}_ns"
        if arm == "A":
            if any(lane_key in sample for sample in samples):
                raise ValueError(f"{row['run_id']}: unexpected {lane_key} in Arm A")
        elif any(lane_key not in sample for sample in samples):
            raise ValueError(f"{row['run_id']}: missing {lane_key} in Arm {arm}")

        for metric in ("lane", "sequencer", "combined"):
            if metric == "lane" and arm == "A":
                out[f"lane_{kind}_mean_ns"] = None
                out[f"lane_{kind}_p99_ns"] = None
                continue
            vals = sorted(
                (sample.get(lane_key, 0) if metric != "sequencer" else 0)
                + (sample[seq_key] if metric != "lane" else 0)
                for sample in samples
            )
            out[f"{metric}_{kind}_mean_ns"] = round(statistics.mean(vals), 2)
            out[f"{metric}_{kind}_p99_ns"] = vals[math.ceil(0.99 * len(vals)) - 1]
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "archive_root",
        type=Path,
        help="Path to extracted lane952 directory containing runs.csv and runs/",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional output CSV path (defaults to stdout)",
    )
    args = parser.parse_args()

    runs_csv = args.archive_root / "runs.csv"
    with runs_csv.open(newline="") as handle:
        rows = list(csv.DictReader(handle))

    waits = []
    for row in rows:
        if row["suite"] != "diag":
            continue
        result_path = args.archive_root / "runs" / row["run_id"] / "result.json"
        record = json.loads(result_path.read_text())
        waits.append(summarize_run(row, record))

    if args.output is None:
        writer = csv.DictWriter(sys.stdout, fieldnames=FIELDNAMES, lineterminator="\n")
        writer.writeheader()
        writer.writerows(waits)
    else:
        with args.output.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=FIELDNAMES, lineterminator="\n")
            writer.writeheader()
            writer.writerows(waits)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
