#!/usr/bin/env python3
"""Resume remaining 14 runs (Phases 2-4) after E_20s segment cap fix (4 GiB -> 1 GiB)."""

import csv
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path.home()))
import run_z3_inc_seal_ab_profile as R

res_dir = R.RESULTS_DIR
builds = json.loads((res_dir / "builds.json").read_text())
host = json.loads((res_dir / "host-metadata.json").read_text())
fio = json.loads((res_dir / "fio_summary.json").read_text())
ssd0_dev, ssd0_st = host["ssd0"]["dev"], host["ssd0"]["st_dev"]
ssd1_dev, ssd1_st = host["ssd1"]["dev"], host["ssd1"]["st_dev"]

plan = R.build_plan()
(res_dir / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

rows_out = list(csv.DictReader((res_dir / "runs.partial.csv").open()))
telemetry_out = list(csv.DictReader((res_dir / "thread_telemetry.partial.csv").open()))
done_ids = {r["run_id"] for r in rows_out}
perf_summaries: dict[str, dict] = {}

started = len(done_ids)
completed = len(done_ids)
export_complete = False
err_msg = None

try:
    for idx, row in enumerate(plan, 1):
        if row["run_id"] in done_ids:
            continue
        started += 1
        print(f"[RESUME {idx}/{len(plan)}] {row['run_id']} ({row['build_key']}, {row['inc_mode']})", flush=True)
        out_row, t_rows, p_sum = R.execute_run(
            row, builds[row["build_key"]], ssd0_dev, ssd1_dev, ssd0_st, ssd1_st
        )
        rows_out.append(out_row)
        telemetry_out.extend(t_rows)
        if p_sum is not None:
            perf_summaries[row["perf_tag"]] = p_sum
        completed += 1
        R.write_csv(res_dir / "runs.partial.csv", rows_out)
        R.write_csv(res_dir / "thread_telemetry.partial.csv", telemetry_out)

    R.write_csv(res_dir / "runs.csv", rows_out)
    R.write_csv(res_dir / "thread_telemetry.csv", telemetry_out)
    (res_dir / "perf_summary.json").write_text(json.dumps(perf_summaries, indent=2) + "\n")
    export_complete = True
    print("=== RESUME ALL RUNS COMPLETE ===", flush=True)
except BaseException as exc:
    err_msg = repr(exc)
    print(f"RESUME_ERR: {err_msg}", flush=True)
    raise
finally:
    ok = (
        bool(fio["gate"]["passed"])
        and completed == len(plan)
        and export_complete
        and err_msg is None
    )
    (res_dir / "summary.json").write_text(
        json.dumps(
            {
                "complete": ok,
                "export_complete": export_complete,
                "machine_type": host["machine_type"],
                "zone": host["zone"],
                "fio_gate_passed": bool(fio["gate"]["passed"]),
                "planned_runs": len(plan),
                "completed_runs": completed,
                "perf_tags": sorted(perf_summaries.keys()),
                "main_sha": host["main_sha"],
                "error": err_msg,
            },
            indent=2,
        )
        + "\n"
    )
    (res_dir / "remote-exit.json").write_text(
        json.dumps(
            {
                "failed": not ok,
                "runs_started": started,
                "runs_completed": completed,
                "export_complete": export_complete,
                "fio_gate_passed": bool(fio["gate"]["passed"]),
                "error": err_msg,
            },
            indent=2,
        )
        + "\n"
    )
