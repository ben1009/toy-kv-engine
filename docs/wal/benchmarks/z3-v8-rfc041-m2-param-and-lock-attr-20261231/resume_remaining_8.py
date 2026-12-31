#!/usr/bin/env python3
"""Resume runs 21-28 on the same Z3 VM after SSH disconnect at run 21."""

import csv
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path.home()))
import run_z3_m2_param_and_lock_attr as R

res_dir = R.RESULTS_DIR
plan = json.loads((res_dir / "plan.json").read_text())
builds = json.loads((res_dir / "builds.json").read_text())
host = json.loads((res_dir / "host-metadata.json").read_text())
fio = json.loads((res_dir / "fio_summary.json").read_text())
ssd0_dev, ssd0_st = host["ssd0"]["dev"], host["ssd0"]["st_dev"]
ssd1_dev, ssd1_st = host["ssd1"]["dev"], host["ssd1"]["st_dev"]

rows_out = list(csv.DictReader((res_dir / "runs.partial.csv").open()))
done_ids = {r["run_id"] for r in rows_out}
events_out = []
holder_stats_out = []
lock_events_out = []
started = len(done_ids)
completed = len(done_ids)
export_complete = False
err_msg = None

try:
    for idx, row in enumerate(plan, 1):
        if row["run_id"] in done_ids:
            continue
        started += 1
        print(f"[RESUME {idx}/{len(plan)}] {row['run_id']} ({row['build_key']})", flush=True)
        out_row, ev_rows, h_rows, l_rows = R.execute_run(
            row, builds[row["build_key"]], ssd0_dev, ssd1_dev, ssd0_st, ssd1_st
        )
        rows_out.append(out_row)
        events_out.extend(ev_rows)
        holder_stats_out.extend(h_rows)
        lock_events_out.extend(l_rows)
        completed += 1
    R.write_csv(res_dir / "runs.csv", rows_out)
    R.write_csv(res_dir / "rotation_events.csv", events_out)
    R.write_csv(res_dir / "lock_holder_stats.csv", holder_stats_out)
    R.write_csv(res_dir / "lock_events.csv", lock_events_out)
    export_complete = True
    print("RESUME_DONE", flush=True)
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
                "rotation_events_total": len(events_out),
                "lock_holder_stats_total": len(holder_stats_out),
                "lock_events_total": len(lock_events_out),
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
