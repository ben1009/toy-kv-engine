#!/usr/bin/env python3
"""Resume remaining 14 runs (Phases 2-4) after E_20s segment cap fix (4 GiB -> 1 GiB)."""

import csv
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path.home()))
import run_z3_inc_seal_ab_profile as R


def validate_perf_summary(summary: dict | None) -> bool:
    if not isinstance(summary, dict):
        return False
    groups = summary.get("groups")
    if not isinstance(groups, dict):
        return False
    for grp in ("inc_seal", "inc_aux"):
        entry = groups.get(grp)
        if not isinstance(entry, dict):
            return False
        if entry.get("samples_reported", 0) <= 0:
            return False
        if entry.get("pct_sum", 0.0) <= 0.0:
            return False
        if not entry.get("top_symbols"):
            return False
    return True


def reconcile_resume_state(
    plan: list[dict],
    raw_rows: list[dict],
    raw_telemetry: list[dict],
    res_dir: Path,
) -> tuple[list[dict], list[dict], set[str], dict[str, dict], bool]:
    required_groups = set(R.THREAD_GROUPS)
    plan_by_id = {row["run_id"]: row for row in plan}

    telem_by_run: dict[str, list[dict]] = {}
    for t_row in raw_telemetry:
        rid = t_row.get("run_id")
        if rid:
            telem_by_run.setdefault(rid, []).append(t_row)

    valid_rows: list[dict] = []
    valid_telemetry: list[dict] = []
    done_ids: set[str] = set()
    perf_summaries: dict[str, dict] = {}
    dropped = False

    for r in raw_rows:
        rid = r.get("run_id")
        if not rid or rid not in plan_by_id or rid in done_ids:
            dropped = True
            print(f"[RESUME] Dropping unexpected/duplicate run row: {rid!r}", flush=True)
            continue

        t_rows = telem_by_run.get(rid, [])
        groups_present = {t.get("group") for t in t_rows}
        if not required_groups.issubset(groups_present):
            dropped = True
            missing = sorted(required_groups - groups_present)
            print(
                f"[RESUME] Rerunning {rid}: missing telemetry groups {missing}",
                flush=True,
            )
            continue

        spec = plan_by_id[rid]
        if spec["profiled_perf"]:
            meta_path = res_dir / "runs" / rid / "run-metadata.json"
            if not meta_path.is_file():
                dropped = True
                print(
                    f"[RESUME] Rerunning profiled run {rid}: missing {meta_path.name}",
                    flush=True,
                )
                continue
            try:
                meta = json.loads(meta_path.read_text())
            except (OSError, json.JSONDecodeError) as exc:
                dropped = True
                print(
                    f"[RESUME] Rerunning profiled run {rid}: unreadable metadata ({exc})",
                    flush=True,
                )
                continue
            p_sum = meta.get("perf_summary")
            if not validate_perf_summary(p_sum):
                dropped = True
                print(
                    f"[RESUME] Rerunning profiled run {rid}: missing or invalid perf_summary",
                    flush=True,
                )
                continue
            perf_summaries[spec["perf_tag"]] = p_sum

        valid_rows.append(r)
        valid_telemetry.extend(t_rows)
        done_ids.add(rid)

    if len(valid_telemetry) != len(raw_telemetry):
        dropped = True

    return valid_rows, valid_telemetry, done_ids, perf_summaries, dropped


def verify_final_outputs(
    plan: list[dict],
    rows_out: list[dict],
    telemetry_out: list[dict],
    perf_summaries: dict[str, dict],
) -> None:
    plan_ids = {row["run_id"] for row in plan}
    row_ids = [r.get("run_id") for r in rows_out]
    if len(rows_out) != len(plan) or set(row_ids) != plan_ids or len(set(row_ids)) != len(plan):
        raise RuntimeError(
            f"Incomplete run rows before export: got {len(rows_out)} (unique {len(set(row_ids))}) "
            f"expected {len(plan)}"
        )

    required_groups = set(R.THREAD_GROUPS)
    groups_by_run: dict[str, set[str]] = {rid: set() for rid in plan_ids}
    for t in telemetry_out:
        rid = t.get("run_id")
        if rid in groups_by_run:
            groups_by_run[rid].add(t.get("group"))
    incomplete_telem = sorted(
        rid for rid, grps in groups_by_run.items() if not required_groups.issubset(grps)
    )
    if incomplete_telem:
        raise RuntimeError(
            f"Incomplete thread telemetry before export for runs: {incomplete_telem}"
        )
    if len(telemetry_out) != len(plan) * len(required_groups):
        raise RuntimeError(
            f"Unexpected telemetry row count: got {len(telemetry_out)} "
            f"expected {len(plan) * len(required_groups)}"
        )

    expected_perf_tags = {row["perf_tag"] for row in plan if row["profiled_perf"]}
    if set(perf_summaries.keys()) != expected_perf_tags:
        raise RuntimeError(
            f"Incomplete perf_summary tags: got {sorted(perf_summaries.keys())} "
            f"expected {sorted(expected_perf_tags)}"
        )
    for tag, p_sum in perf_summaries.items():
        if not validate_perf_summary(p_sum):
            raise RuntimeError(f"Invalid perf_summary for tag {tag}")


def main() -> None:
    res_dir = R.RESULTS_DIR
    builds = json.loads((res_dir / "builds.json").read_text())
    host = json.loads((res_dir / "host-metadata.json").read_text())
    fio = json.loads((res_dir / "fio_summary.json").read_text())
    ssd0_dev, ssd0_st = host["ssd0"]["dev"], host["ssd0"]["st_dev"]
    ssd1_dev, ssd1_st = host["ssd1"]["dev"], host["ssd1"]["st_dev"]

    plan = R.build_plan()
    (res_dir / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

    raw_rows = list(csv.DictReader((res_dir / "runs.partial.csv").open()))
    raw_telemetry = list(csv.DictReader((res_dir / "thread_telemetry.partial.csv").open()))
    rows_out, telemetry_out, done_ids, perf_summaries, dropped = reconcile_resume_state(
        plan, raw_rows, raw_telemetry, res_dir
    )
    if dropped:
        R.write_csv(res_dir / "runs.partial.csv", rows_out)
        R.write_csv(res_dir / "thread_telemetry.partial.csv", telemetry_out)

    started = len(done_ids)
    completed = len(done_ids)
    export_complete = False
    err_msg = None

    try:
        for idx, row in enumerate(plan, 1):
            if row["run_id"] in done_ids:
                continue
            started += 1
            print(
                f"[RESUME {idx}/{len(plan)}] {row['run_id']} ({row['build_key']}, {row['inc_mode']})",
                flush=True,
            )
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

        verify_final_outputs(plan, rows_out, telemetry_out, perf_summaries)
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


if __name__ == "__main__":
    main()
