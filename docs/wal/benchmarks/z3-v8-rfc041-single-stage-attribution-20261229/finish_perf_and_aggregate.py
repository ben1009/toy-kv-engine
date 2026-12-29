#!/usr/bin/env python3
"""Run the 2 frame-pointer perf runs (3s window) and merge with the 90 completed formal runs."""

import csv
import importlib.util
import json
import os
import shutil
import tempfile
from pathlib import Path

spec = importlib.util.spec_from_file_location("rsa", str(Path.home() / "run_stage_attr_z3.py"))
rsa = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rsa)

RESULTS_DIR = rsa.RESULTS_DIR
DB_ROOT = rsa.DB_ROOT
PERF_MEASUREMENT_SECS = 3
PERF_DELAY_S = 0.35
PERF_DURATION_S = 2.2


def main():
    effective_cpus = rsa.pin_cpus()
    _, nvme_dev = rsa.resolve_single_nvme()
    perf_prefix = rsa.probe_perf_prefix()
    builds = json.loads((RESULTS_DIR / "builds.json").read_text())
    plan = json.loads((RESULTS_DIR / "plan.json").read_text())
    head_sha = builds["release"]["sha"]

    rows = list(csv.DictReader((RESULTS_DIR / "runs.csv").open()))
    rows = [r for r in rows if r["suite"] == "formal"]
    assert len(rows) == 90, f"expected 90 formal rows, got {len(rows)}"

    float_fields = (
        "ops_per_sec", "p50_ms", "p95_ms", "p99_ms", "p999_ms", "max_ms",
        "process_cpu_us_per_op", "peak_rss_mib", "wal_io_worker_cpu_pct",
        "tokio_worker_cpu_sum_pct", "all_threads_cpu_sum_pct",
        "nvme_write_mib_s", "nvme_write_iops", "nvme_avg_qd",
        "nvme_write_await_ms", "nvme_flush_await_ms", "nvme_util_pct",
    )
    int_fields = ("writers", "round", "lanes", "w_per_lane", "w_total", "p_total", "v8_header_flags", "ops")
    str_empty_ok = ("process_cpu_us_per_op", "wal_io_worker_cpu_pct", "tokio_worker_cpu_sum_pct", "all_threads_cpu_sum_pct")
    for r in rows:
        for k in float_fields:
            if r.get(k) not in ("", None):
                r[k] = float(r[k])
            else:
                r[k] = "" if k in str_empty_ok else None
        for k in int_fields:
            if r.get(k) not in ("", None):
                r[k] = int(r[k])

    sample_buckets = {}
    for r in rows:
        if r["stage_probe"]:
            res_json = json.loads((RESULTS_DIR / "runs" / r["run_id"] / "result.json").read_text())
            probe = res_json["result"]["wal_pipeline"]["producer_stage_probe"]
            assert probe["stage"] == r["stage_probe"]
            assert probe["sample_every"] == rsa.PROBE_SAMPLE_EVERY
            assert probe["dropped_samples"] == 0
            assert probe["selected_samples"] > 0 and len(probe["samples_ns"]) > 0
            b = sample_buckets.setdefault(
                (r["arm"], r["stage_probe"]),
                {"operations_seen": 0, "selected_samples": 0, "dropped_samples": 0, "samples": []},
            )
            b["operations_seen"] += int(probe["operations_seen"])
            b["selected_samples"] += int(probe["selected_samples"])
            b["dropped_samples"] += int(probe["dropped_samples"])
            b["samples"].extend(probe["samples_ns"])

    cargo_env = dict(os.environ)
    cargo_bin = str(Path.home() / ".cargo" / "bin")
    if cargo_bin not in cargo_env.get("PATH", ""):
        cargo_env["PATH"] = f"{cargo_bin}:{cargo_env.get('PATH', '')}"
    base_env = {k: v for k, v in cargo_env.items() if not k.startswith("TOYKV_")}

    runs_completed = 90
    for entry in plan:
        if entry["suite"] != "perf":
            continue
        entry["measurement_secs"] = PERF_MEASUREMENT_SECS
        entry["perf_delay_s"] = PERF_DELAY_S
        entry["perf_duration_s"] = PERF_DURATION_S
        entry["note"] = (
            "Adjusted from 5s to 3s measurement window (0.35s delay, 2.2s perf record) "
            "because 5s exceeded M1 non-rotating 1 GiB/lane cap on Arm B."
        )

        run_id = entry["run_id"]
        run_dir = RESULTS_DIR / "runs" / run_id
        if run_dir.exists():
            shutil.rmtree(run_dir)
        run_dir.mkdir(parents=True, exist_ok=True)
        db_dir = DB_ROOT / run_id
        repo_pitr_dir = db_dir.with_suffix(".pitr-repository")
        for p in (db_dir, repo_pitr_dir):
            if p.exists():
                shutil.rmtree(p)
        db_dir.mkdir(parents=True, exist_ok=True)

        binfo = builds[entry["build"]]
        cmd = [
            binfo["path"],
            "--path", str(db_dir),
            "--no-cleanup",
            "--threads", str(entry["writers"]),
            "--value-size", str(entry["value_size"]),
            "--pitr", "--pitr-format", "v8",
            "--wal", "--wal-io-mode", "parallel",
            "--compaction", "none",
            "--memtable-limit", "8",
            "--pitr-max-segment-bytes", str(entry["segment_bytes"]),
            "--target-sst-size", str(entry["target_sst_size"]),
            "--latency-sample-every", str(rsa.LATENCY_SAMPLE_EVERY),
            "--output", "json",
            "--bench", "wal_async_point",
            "--tokio-threads", str(entry["tokio_threads"]),
            "--timed-steady",
            "--warmup-secs", str(entry["warmup_secs"]),
            "--measurement-secs", str(PERF_MEASUREMENT_SECS),
        ]

        perf_root = Path(tempfile.mkdtemp(prefix="stage-perf-", dir="/tmp"))
        os.sync()
        rsa.verify_device_idle(nvme_dev)
        ds_before = rsa.read_diskstats(nvme_dev)
        print(
            f"[{entry['index']}/92] Running {run_id} (measurement={PERF_MEASUREMENT_SECS}s, perf={PERF_DURATION_S}s)...",
            flush=True,
        )
        try:
            rc, peak_rss_kib, wall_s, t_stats, win_delta, win_dt_s, perf_rc = rsa.run_cmd_with_rusage(
                cmd,
                env={**base_env, **entry["toykv_env"]},
                dev=nvme_dev,
                stdout_path=run_dir / "stdout.json",
                stderr_path=run_dir / "stderr.log",
                sample_start_s=0.25,
                sample_end_s=1.85,
                perf_attach=(
                    perf_prefix,
                    perf_root / "perf.data",
                    run_dir / "perf.log",
                    PERF_DELAY_S,
                    PERF_DURATION_S,
                ),
            )
            ds_after = rsa.read_diskstats(nvme_dev)
            disk_delta = rsa.diff_diskstats(ds_before, ds_after)
            storage_win = rsa.compute_storage_metrics(win_delta, win_dt_s)
            for p in (db_dir, repo_pitr_dir):
                if p.exists():
                    shutil.rmtree(p, ignore_errors=True)
            if rc != 0:
                stderr_tail = (run_dir / "stderr.log").read_text(errors="replace")[-800:]
                raise RuntimeError(f"{run_id} failed rc={rc}: {stderr_tail}")
            pdata = perf_root / "perf.data"
            perf_data_bytes = pdata.stat().st_size if pdata.exists() else 0
            if perf_rc != 0 or perf_data_bytes == 0:
                raise RuntimeError(f"{run_id} perf failed rc={perf_rc} bytes={perf_data_bytes}")
            perf_report_rcs, perf_report_sizes = rsa.run_perf_reports(perf_prefix, pdata, run_dir)
        finally:
            if perf_root.exists():
                shutil.rmtree(perf_root, ignore_errors=True)

        result = rsa.extract_json_stdout((run_dir / "stdout.json").read_text())
        (run_dir / "result.json").write_text(json.dumps(result, indent=2) + "\n")
        params = result.get("params", {})
        res = result.get("result", {})
        lat = result.get("latency", {})
        for key, expected in (
            ("v8_data_backend", "worker"),
            ("v8_native_prep_permits", entry["p_total"]),
            ("v8_max_inflight_tickets", entry["w_per_lane"]),
            ("v8_header_flags", entry["expected_flags"]),
            ("pitr_wal_lane_count", entry["lanes"]),
            ("pitr_max_segment_bytes", entry["segment_bytes"]),
            ("pitr_max_unarchived_bytes", entry["expected_budget"]),
        ):
            if params.get(key) != expected:
                raise RuntimeError(f"{run_id}: {key}={params.get(key)!r} != {expected!r}")
        ops = res.get("ops") or 0
        cpu_ms = (res.get("process_cpu_user_ms") or 0.0) + (res.get("process_cpu_system_ms") or 0.0)
        cpu_us_per_op = (cpu_ms * 1000.0 / ops) if ops > 0 else None
        meta = {
            "run_id": run_id,
            "suite": "perf",
            "cell": entry["cell"],
            "writers": entry["writers"],
            "round": entry["round"],
            "arm": entry["arm"],
            "mode": entry["mode"],
            "build": entry["build"],
            "stage_probe": None,
            "sample_every": None,
            "lanes": entry["lanes"],
            "w_per_lane": entry["w_per_lane"],
            "w_total": entry["w_total"],
            "p_total": entry["p_total"],
            "expected_flags": entry["expected_flags"],
            "expected_budget": entry["expected_budget"],
            "measurement_secs": PERF_MEASUREMENT_SECS,
            "perf_delay_s": PERF_DELAY_S,
            "perf_duration_s": PERF_DURATION_S,
            "cmd": cmd,
            "binary_sha256": binfo["sha256"],
            "source_sha": binfo["sha"],
            "rc": rc,
            "wall_s": wall_s,
            "peak_rss_kib": peak_rss_kib,
            "effective_cpus": effective_cpus,
            "diskstats_before": ds_before,
            "diskstats_after": ds_after,
            "diskstats_delta": disk_delta,
            "diskstats_window_delta": win_delta,
            "storage_window_metrics": storage_win,
            "thread_stats": t_stats,
            "toykv_env": entry["toykv_env"],
            "perf_rc": perf_rc,
            "perf_data_bytes": perf_data_bytes,
            "perf_report_rcs": perf_report_rcs,
            "perf_report_sizes": perf_report_sizes,
        }
        (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")
        row = {
            "run_id": run_id,
            "suite": "perf",
            "cell": entry["cell"],
            "writers": entry["writers"],
            "round": entry["round"],
            "arm": entry["arm"],
            "mode": entry["mode"],
            "build": entry["build"],
            "stage_probe": "",
            "sample_every": "",
            "lanes": entry["lanes"],
            "w_per_lane": entry["w_per_lane"],
            "w_total": entry["w_total"],
            "p_total": entry["p_total"],
            "v8_header_flags": params.get("v8_header_flags"),
            "ops": ops,
            "ops_per_sec": round(res.get("ops_per_sec") or 0.0, 2),
            "p50_ms": lat.get("p50_ms"),
            "p95_ms": lat.get("p95_ms"),
            "p99_ms": lat.get("p99_ms"),
            "p999_ms": lat.get("p999_ms"),
            "max_ms": lat.get("max_ms"),
            "process_cpu_us_per_op": round(cpu_us_per_op, 3) if cpu_us_per_op is not None else "",
            "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
            "wal_io_worker_cpu_pct": t_stats.get("wal_io_worker_cpu_pct", ""),
            "wal_io_worker_count": t_stats.get("wal_io_worker_count", ""),
            "tokio_worker_cpu_sum_pct": t_stats.get("tokio_worker_cpu_sum_pct", ""),
            "all_threads_cpu_sum_pct": t_stats.get("all_threads_cpu_sum_pct", ""),
            "cpu_sample_incomplete": t_stats.get("cpu_sample_incomplete", True),
            "nvme_dev": nvme_dev,
            "nvme_write_mib_s": storage_win["write_mib_s"],
            "nvme_write_iops": storage_win["write_iops"],
            "nvme_avg_qd": storage_win["avg_qd"],
            "nvme_write_await_ms": storage_win["write_await_ms"],
            "nvme_flush_await_ms": storage_win["flush_await_ms"],
            "nvme_util_pct": storage_win["util_pct"],
            "probe_operations_seen": "",
            "probe_selected_samples": "",
            "probe_dropped_samples": "",
            "probe_recorded_samples": "",
            "probe_mean_ns": "",
            "probe_p50_ns": "",
            "perf_data_bytes": perf_data_bytes,
        }
        rows.append(row)
        runs_completed += 1
        print(
            f"  -> OK TPS={row['ops_per_sec']:,.1f} perf_bytes={perf_data_bytes} reports={perf_report_sizes}",
            flush=True,
        )

    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")
    rsa.write_runs_csv(rows)
    stage_summary = rsa.build_stage_summary(rows, sample_buckets)
    (RESULTS_DIR / "stage_summary.json").write_text(json.dumps(stage_summary, indent=2) + "\n")
    (RESULTS_DIR / "summary.json").write_text(json.dumps({
        "complete": True,
        "planned_runs": 92,
        "completed_runs": runs_completed,
        "head_sha": head_sha,
        "source_patch_sha256": None,
        "error": None,
    }, indent=2) + "\n")
    (RESULTS_DIR / "remote-exit.json").write_text(json.dumps({
        "failed": False,
        "runs_started": runs_completed,
        "runs_completed": runs_completed,
        "error": None,
    }, indent=2) + "\n")
    print("ALL_92_COMPLETE", flush=True)


if __name__ == "__main__":
    main()
