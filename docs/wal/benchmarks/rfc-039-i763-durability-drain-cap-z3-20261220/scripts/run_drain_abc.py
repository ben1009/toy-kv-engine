#!/usr/bin/env python3
"""Run 45 formal Release + 9 diagnostic A/B/C runs for durability-ready DATA drain cap on Z3 1 SSD."""

from __future__ import annotations

import csv
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PINNED_SHA = "ec61dc6eb728f830473ddfb567a10e63dceecbf9"
REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"
MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "durability-drain-abc"
REPO_DIR = WORK_DIR / "toy-kv-engine"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

CONCURRENCIES = [128, 256, 512]
REP_ORDERS = [
    ["arm_a", "arm_b", "arm_c"],
    ["arm_b", "arm_c", "arm_a"],
    ["arm_c", "arm_a", "arm_b"],
    ["arm_a", "arm_c", "arm_b"],
    ["arm_b", "arm_a", "arm_c"],
]
ARM_DRAIN_CAP = {
    "arm_a": None,
    "arm_b": "0",
    "arm_c": "8",
}

COMMON_ENV = {
    "TOYKV_WAL_V8_DURABILITY_MODE": "native_async",
    "TOYKV_WAL_V8_BATCH_ADMISSION_MAX": "1",
    "TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER": "0",
    "TOYKV_WAL_V8_EXTENT_WINDOW_KIB": "1024",
    "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "16",
    "TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS": "8",
    "TOYKV_WAL_V8_EXTENT_LOOKAHEAD": "1",
}

DIAG_ENV = {
    "TOYKV_BENCH_V8_WORKER_CRITICAL_PATH": "1",
    "TOYKV_BENCH_V8_WORKER_DURABILITY_WINDOW": "1",
    "TOYKV_BENCH_V8_WORKER_MAX_INFLIGHT_FSYNCS": "1",
}


def run_cmd(cmd: list[str], *, cwd: Path | None = None, env: dict[str, str] | None = None, capture: bool = False, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        env=env,
        text=True,
        capture_output=capture,
        check=check,
    )


def detect_single_nvme() -> tuple[str, str]:
    mount_src = run_cmd(["findmnt", "-n", "-o", "SOURCE", str(MOUNT_POINT)], capture=True).stdout.strip()
    base = Path(mount_src).name
    if not re.match(r"^nvme\d+n\d+$", base):
        raise RuntimeError(f"Expected single NVMe device mounted at {MOUNT_POINT}, got {mount_src}")
    return mount_src, base


def verify_no_ext4lazyinit(dev: str, timeout_s: int = 120) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        before = read_diskstats(dev)
        time.sleep(2)
        after = read_diskstats(dev)
        if after["sectors_written"] == before["sectors_written"] and after["io_ms"] == before["io_ms"]:
            return
    raise RuntimeError(f"{dev} still has background write activity after {timeout_s}s")


def read_diskstats(dev: str) -> dict[str, int]:
    for line in Path("/proc/diskstats").read_text().splitlines():
        parts = line.split()
        if len(parts) >= 14 and parts[2] == dev:
            return {
                "reads_completed": int(parts[3]),
                "sectors_read": int(parts[5]),
                "writes_completed": int(parts[7]),
                "sectors_written": int(parts[9]),
                "io_ms": int(parts[12]),
            }
    raise RuntimeError(f"Device {dev} not found in /proc/diskstats")


def disk_delta(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    return {k: after[k] - before[k] for k in before}


def build_plan() -> list[dict]:
    plan = []
    idx = 1
    for rep_idx, order in enumerate(REP_ORDERS, start=1):
        for c in CONCURRENCIES:
            for arm in order:
                run_id = f"{idx:03d}-formal-c{c}-r{rep_idx}-{arm}"
                plan.append({
                    "run_id": run_id,
                    "suite": "formal",
                    "concurrency": c,
                    "rep": rep_idx,
                    "arm": arm,
                    "drain_cap": ARM_DRAIN_CAP[arm],
                })
                idx += 1
    for c in CONCURRENCIES:
        for arm in ["arm_a", "arm_b", "arm_c"]:
            run_id = f"{idx:03d}-diag-c{c}-r1-{arm}"
            plan.append({
                "run_id": run_id,
                "suite": "diagnostic",
                "concurrency": c,
                "rep": 1,
                "arm": arm,
                "drain_cap": ARM_DRAIN_CAP[arm],
            })
            idx += 1
    return plan


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise RuntimeError(f"No JSON object found in stdout:\n{text[:1000]}")
    return json.loads(text[start : end + 1])


def summarize_metrics(entry: dict, payload: dict, delta: dict[str, int], wall_s: float) -> dict:
    res = payload["result"]
    elapsed_ms = float(res.get("measure_elapsed_ms") or res.get("elapsed_ms") or 0.0)
    ops = int(res["ops"])
    tps = float(res["ops_per_sec"])
    lat = payload.get("latency") or res.get("latency_us") or {}

    def lat_us(ms_key: str, us_key: str) -> float | None:
        if isinstance(lat.get(ms_key), (int, float)):
            return round(float(lat[ms_key]) * 1000.0, 2)
        if isinstance(lat.get(us_key), (int, float)):
            return round(float(lat[us_key]), 2)
        return None

    row: dict = {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "concurrency": entry["concurrency"],
        "rep": entry["rep"],
        "arm": entry["arm"],
        "drain_cap": entry["drain_cap"] if entry["drain_cap"] is not None else "unset",
        "ops": ops,
        "tps": round(tps, 2),
        "elapsed_ms": round(elapsed_ms, 3),
        "p50_us": lat_us("p50_ms", "p50"),
        "p99_us": lat_us("p99_ms", "p99"),
        "p999_us": lat_us("p999_ms", "p999"),
        "max_us": lat_us("max_ms", "max"),
        "nvme_writes_completed": delta["writes_completed"],
        "nvme_written_mib": round(delta["sectors_written"] * 512 / (1024 * 1024), 3),
        "nvme_io_ms": delta["io_ms"],
        "wall_s": round(wall_s, 3),
        "nvme_process_mib_per_s": round((delta["sectors_written"] * 512 / (1024 * 1024)) / wall_s, 3) if wall_s > 0 else None,
        "cpu_us_per_put": None,
        "sync_count": None,
        "kv_per_group": None,
        "data_sqes": None,
        "writev_sqes": None,
        "writev_buffers_coalesced": None,
        "drain_cap_hits": None,
        "drain_cap_groups_drained": None,
        "drain_cap_groups_deferred": None,
        "prev_t7_to_t3_us": None,
        "t3_to_t4_us": None,
        "t4_to_t5_us": None,
        "t5_to_t6_us": None,
        "t6_to_t7_us": None,
        "fsync_enqueue_to_submit_us": None,
        "frontier_enqueue_to_submit_us": None,
    }
    cpu_user = res.get("process_cpu_user_ms")
    cpu_sys = res.get("process_cpu_system_ms")
    if isinstance(cpu_user, (int, float)) and isinstance(cpu_sys, (int, float)) and ops > 0:
        row["cpu_us_per_put"] = round((float(cpu_user) + float(cpu_sys)) * 1000.0 / ops, 3)
    else:
        cpu = res.get("cpu_time_ms") or res.get("process_cpu_ms")
        if isinstance(cpu, (int, float)) and ops > 0:
            row["cpu_us_per_put"] = round(float(cpu) * 1000.0 / ops, 3)

    p = res.get("wal_pipeline") or {}
    if p:
        sync_count = p.get("sync_count")
        row["sync_count"] = sync_count
        if isinstance(sync_count, int) and sync_count > 0:
            row["kv_per_group"] = round(ops / sync_count, 4)
        io_end = p.get("wal_io_end") or {}
        row["data_sqes"] = io_end.get("worker_data_sqes_submitted")
        row["writev_sqes"] = io_end.get("worker_data_writev_sqe_count")
        row["writev_buffers_coalesced"] = io_end.get("worker_data_writev_buffers_coalesced")
        row["drain_cap_hits"] = io_end.get("worker_durability_ready_drain_cap_hits")
        row["drain_cap_groups_drained"] = io_end.get("worker_durability_ready_data_groups_drained")
        row["drain_cap_groups_deferred"] = io_end.get("worker_durability_ready_data_groups_deferred")
        ct = p.get("durability_cycle_trace") or {}
        cycles = ct.get("cycle_count") or sync_count
        for k in ("prev_t7_to_t3", "t3_to_t4", "t4_to_t5", "t5_to_t6", "t6_to_t7"):
            v = ct.get(k)
            if isinstance(v, dict) and v.get("mean_ns") is not None:
                row[f"{k}_us"] = round(v["mean_ns"] / 1000.0, 3)
        wcp = p.get("worker_critical_path") or {}
        if isinstance(cycles, int) and cycles > 0:
            for k in ("fsync_enqueue_to_submit", "frontier_enqueue_to_submit"):
                v = wcp.get(k)
                if isinstance(v, dict) and v.get("total_ns") is not None:
                    row[f"{k}_us"] = round(v["total_ns"] / 1000.0 / cycles, 3)
    return row


def main() -> None:
    if RESULTS_DIR.exists() and any(RESULTS_DIR.iterdir()):
        raise RuntimeError(f"RESULTS_DIR must be empty/fresh before starting a run: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    mount_src, dev = detect_single_nvme()
    verify_no_ext4lazyinit(dev)

    if not (REPO_DIR / ".git").exists():
        run_cmd(["git", "clone", "--no-tags", REPO_URL, str(REPO_DIR)])
    run_cmd(["git", "fetch", "origin", PINNED_SHA], cwd=REPO_DIR)
    run_cmd(["git", "checkout", "--detach", PINNED_SHA], cwd=REPO_DIR)
    sha = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR, capture=True).stdout.strip()
    if sha != PINNED_SHA:
        raise RuntimeError(f"Expected commit {PINNED_SHA}, got {sha}")

    # Record host metadata
    host_meta = {
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "kernel": platform.release(),
        "mount_source": mount_src,
        "nvme_device": dev,
        "cpu_count": os.cpu_count(),
        "sha": sha,
    }
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    # Build formal and diagnostic binaries
    cargo_env = os.environ.copy()
    cargo_bin = str(Path.home() / ".cargo" / "bin")
    cargo_env["PATH"] = f"{cargo_bin}:{cargo_env.get('PATH', '')}"
    target_dir = WORK_DIR / "target"
    cargo_env["CARGO_TARGET_DIR"] = str(target_dir)

    print("Building write-perf-formal...", flush=True)
    t0 = time.time()
    run_cmd(["cargo", "build", "--locked", "--release", "--no-default-features", "--bin", "write-perf"], cwd=REPO_DIR, env=cargo_env)
    formal_bin = BIN_DIR / "write-perf-formal"
    shutil.copy2(target_dir / "release" / "write-perf", formal_bin)
    formal_build_s = round(time.time() - t0, 2)

    print("Building write-perf-diag...", flush=True)
    t1 = time.time()
    run_cmd(["cargo", "build", "--locked", "--release", "--features", "bench", "--bin", "write-perf"], cwd=REPO_DIR, env=cargo_env)
    diag_bin = BIN_DIR / "write-perf-diag"
    shutil.copy2(target_dir / "release" / "write-perf", diag_bin)
    diag_build_s = round(time.time() - t1, 2)

    builds = {
        "sha": sha,
        "formal_build_s": formal_build_s,
        "diag_build_s": diag_build_s,
    }
    (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

    rows: list[dict] = []
    runs_started = 0
    failed = False
    error_msg: str | None = None

    try:
        for entry in plan:
            run_id = entry["run_id"]
            is_diag = entry["suite"] == "diagnostic"
            c = entry["concurrency"]
            run_dir = RESULTS_DIR / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            binary = diag_bin if is_diag else formal_bin
            cmd = [
                "taskset", "-c", "0-15",
                str(binary),
                "--path", str(db_dir),
                "--bench", "wal_async_point",
                "--threads", str(c),
                "--tokio-threads", "8",
                "--pitr-format", "v8",
                "--wal", "--pitr",
                "--wal-io-mode", "parallel",
                "--compaction", "none",
                "--target-sst-size", "536870912",
                "--memtable-limit", "4",
                "--value-size", "1024",
                "--num", "128000",
                "--latency-sample-every", "10",
                "--output", "json",
            ]
            if is_diag:
                cmd.append("--wal-durability-cycle-trace")

            env = os.environ.copy()
            env.update(COMMON_ENV)
            env["TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS"] = str(c)
            if entry["drain_cap"] is not None:
                env["TOYKV_WAL_V8_DURABILITY_READY_DATA_DRAIN_CAP"] = entry["drain_cap"]
            else:
                env.pop("TOYKV_WAL_V8_DURABILITY_READY_DATA_DRAIN_CAP", None)
            if is_diag:
                env.update(DIAG_ENV)

            runs_started += 1
            before = read_diskstats(dev)
            started_at = datetime.now(timezone.utc).isoformat()
            t_start = time.time()
            proc = run_cmd(cmd, env=env, capture=True, check=False)
            wall_s = round(time.time() - t_start, 3)
            after = read_diskstats(dev)
            delta = disk_delta(before, after)

            (run_dir / "stderr.log").write_text(proc.stderr)
            if proc.returncode != 0:
                (run_dir / "stdout.log").write_text(proc.stdout)
                raise RuntimeError(f"Run {run_id} failed with exit {proc.returncode}: {proc.stderr[-500:]}")

            payload = extract_json_stdout(proc.stdout)
            (run_dir / "result.json").write_text(json.dumps(payload, indent=2) + "\n")
            meta = {
                "run_id": run_id,
                "suite": entry["suite"],
                "arm": entry["arm"],
                "drain_cap": entry["drain_cap"],
                "concurrency": c,
                "rep": entry["rep"],
                "sha": sha,
                "exit_code": proc.returncode,
                "started_at_utc": started_at,
                "wall_s": wall_s,
                "disk_delta": delta,
                "command": cmd,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            row = summarize_metrics(entry, payload, delta, wall_s)
            rows.append(row)
            print(f"[{runs_started}/{len(plan)}] {run_id}: tps={row['tps']:.1f} p99={row['p99_us']} p999={row['p999_us']} wall={wall_s}s", flush=True)

            if db_dir.exists():
                shutil.rmtree(db_dir)
    except Exception as exc:
        failed = True
        error_msg = str(exc)
        print(f"ERROR: {error_msg}", file=sys.stderr, flush=True)
    finally:
        if rows:
            with (RESULTS_DIR / "runs.csv").open("w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
                w.writeheader()
                w.writerows(rows)

        summary = {
            "complete": (not failed and len(rows) == len(plan)),
            "planned_runs": len(plan),
            "completed_runs": len(rows),
            "sha": sha,
            "formal_aggregates": {},
            "diagnostic_aggregates": {},
        }
        for suite_name, target_key in (("formal", "formal_aggregates"), ("diagnostic", "diagnostic_aggregates")):
            for c in CONCURRENCIES:
                for arm in ("arm_a", "arm_b", "arm_c"):
                    subset = [r for r in rows if r["suite"] == suite_name and r["concurrency"] == c and r["arm"] == arm]
                    if not subset:
                        continue
                    key = f"c{c}_{arm}"
                    agg = {
                        "n": len(subset),
                        "tps_mean": round(statistics.mean(r["tps"] for r in subset), 1),
                        "tps_median": round(statistics.median(r["tps"] for r in subset), 1),
                        "p99_mean_us": round(statistics.mean(r["p99_us"] for r in subset if r["p99_us"] is not None), 2) if any(r["p99_us"] is not None for r in subset) else None,
                        "p999_mean_us": round(statistics.mean(r["p999_us"] for r in subset if r["p999_us"] is not None), 2) if any(r["p999_us"] is not None for r in subset) else None,
                        "nvme_process_mib_per_s_mean": round(statistics.mean(r["nvme_process_mib_per_s"] for r in subset if r["nvme_process_mib_per_s"] is not None), 2) if any(r["nvme_process_mib_per_s"] is not None for r in subset) else None,
                    }
                    if suite_name == "diagnostic":
                        for field in (
                            "kv_per_group",
                            "data_sqes",
                            "writev_sqes",
                            "writev_buffers_coalesced",
                            "drain_cap_hits",
                            "drain_cap_groups_drained",
                            "drain_cap_groups_deferred",
                            "prev_t7_to_t3_us",
                            "t3_to_t4_us",
                            "t4_to_t5_us",
                            "t5_to_t6_us",
                            "t6_to_t7_us",
                            "fsync_enqueue_to_submit_us",
                            "frontier_enqueue_to_submit_us",
                        ):
                            vals = [r[field] for r in subset if r[field] is not None]
                            agg[field] = round(statistics.mean(vals), 3) if vals else None
                    summary[target_key][key] = agg

        (RESULTS_DIR / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        (RESULTS_DIR / "remote-exit.json").write_text(
            json.dumps({"failed": failed, "runs_started": runs_started, "error": error_msg}, indent=2) + "\n"
        )

    if failed:
        sys.exit(1)
    print("ALL 54 RUNS COMPLETED SUCCESSFULLY", flush=True)


def write_outputs(out_dir: Path, plan: list[dict], rows: list[dict], sha: str, failed: bool = False) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    if rows:
        with (out_dir / "runs.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)

    summary = {
        "complete": (not failed and len(rows) == len(plan)),
        "planned_runs": len(plan),
        "completed_runs": len(rows),
        "sha": sha,
        "formal_aggregates": {},
        "diagnostic_aggregates": {},
    }
    for suite_name, target_key in (("formal", "formal_aggregates"), ("diagnostic", "diagnostic_aggregates")):
        for c in CONCURRENCIES:
            base_rows = sorted(
                [r for r in rows if r["suite"] == suite_name and r["concurrency"] == c and r["arm"] == "arm_a"],
                key=lambda r: r["rep"],
            )
            base_tps = statistics.mean(r["tps"] for r in base_rows) if base_rows else None
            for arm in ("arm_a", "arm_b", "arm_c"):
                subset = sorted(
                    [r for r in rows if r["suite"] == suite_name and r["concurrency"] == c and r["arm"] == arm],
                    key=lambda r: r["rep"],
                )
                if not subset:
                    continue
                key = f"c{c}_{arm}"
                tps_mean = statistics.mean(r["tps"] for r in subset)
                agg: dict = {
                    "n": len(subset),
                    "tps_mean": round(tps_mean, 1),
                    "tps_median": round(statistics.median(r["tps"] for r in subset), 1),
                    "delta_vs_arm_a_pct": round((tps_mean - base_tps) / base_tps * 100.0, 2) if base_tps else None,
                    "wins_vs_arm_a": sum(1 for a, b in zip(base_rows, subset) if b["tps"] > a["tps"]) if (arm != "arm_a" and len(base_rows) == len(subset)) else None,
                    "cpu_us_per_put_mean": round(statistics.mean(r["cpu_us_per_put"] for r in subset if r["cpu_us_per_put"] is not None), 2) if any(r["cpu_us_per_put"] is not None for r in subset) else None,
                    "p50_mean_us": round(statistics.mean(r["p50_us"] for r in subset if r["p50_us"] is not None), 1) if any(r["p50_us"] is not None for r in subset) else None,
                    "p99_mean_us": round(statistics.mean(r["p99_us"] for r in subset if r["p99_us"] is not None), 1) if any(r["p99_us"] is not None for r in subset) else None,
                    "p999_mean_us": round(statistics.mean(r["p999_us"] for r in subset if r["p999_us"] is not None), 1) if any(r["p999_us"] is not None for r in subset) else None,
                    "nvme_process_mib_per_s_mean": round(statistics.mean(r["nvme_process_mib_per_s"] for r in subset if r["nvme_process_mib_per_s"] is not None), 1) if any(r["nvme_process_mib_per_s"] is not None for r in subset) else None,
                }
                if suite_name == "diagnostic":
                    for field in (
                        "kv_per_group",
                        "data_sqes",
                        "writev_sqes",
                        "writev_buffers_coalesced",
                        "drain_cap_hits",
                        "drain_cap_groups_drained",
                        "drain_cap_groups_deferred",
                        "prev_t7_to_t3_us",
                        "t3_to_t4_us",
                        "t4_to_t5_us",
                        "t5_to_t6_us",
                        "t6_to_t7_us",
                        "fsync_enqueue_to_submit_us",
                        "frontier_enqueue_to_submit_us",
                    ):
                        vals = [r[field] for r in subset if r[field] is not None]
                        agg[field] = round(statistics.mean(vals), 3) if vals else None
                summary[target_key][key] = agg

    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def recompute(results_dir: Path, out_dir: Path) -> None:
    plan = json.loads((results_dir / "plan.json").read_text())
    builds = json.loads((results_dir / "builds.json").read_text())
    remote_exit = json.loads((results_dir / "remote-exit.json").read_text())
    if builds.get("sha") != PINNED_SHA:
        raise RuntimeError(f"Expected builds.json sha={PINNED_SHA}, got {builds.get('sha')}")
    failed = bool(remote_exit.get("failed", True)) or (remote_exit.get("runs_started") != len(plan))
    rows = []
    for entry in plan:
        run_dir = results_dir / entry["run_id"]
        payload = json.loads((run_dir / "result.json").read_text())
        meta = json.loads((run_dir / "run-metadata.json").read_text())
        if meta.get("run_id") != entry["run_id"]:
            raise RuntimeError(f"run_id mismatch in {run_dir}: {meta.get('run_id')} != {entry['run_id']}")
        if meta.get("sha") != builds["sha"]:
            raise RuntimeError(f"sha mismatch in {run_dir}: {meta.get('sha')} != {builds['sha']}")
        if meta.get("arm") != entry["arm"]:
            raise RuntimeError(f"arm mismatch in {run_dir}: {meta.get('arm')} != {entry['arm']}")
        if meta.get("exit_code") != 0:
            raise RuntimeError(f"non-zero exit_code in {run_dir}: {meta.get('exit_code')}")
        ops = payload.get("result", {}).get("ops")
        if ops != 128000:
            raise RuntimeError(f"unexpected ops in {run_dir}: {ops} != 128000")
        wall_s = float(meta["wall_s"])
        rows.append(summarize_metrics(entry, payload, meta["disk_delta"], wall_s))
    write_outputs(out_dir, plan, rows, builds["sha"], failed=failed)
    print(f"Recomputed {len(rows)}/{len(plan)} runs (failed={failed}) into {out_dir}")


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--recompute":
        recompute(Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        main()
