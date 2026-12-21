#!/usr/bin/env python3
"""Run 43-run (42 formal + 1 zero-env diagnostic) final production-default acceptance on Z3 1 SSD."""

from __future__ import annotations

import csv
import hashlib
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

PINNED_SHA = "a0cb5bf93adf262f5dceb848757e43c480e941c9"
REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"
MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "final-accept-w512-z3"
REPO_DIR = WORK_DIR / "toy-kv-engine"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

# Arm A: explicit W=32 rollback (all other defaults active).
# Arm B: TRUE zero-env production default (zero TOYKV_* env vars).
ARM_ENVS = {
    "arm_a": {"TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "32"},
    "arm_b": {},
}

ARM_LABELS = {
    "arm_a": "Rollback W=32 (NativeAsync, P=4, PointOnlyLookahead, writev=16, drain_cap=0)",
    "arm_b": "Zero-env production default (NativeAsync, W=512, P=4, PointOnlyLookahead, writev=16, drain_cap=0)",
}

ALT_2 = [
    ["arm_a", "arm_b"],
    ["arm_b", "arm_a"],
    ["arm_a", "arm_b"],
]

DIAG_BUDGET_CUTOFF_S = 35 * 60


def run_cmd(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    capture: bool = False,
    check: bool = True,
) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        env=env,
        text=True,
        capture_output=capture,
        check=check,
    )


def run_cmd_with_rusage(
    cmd: list[str],
    *,
    env: dict[str, str],
    stdout_path: Path,
    stderr_path: Path,
) -> tuple[int, int, float]:
    """Run cmd writing stdout/stderr to files and reap via os.wait4 to capture ru_maxrss (KiB)."""
    t0 = time.monotonic()
    with stdout_path.open("w") as out_f, stderr_path.open("w") as err_f:
        proc = subprocess.Popen(cmd, env=env, stdout=out_f, stderr=err_f)
        _, status, rusage = os.wait4(proc.pid, 0)
    wall_s = round(time.monotonic() - t0, 4)
    if os.WIFEXITED(status):
        returncode = os.WEXITSTATUS(status)
    elif os.WIFSIGNALED(status):
        returncode = -os.WTERMSIG(status)
    else:
        returncode = status
    proc.returncode = returncode
    return returncode, int(rusage.ru_maxrss), wall_s


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def ensure_binary(
    label: str, sha: str, feature_args: list[str], target_dir: Path, cargo_env: dict[str, str]
) -> tuple[Path, str, float]:
    bin_path = BIN_DIR / f"write-perf-{sha}-{label}"
    sidecar = Path(f"{bin_path}.sha256")
    if bin_path.is_file() and sidecar.is_file():
        expected = sidecar.read_text().strip().split()[0]
        actual = sha256_file(bin_path)
        if actual == expected:
            return bin_path, actual, 0.0
    print(f"Building write-perf-{label} at {sha[:8]}...", flush=True)
    t0 = time.time()
    run_cmd(
        ["cargo", "build", "--locked", "--release", *feature_args, "--bin", "write-perf"],
        cwd=REPO_DIR,
        env=cargo_env,
    )
    shutil.copy2(target_dir / "release" / "write-perf", bin_path)
    build_s = round(time.time() - t0, 2)
    digest = sha256_file(bin_path)
    sidecar.write_text(f"{digest}  {bin_path.name}\n")
    return bin_path, digest, build_s


def detect_single_nvme() -> tuple[str, str]:
    mount_src = run_cmd(
        ["findmnt", "-n", "-o", "SOURCE", str(MOUNT_POINT)], capture=True
    ).stdout.strip()
    base = Path(mount_src).name
    if not re.match(r"^nvme\d+n\d+$", base):
        raise RuntimeError(f"Expected single NVMe device mounted at {MOUNT_POINT}, got {mount_src}")
    return mount_src, base


def read_diskstats(dev: str) -> dict[str, int]:
    for line in Path("/proc/diskstats").read_text().splitlines():
        parts = line.split()
        if len(parts) >= 14 and parts[2] == dev:
            return {
                "writes_completed": int(parts[7]),
                "sectors_written": int(parts[9]),
                "write_ms": int(parts[10]),
                "io_ms": int(parts[12]),
            }
    raise RuntimeError(f"Device {dev} not found in /proc/diskstats")


def verify_device_idle(dev: str, wait_s: float = 2.0, timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        before = read_diskstats(dev)
        time.sleep(wait_s)
        after = read_diskstats(dev)
        if (
            after["sectors_written"] == before["sectors_written"]
            and after["writes_completed"] == before["writes_completed"]
            and after["io_ms"] == before["io_ms"]
        ):
            return
    raise RuntimeError(f"Device {dev} did not become idle within {timeout_s}s")


def diff_diskstats(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    return {k: after[k] - before[k] for k in before}


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise RuntimeError(f"No JSON object found in stdout:\n{text[:1000]}")
    return json.loads(text[start : end + 1])


def build_plan() -> list[dict]:
    plan: list[dict] = []
    idx = 1

    cells = [
        {
            "cell": "c1_point",
            "bench": "wal_async_point",
            "threads": 1,
            "num": 32000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 1,
        },
        {
            "cell": "c16_point",
            "bench": "wal_async_point",
            "threads": 16,
            "num": 64000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 1,
        },
        {
            "cell": "c128_point",
            "bench": "wal_async_point",
            "threads": 128,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
        },
        {
            "cell": "c512_point",
            "bench": "wal_async_point",
            "threads": 512,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
        },
        {
            "cell": "batch64",
            "bench": "wal_batch_concurrent",
            "threads": 16,
            "num": 640000,
            "batch_size": 64,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 1,
        },
        {
            "cell": "mixed",
            "bench": "wal_mixed_point_batch",
            "threads": 16,
            "num": 128000,
            "batch_size": 16,
            "mixed_batch_threads": 2,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
        },
        {
            "cell": "rotation_c256",
            "bench": "wal_async_point",
            "threads": 256,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 8388608,
            "memtable_limit": 2,
            "sample_every": 10,
        },
    ]

    # Suite 1: 42 Formal Release runs (3 interleaved reps x 7 cells x 2 arms).
    for rep_idx, order in enumerate(ALT_2, start=1):
        for c in cells:
            for arm in order:
                plan.append({
                    "run_id": f"{idx:03d}-formal-{c['cell']}-r{rep_idx}-{arm}",
                    "suite": "formal",
                    "cell": c["cell"],
                    "bench": c["bench"],
                    "threads": c["threads"],
                    "num": c["num"],
                    "batch_size": c["batch_size"],
                    "mixed_batch_threads": c["mixed_batch_threads"],
                    "target_sst_size": c["target_sst_size"],
                    "memtable_limit": c["memtable_limit"],
                    "sample_every": c["sample_every"],
                    "rep": rep_idx,
                    "arm": arm,
                    "diagnostic": False,
                })
                idx += 1

    # Suite 2: 1 Diagnostic config-verification run (arm_b true zero-env at C=128).
    plan.append({
        "run_id": f"{idx:03d}-diag-c128_point-r1-arm_b",
        "suite": "diagnostic",
        "cell": "c128_point",
        "bench": "wal_async_point",
        "threads": 128,
        "num": 128000,
        "batch_size": None,
        "mixed_batch_threads": None,
        "target_sst_size": 536870912,
        "memtable_limit": 4,
        "sample_every": 10,
        "rep": 1,
        "arm": "arm_b",
        "diagnostic": True,
    })

    return plan


def summarize_metrics(
    entry: dict, payload: dict, disk_delta: dict[str, int], wall_s: float, peak_rss_kib: int
) -> dict:
    res = payload["result"]
    lat = payload.get("latency") or res.get("latency_us") or {}
    ops = int(res["ops"])
    elapsed_ms = float(res.get("measure_elapsed_ms") or res.get("elapsed_ms") or 0.0)
    tps = float(res["ops_per_sec"])

    cpu_user = res.get("process_cpu_user_ms")
    cpu_sys = res.get("process_cpu_system_ms")
    cpu_us_per_put = (
        ((float(cpu_user) + float(cpu_sys)) * 1000.0) / ops
        if isinstance(cpu_user, (int, float)) and isinstance(cpu_sys, (int, float)) and ops > 0
        else None
    )

    bytes_written = int(disk_delta["sectors_written"]) * 512
    nvme_process_mib_per_s = (bytes_written / (1024 * 1024)) / wall_s if wall_s > 0 else None
    bytes_per_op = bytes_written / ops if ops > 0 else None

    def lat_us(ms_key: str, us_key: str) -> float | None:
        if isinstance(lat.get(ms_key), (int, float)):
            return round(float(lat[ms_key]) * 1000.0, 2)
        if isinstance(lat.get(us_key), (int, float)):
            return round(float(lat[us_key]), 2)
        return None

    row: dict = {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "cell": entry["cell"],
        "bench": entry["bench"],
        "threads": entry["threads"],
        "rep": entry["rep"],
        "arm": entry["arm"],
        "ops": ops,
        "tps": round(tps, 2),
        "measure_elapsed_ms": round(elapsed_ms, 2),
        "wall_s": round(wall_s, 3),
        "peak_rss_kib": peak_rss_kib,
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "cpu_us_per_put": round(cpu_us_per_put, 3) if cpu_us_per_put is not None else None,
        "p50_us": lat_us("p50_ms", "p50"),
        "p99_us": lat_us("p99_ms", "p99"),
        "p999_us": lat_us("p999_ms", "p999"),
        "max_us": lat_us("max_ms", "max"),
        "bytes_written": bytes_written,
        "nvme_process_mib_per_s": (
            round(nvme_process_mib_per_s, 2) if nvme_process_mib_per_s is not None else None
        ),
        "bytes_per_op": round(bytes_per_op, 1) if bytes_per_op is not None else None,
        "max_inflight_tickets": None,
        "worker_data_writev_max_iovecs": None,
        "worker_data_writev_sqe_count": None,
        "worker_durability_ready_drain_cap_hits": None,
        "worker_fsync_mode": None,
        "worker_fsync_sqe_count": None,
    }

    p = res.get("wal_pipeline") or {}
    end = p.get("wal_io_end") or {}
    if end:
        for k in (
            "max_inflight_tickets",
            "worker_data_writev_max_iovecs",
            "worker_data_writev_sqe_count",
            "worker_durability_ready_drain_cap_hits",
            "worker_fsync_mode",
            "worker_fsync_sqe_count",
        ):
            if k in end:
                row[k] = end[k]
    return row


def write_outputs(
    out_dir: Path,
    plan: list[dict],
    rows: list[dict],
    sha: str,
    *,
    failed: bool,
    diagnostics_skipped_for_budget: bool = False,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    if rows:
        with (out_dir / "runs.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
    else:
        (out_dir / "runs.csv").unlink(missing_ok=True)

    summary: dict = {
        "complete": (not failed and len(rows) == len(plan)),
        "planned_runs": len(plan),
        "completed_runs": len(rows),
        "diagnostics_skipped_for_budget": diagnostics_skipped_for_budget,
        "sha": sha,
        "arm_labels": ARM_LABELS,
        "formal_aggregates": {},
        "diagnostic_config_check": {},
    }

    cell_order = [
        "c1_point",
        "c16_point",
        "c128_point",
        "c512_point",
        "batch64",
        "mixed",
        "rotation_c256",
    ]
    for cell in cell_order:
        cell_out: dict = {}
        for arm in ("arm_a", "arm_b"):
            subset = [
                r for r in rows if r["suite"] == "formal" and r["cell"] == cell and r["arm"] == arm
            ]
            if not subset:
                continue
            tps_vals = [r["tps"] for r in subset]
            p50_vals = [r["p50_us"] for r in subset if r["p50_us"] is not None]
            p99_vals = [r["p99_us"] for r in subset if r["p99_us"] is not None]
            p999_vals = [r["p999_us"] for r in subset if r["p999_us"] is not None]
            cpu_vals = [r["cpu_us_per_put"] for r in subset if r["cpu_us_per_put"] is not None]
            mib_vals = [
                r["nvme_process_mib_per_s"]
                for r in subset
                if r["nvme_process_mib_per_s"] is not None
            ]
            bpo_vals = [r["bytes_per_op"] for r in subset if r["bytes_per_op"] is not None]
            rss_vals = [r["peak_rss_mib"] for r in subset]
            cell_out[arm] = {
                "n": len(subset),
                "tps_mean": round(statistics.mean(tps_vals), 2),
                "tps_median": round(statistics.median(tps_vals), 2),
                "peak_rss_mib_mean": round(statistics.mean(rss_vals), 2),
                "peak_rss_mib_max": round(max(rss_vals), 2),
                "cpu_us_per_put_mean": round(statistics.mean(cpu_vals), 3) if cpu_vals else None,
                "p50_us_mean": round(statistics.mean(p50_vals), 2) if p50_vals else None,
                "p99_us_mean": round(statistics.mean(p99_vals), 2) if p99_vals else None,
                "p999_us_mean": round(statistics.mean(p999_vals), 2) if p999_vals else None,
                "p999_us_median": round(statistics.median(p999_vals), 2) if p999_vals else None,
                "p999_us_max": round(max(p999_vals), 2) if p999_vals else None,
                "nvme_process_mib_per_s_mean": (
                    round(statistics.mean(mib_vals), 2) if mib_vals else None
                ),
                "bytes_per_op_mean": round(statistics.mean(bpo_vals), 1) if bpo_vals else None,
            }
        if "arm_a" in cell_out and "arm_b" in cell_out and cell_out["arm_a"]["tps_mean"] > 0:
            cell_out["b_vs_a_pct"] = round(
                ((cell_out["arm_b"]["tps_mean"] / cell_out["arm_a"]["tps_mean"]) - 1.0) * 100.0, 2
            )
            cell_out["rss_b_minus_a_mib"] = round(
                cell_out["arm_b"]["peak_rss_mib_mean"] - cell_out["arm_a"]["peak_rss_mib_mean"], 2
            )
        if cell_out:
            summary["formal_aggregates"][cell] = cell_out

    for r in rows:
        if r["suite"] == "diagnostic":
            summary["diagnostic_config_check"] = {
                "run_id": r["run_id"],
                "tps": r["tps"],
                "max_inflight_tickets": r["max_inflight_tickets"],
                "worker_data_writev_max_iovecs": r["worker_data_writev_max_iovecs"],
                "worker_data_writev_sqe_count": r["worker_data_writev_sqe_count"],
                "worker_durability_ready_drain_cap_hits": r[
                    "worker_durability_ready_drain_cap_hits"
                ],
                "worker_fsync_mode": r["worker_fsync_mode"],
                "worker_fsync_sqe_count": r["worker_fsync_sqe_count"],
            }

    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def run_suite() -> None:
    if RESULTS_DIR.exists():
        raise RuntimeError(f"RESULTS_DIR already exists: {RESULTS_DIR}; move or delete it first")
    RESULTS_DIR.mkdir(parents=True, exist_ok=False)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    suite_t0 = time.monotonic()
    mount_src, nvme_dev = detect_single_nvme()
    if not REPO_DIR.exists():
        run_cmd(["git", "clone", "--no-checkout", REPO_URL, str(REPO_DIR)])
    run_cmd(["git", "fetch", "origin", PINNED_SHA], cwd=REPO_DIR)
    run_cmd(["git", "checkout", "--detach", PINNED_SHA], cwd=REPO_DIR)
    dirty = run_cmd(["git", "status", "--porcelain"], cwd=REPO_DIR, capture=True).stdout.strip()
    if dirty:
        raise RuntimeError(f"REPO_DIR is dirty:\n{dirty}")
    sha = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR, capture=True).stdout.strip()
    if sha != PINNED_SHA:
        raise RuntimeError(f"HEAD mismatch: expected {PINNED_SHA}, got {sha}")

    formal_target = WORK_DIR / "target-formal"
    diag_target = WORK_DIR / "target-diag"
    formal_bin, formal_sha, formal_build_s = ensure_binary(
        "formal",
        sha,
        ["--no-default-features"],
        formal_target,
        {**os.environ, "CARGO_TARGET_DIR": str(formal_target)},
    )
    diag_bin, diag_sha, diag_build_s = ensure_binary(
        "diag",
        sha,
        ["--features", "bench"],
        diag_target,
        {**os.environ, "CARGO_TARGET_DIR": str(diag_target)},
    )

    builds = {
        "sha": sha,
        "formal_bin": str(formal_bin),
        "formal_bin_sha256": formal_sha,
        "formal_build_s": formal_build_s,
        "diag_bin": str(diag_bin),
        "diag_bin_sha256": diag_sha,
        "diag_build_s": diag_build_s,
    }
    (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

    host_meta = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "mount_source": mount_src,
        "nvme_device": nvme_dev,
        "cpu_count": os.cpu_count(),
        "sha": sha,
        "arm_envs": ARM_ENVS,
        "arm_labels": ARM_LABELS,
    }
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

    rows: list[dict] = []
    runs_started = 0
    failed = False
    diagnostics_skipped_for_budget = False
    error_msg: str | None = None

    try:
        for entry in plan:
            if entry["diagnostic"] and (time.monotonic() - suite_t0) > DIAG_BUDGET_CUTOFF_S:
                diagnostics_skipped_for_budget = True
                break

            run_id = entry["run_id"]
            arm = entry["arm"]
            is_diag = bool(entry["diagnostic"])
            bin_path = diag_bin if is_diag else formal_bin
            expected_bin_sha = diag_sha if is_diag else formal_sha

            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=False)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            live_sha = sha256_file(bin_path)
            if live_sha != expected_bin_sha:
                raise RuntimeError(
                    f"{run_id}: binary SHA mismatch before execution: {live_sha} != {expected_bin_sha}"
                )

            env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
            env.update(ARM_ENVS[arm])

            cmd = [
                "taskset", "-c", "0-15",
                str(bin_path),
                "--bench", entry["bench"],
                "--path", str(db_dir),
                "--pitr-format", "v8",
                "--wal",
                "--pitr",
                "--wal-io-mode", "parallel",
                "--value-size", "1024",
                "--compaction", "none",
                "--target-sst-size", str(entry["target_sst_size"]),
                "--memtable-limit", str(entry["memtable_limit"]),
                "--threads", str(entry["threads"]),
                "--tokio-threads", "8",
                "--num", str(entry["num"]),
                "--latency-sample-every", str(entry["sample_every"]),
                "--output", "json",
            ]
            if entry["batch_size"] is not None:
                cmd.extend(["--wal-batch-size", str(entry["batch_size"])])
            if entry["mixed_batch_threads"] is not None:
                cmd.extend(["--mixed-batch-threads", str(entry["mixed_batch_threads"])])

            stdout_path = run_dir / "stdout.log"
            stderr_path = run_dir / "stderr.log"

            verify_device_idle(nvme_dev)
            disk_before = read_diskstats(nvme_dev)
            runs_started += 1
            rc, peak_rss_kib, wall_s = run_cmd_with_rusage(
                cmd, env=env, stdout_path=stdout_path, stderr_path=stderr_path
            )
            disk_after = read_diskstats(nvme_dev)
            delta = diff_diskstats(disk_before, disk_after)

            stdout_txt = stdout_path.read_text()
            stderr_txt = stderr_path.read_text()
            if rc != 0:
                raise RuntimeError(
                    f"Run {run_id} failed with exit code {rc}: {stderr_txt[-500:]}"
                )

            payload = extract_json_stdout(stdout_txt)
            (run_dir / "result.json").write_text(json.dumps(payload, indent=2) + "\n")

            meta = {
                "run_id": run_id,
                "sha": sha,
                "arm": arm,
                "cell": entry["cell"],
                "diagnostic": is_diag,
                "binary_sha256": live_sha,
                "exit_code": rc,
                "wall_s": wall_s,
                "peak_rss_kib": peak_rss_kib,
                "disk_delta": delta,
                "toykv_env": {k: v for k, v in sorted(env.items()) if k.startswith("TOYKV_")},
                "command": cmd,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            row = summarize_metrics(entry, payload, delta, wall_s, peak_rss_kib)
            rows.append(row)
            print(
                f"[{runs_started}/{len(plan)}] {run_id}: tps={row['tps']:.1f} rss={row['peak_rss_mib']:.1f}MiB p99={row['p99_us']} p999={row['p999_us']} cpu={row['cpu_us_per_put']} wall={wall_s}s",
                flush=True,
            )

            if db_dir.exists():
                shutil.rmtree(db_dir)
    except BaseException as exc:
        failed = True
        error_msg = str(exc) or type(exc).__name__
        print(f"ERROR: {error_msg}", file=sys.stderr, flush=True)
        if not isinstance(exc, Exception):
            raise
    finally:
        write_outputs(
            RESULTS_DIR,
            plan,
            rows,
            sha,
            failed=failed,
            diagnostics_skipped_for_budget=diagnostics_skipped_for_budget,
        )
        (RESULTS_DIR / "remote-exit.json").write_text(
            json.dumps(
                {
                    "failed": failed,
                    "runs_started": runs_started,
                    "diagnostics_skipped_for_budget": diagnostics_skipped_for_budget,
                    "error": error_msg,
                },
                indent=2,
            )
            + "\n"
        )

    if failed:
        sys.exit(1)
    print(f"ALL {len(rows)}/{len(plan)} RUNS COMPLETED SUCCESSFULLY", flush=True)


def recompute(results_dir: Path, out_dir: Path) -> None:
    plan = json.loads((results_dir / "plan.json").read_text())
    builds = json.loads((results_dir / "builds.json").read_text())
    remote_exit = json.loads((results_dir / "remote-exit.json").read_text())
    if builds.get("sha") != PINNED_SHA:
        raise RuntimeError(f"Expected builds.json sha={PINNED_SHA}, got {builds.get('sha')}")
    if remote_exit.get("failed") is not False:
        raise RuntimeError(f"remote-exit.json indicates failure: {remote_exit}")
    diag_skipped = bool(remote_exit.get("diagnostics_skipped_for_budget", False))
    expected_entries = [e for e in plan if not (diag_skipped and e["diagnostic"])]
    if remote_exit.get("runs_started") != len(expected_entries):
        raise RuntimeError(
            f"runs_started mismatch: {remote_exit.get('runs_started')} != {len(expected_entries)}"
        )

    rows = []
    for entry in expected_entries:
        run_id = entry["run_id"]
        run_dir = results_dir / "runs" / run_id
        meta = json.loads((run_dir / "run-metadata.json").read_text())
        payload = json.loads((run_dir / "result.json").read_text())
        expected_sha = (
            builds.get("diag_bin_sha256") if entry["diagnostic"] else builds.get("formal_bin_sha256")
        )
        if meta.get("run_id") != run_id:
            raise RuntimeError(f"{run_id}: meta run_id mismatch")
        if meta.get("sha") != PINNED_SHA:
            raise RuntimeError(f"{run_id}: meta sha mismatch")
        if meta.get("arm") != entry["arm"]:
            raise RuntimeError(f"{run_id}: meta arm mismatch")
        if meta.get("exit_code") != 0:
            raise RuntimeError(f"{run_id}: non-zero exit_code")
        if meta.get("binary_sha256") != expected_sha:
            raise RuntimeError(f"{run_id}: binary_sha256 mismatch")
        te = meta.get("toykv_env") or {}
        if te != ARM_ENVS[entry["arm"]]:
            raise RuntimeError(f"{run_id}: toykv_env mismatch: {te} != {ARM_ENVS[entry['arm']]}")
        if int(payload["result"]["ops"]) != int(entry["num"]):
            raise RuntimeError(
                f"{run_id}: ops mismatch {payload['result']['ops']} != {entry['num']}"
            )
        rows.append(
            summarize_metrics(
                entry, payload, meta["disk_delta"], float(meta["wall_s"]), int(meta["peak_rss_kib"])
            )
        )

    write_outputs(
        out_dir,
        plan,
        rows,
        PINNED_SHA,
        failed=False,
        diagnostics_skipped_for_budget=diag_skipped,
    )
    print(f"Recomputed {len(rows)}/{len(plan)} runs -> {out_dir}")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        run_suite()
    elif len(sys.argv) == 4 and sys.argv[1] == "--recompute":
        recompute(Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        print(
            f"usage: {sys.argv[0]} [--recompute <results_dir> <out_dir>]",
            file=sys.stderr,
        )
        sys.exit(2)
