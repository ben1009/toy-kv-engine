#!/usr/bin/env python3
"""RFC 041 Z3 4L+2W Symmetric Dual-SSD 6-Arm Exit-Debounce Acceptance:
240 formal uninstrumented Release runs (168 steady + 72 dynamic)
+ 50 separate bench diagnostic runs (35 steady + 15 dynamic)
+ upfront fio SSD symmetry gate.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

SSD0_MOUNT = Path("/mnt/ssd0")
SSD1_MOUNT = Path("/mnt/ssd1")

BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_DIR = BOOT_WORK_DIR / "repo"
RESULTS_DIR = Path.home() / "bench-results" / "z3-exit-debounce-ab"

VALUE_SIZE = 1024
P_TOTAL = 4
EXPECTED_FLAGS = 3  # PACKED_DATA | MULTI_LANE
WARMUP_SECS = 0
TOKIO_THREADS = 10
W_TOTAL = 1024
LANES = 4
WORKERS = 2
W_PER_LANE = 256

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")

DIAG_FIELDS = (
    "hold_starts",
    "hold_polls",
    "hold_starts_without_more_admitted",
    "hold_wait_ns",
    "release_threshold_met",
    "release_deadline_expired",
    "release_inflight_dropped",
    "release_outer_blocked",
    "reject_inflight_below_min",
    "reject_ready_met",
    "reject_outer_blocked",
    "hysteresis_enter_high",
    "hysteresis_exit_high",
    "hysteresis_exit_armed",
    "hysteresis_exit_cancelled",
)

H4_BASE_ENV = {
    "TOYKV_WAL_V8_PLACEMENT_BATCH_MIN_TICKETS": "6",
    "TOYKV_WAL_V8_PLACEMENT_BATCH_MAX_WAIT_US": "100",
    "TOYKV_WAL_V8_COALESCING": "point-target20",
    "TOYKV_WAL_V8_WORKER_COALESCE_US": "200",
}

ARMS = {
    "A": {
        "label": "4L_2W_off",
        "extra_env": {},
    },
    "B": {
        "label": "4L_2W_static",
        "extra_env": dict(H4_BASE_ENV),
    },
    "C": {
        "label": "4L_2W_h12_4_0us",
        "extra_env": {
            **H4_BASE_ENV,
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_ENTER_INFLIGHT": "12",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_INFLIGHT": "4",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_HOLD_US": "0",
        },
    },
    "D": {
        "label": "4L_2W_h12_4_25us",
        "extra_env": {
            **H4_BASE_ENV,
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_ENTER_INFLIGHT": "12",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_INFLIGHT": "4",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_HOLD_US": "25",
        },
    },
    "E": {
        "label": "4L_2W_h12_4_50us",
        "extra_env": {
            **H4_BASE_ENV,
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_ENTER_INFLIGHT": "12",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_INFLIGHT": "4",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_HOLD_US": "50",
        },
    },
    "F": {
        "label": "4L_2W_h12_4_100us",
        "extra_env": {
            **H4_BASE_ENV,
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_ENTER_INFLIGHT": "12",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_INFLIGHT": "4",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_HOLD_US": "100",
        },
    },
}

ROUNDS = (
    (1, ("A", "B", "C", "D", "E", "F")),
    (2, ("F", "D", "B", "E", "C", "A")),
    (3, ("C", "F", "A", "D", "B", "E")),
    (4, ("E", "C", "F", "A", "D", "B")),
)

SUITES = (
    {
        "suite": "c1",
        "mode": "steady",
        "clients": 1,
        "phases": None,
        "measurement_secs": 2,
        "latency_sample_every": 1,
        "segment_bytes": 1024 * 1024 * 1024,
        "target_sst_size": 2 * 1024 * 1024 * 1024,
        "sample_start_s": 0.65,
        "sample_wait_limit_s": 1.4,
        "sample_duration_s": 1.0,
        "sample_dt_min_s": 0.85,
        "sample_dt_max_s": 1.25,
        "rounds": ROUNDS,
    },
    {
        "suite": "c16",
        "mode": "steady",
        "clients": 16,
        "phases": None,
        "measurement_secs": 2,
        "latency_sample_every": 1,
        "segment_bytes": 1024 * 1024 * 1024,
        "target_sst_size": 2 * 1024 * 1024 * 1024,
        "sample_start_s": 0.65,
        "sample_wait_limit_s": 1.4,
        "sample_duration_s": 1.0,
        "sample_dt_min_s": 0.85,
        "sample_dt_max_s": 1.25,
        "rounds": ROUNDS,
    },
    {
        "suite": "c32",
        "mode": "steady",
        "clients": 32,
        "phases": None,
        "measurement_secs": 2,
        "latency_sample_every": 1,
        "segment_bytes": 1024 * 1024 * 1024,
        "target_sst_size": 2 * 1024 * 1024 * 1024,
        "sample_start_s": 0.65,
        "sample_wait_limit_s": 1.4,
        "sample_duration_s": 1.0,
        "sample_dt_min_s": 0.85,
        "sample_dt_max_s": 1.25,
        "rounds": ROUNDS,
    },
    {
        "suite": "c64",
        "mode": "steady",
        "clients": 64,
        "phases": None,
        "measurement_secs": 2,
        "latency_sample_every": 10,
        "segment_bytes": 1024 * 1024 * 1024,
        "target_sst_size": 4 * 1024 * 1024 * 1024,
        "sample_start_s": 0.65,
        "sample_wait_limit_s": 1.4,
        "sample_duration_s": 1.0,
        "sample_dt_min_s": 0.85,
        "sample_dt_max_s": 1.25,
        "rounds": ROUNDS,
    },
    {
        "suite": "c128",
        "mode": "steady",
        "clients": 128,
        "phases": None,
        "measurement_secs": 2,
        "latency_sample_every": 10,
        "segment_bytes": 1024 * 1024 * 1024,
        "target_sst_size": 4 * 1024 * 1024 * 1024,
        "sample_start_s": 0.65,
        "sample_wait_limit_s": 1.4,
        "sample_duration_s": 1.0,
        "sample_dt_min_s": 0.85,
        "sample_dt_max_s": 1.25,
        "rounds": ROUNDS,
    },
    {
        "suite": "c512",
        "mode": "steady",
        "clients": 512,
        "phases": None,
        "measurement_secs": 2,
        "latency_sample_every": 10,
        "segment_bytes": 1024 * 1024 * 1024,
        "target_sst_size": 4 * 1024 * 1024 * 1024,
        "sample_start_s": 0.65,
        "sample_wait_limit_s": 1.4,
        "sample_duration_s": 1.0,
        "sample_dt_min_s": 0.85,
        "sample_dt_max_s": 1.25,
        "rounds": ROUNDS,
    },
    {
        "suite": "c1024",
        "mode": "steady",
        "clients": 1024,
        "phases": None,
        "measurement_secs": 2,
        "latency_sample_every": 10,
        "segment_bytes": 1024 * 1024 * 1024,
        "target_sst_size": 4 * 1024 * 1024 * 1024,
        "sample_start_s": 0.65,
        "sample_wait_limit_s": 1.4,
        "sample_duration_s": 1.0,
        "sample_dt_min_s": 0.85,
        "sample_dt_max_s": 1.25,
        "rounds": ROUNDS,
    },
    {
        "suite": "dyn_c1_c1024_c1",
        "mode": "dynamic",
        "clients": 1024,
        "phases": "1:500,1024:1500,1:1000",
        "measurement_secs": 3,
        "latency_sample_every": 1,
        "segment_bytes": 1024 * 1024 * 1024,
        "target_sst_size": 4 * 1024 * 1024 * 1024,
        "sample_start_s": 0.85,
        "sample_wait_limit_s": 1.8,
        "sample_duration_s": 1.0,
        "sample_dt_min_s": 0.85,
        "sample_dt_max_s": 1.25,
        "rounds": ROUNDS,
    },
    {
        "suite": "dyn_c16_c128_c16",
        "mode": "dynamic",
        "clients": 128,
        "phases": "16:500,128:1500,16:1000",
        "measurement_secs": 3,
        "latency_sample_every": 1,
        "segment_bytes": 1024 * 1024 * 1024,
        "target_sst_size": 4 * 1024 * 1024 * 1024,
        "sample_start_s": 0.85,
        "sample_wait_limit_s": 1.8,
        "sample_duration_s": 1.0,
        "sample_dt_min_s": 0.85,
        "sample_dt_max_s": 1.25,
        "rounds": ROUNDS,
    },
    {
        "suite": "dyn_c32_c64_cycle",
        "mode": "dynamic",
        "clients": 64,
        "phases": "32:500,64:500,32:500,64:500,32:500,64:500",
        "measurement_secs": 3,
        "latency_sample_every": 10,
        "segment_bytes": 1024 * 1024 * 1024,
        "target_sst_size": 4 * 1024 * 1024 * 1024,
        "sample_start_s": 0.85,
        "sample_wait_limit_s": 1.8,
        "sample_duration_s": 1.0,
        "sample_dt_min_s": 0.85,
        "sample_dt_max_s": 1.25,
        "rounds": ROUNDS,
    },
)

DIAG_ARMS = ("B", "C", "D", "E", "F")


def run_cmd(cmd, *, cwd=None, env=None, capture=False, check=True):
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        env=env,
        text=True,
        capture_output=capture,
        check=check,
    )


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_mount(mount: Path) -> tuple[str, str, int]:
    src = run_cmd(["findmnt", "-no", "SOURCE", str(mount)], capture=True).stdout.strip()
    fs, opts = run_cmd(["findmnt", "-no", "FSTYPE,OPTIONS", str(mount)], capture=True).stdout.split()
    if fs != "ext4" or "noatime" not in opts.split(","):
        raise RuntimeError(f"Expected ext4 rw,noatime at {mount}, got {fs} {opts}")
    resolved = Path(src).resolve(strict=True).name
    match = re.fullmatch(r"(nvme[0-9]+n[0-9]+)(?:p[0-9]+)?", resolved)
    if not match or not (Path("/sys/block") / match[1]).is_dir():
        raise RuntimeError(f"Expected single NVMe device at {mount}, got {resolved}")
    return src, match[1], mount.stat().st_dev


def read_all_diskstats(devs: list[str]) -> dict[str, dict[str, int]]:
    wanted = set(devs)
    out: dict[str, dict[str, int]] = {}
    for line in Path("/proc/diskstats").read_text().splitlines():
        parts = line.split()
        if len(parts) >= 14 and parts[2] in wanted:
            out[parts[2]] = {
                "reads_completed": int(parts[3]),
                "sectors_read": int(parts[5]),
                "read_ticks": int(parts[6]),
                "writes_completed": int(parts[7]),
                "sectors_written": int(parts[9]),
                "write_ticks": int(parts[10]),
                "io_in_progress": int(parts[11]),
                "io_ms": int(parts[12]),
                "weighted_io_ms": int(parts[13]),
                "flushes_completed": int(parts[18]) if len(parts) >= 20 else 0,
                "flush_ticks": int(parts[19]) if len(parts) >= 20 else 0,
            }
    missing = wanted - set(out)
    if missing:
        raise RuntimeError(f"Missing devices in /proc/diskstats: {sorted(missing)}")
    return out


def diff_diskstats(before: dict, after: dict) -> dict:
    return {dev: {k: after[dev][k] - before[dev][k] for k in before[dev]} for dev in before}


def device_metrics(delta: dict[str, int], dt_s: float) -> dict:
    dt_ms = dt_s * 1000.0
    writes = delta["writes_completed"]
    flushes = delta["flushes_completed"]
    return {
        "write_mib_s": round((delta["sectors_written"] * 512.0) / (1024.0 * 1024.0) / dt_s, 2),
        "write_iops": round(writes / dt_s, 1),
        "avg_qd": round(delta["weighted_io_ms"] / dt_ms, 3),
        "write_await_ms": round(delta["write_ticks"] / writes, 3) if writes > 0 else None,
        "flush_iops": round(flushes / dt_s, 1),
        "util_pct": round(100.0 * delta["io_ms"] / dt_ms, 2),
    }


def wait_idle(devs: list[str], quiet_s: float = 0.75, timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    prev = read_all_diskstats(devs)
    quiet_start = None
    while time.time() < deadline:
        time.sleep(0.25)
        cur = read_all_diskstats(devs)
        idle = all(
            cur[d]["io_in_progress"] == 0
            and cur[d]["writes_completed"] == prev[d]["writes_completed"]
            and cur[d]["reads_completed"] == prev[d]["reads_completed"]
            for d in devs
        )
        if idle:
            quiet_start = quiet_start or time.time()
            if time.time() - quiet_start >= quiet_s:
                return
        else:
            quiet_start = None
        prev = cur
    raise RuntimeError(f"Devices {devs} did not settle idle within {timeout_s}s")


def read_thread_ticks(pid: int) -> dict[int, tuple[str, int]]:
    out: dict[int, tuple[str, int]] = {}
    task_dir = Path(f"/proc/{pid}/task")
    if not task_dir.exists():
        return out
    for entry in task_dir.iterdir():
        try:
            tid = int(entry.name)
            stat = (entry / "stat").read_text()
            lpar = stat.find("(")
            rpar = stat.rfind(")")
            comm = stat[lpar + 1 : rpar]
            rest = stat[rpar + 2 :].split()
            ticks = int(rest[11]) + int(rest[12])
            out[tid] = (comm, ticks)
        except OSError:
            continue
    return out


def read_rss_mib(pid: int) -> float:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return 0.0


def count_threads(snap: dict[int, tuple[str, int]]) -> tuple[int, int]:
    workers = sum(1 for comm, _ in snap.values() if comm == "wal-io-worker")
    tokios = sum(1 for comm, _ in snap.values() if comm.startswith(TOKIO_PREFIXES))
    return workers, tokios


def summarize_thread_cpu(before: dict, after: dict, dt_s: float) -> dict:
    worker_tids = sorted(tid for tid, (comm, _) in after.items() if comm == "wal-io-worker")
    tokio_tids = sorted(tid for tid, (comm, _) in after.items() if comm.startswith(TOKIO_PREFIXES))
    worker_pct = 0.0
    for tid in worker_tids:
        b_ticks = before[tid][1] if tid in before else 0
        worker_pct += (after[tid][1] - b_ticks) / CLK_TCK / dt_s * 100.0
    tokio_pct = 0.0
    for tid in tokio_tids:
        b_ticks = before[tid][1] if tid in before else 0
        tokio_pct += (after[tid][1] - b_ticks) / CLK_TCK / dt_s * 100.0
    return {
        "wal_io_worker_count": len(worker_tids),
        "wal_io_worker_cpu_pct": round(worker_pct, 2),
        "tokio_worker_count": len(tokio_tids),
        "tokio_worker_cpu_sum_pct": round(tokio_pct, 2),
    }


def run_fio(mount: Path, label: str) -> dict:
    directory = mount / "work" / f"fio-{label}"
    shutil.rmtree(directory, ignore_errors=True)
    directory.mkdir(parents=True, exist_ok=True)
    try:
        proc = run_cmd(
            [
                "fio",
                f"--name={label}",
                f"--directory={directory}",
                "--rw=write",
                "--bs=16k",
                "--size=256m",
                "--numjobs=4",
                "--direct=1",
                "--fdatasync=1",
                "--ioengine=sync",
                "--time_based=1",
                "--runtime=5",
                "--group_reporting=1",
                "--output-format=json",
            ],
            capture=True,
        )
        data = json.loads(proc.stdout)
        job = data["jobs"][0]
        w = job["write"]
        sync = job.get("sync", {})
        return {
            "label": label,
            "write_mib_s": round(w["bw_bytes"] / (1024.0 * 1024.0), 2),
            "write_iops": round(w["iops"], 1),
            "write_clat_mean_us": round(w["clat_ns"]["mean"] / 1000.0, 2),
            "write_clat_p99_us": round(w["clat_ns"]["percentile"]["99.000000"] / 1000.0, 2),
            "fdatasync_mean_us": round(sync["lat_ns"]["mean"] / 1000.0, 2) if "lat_ns" in sync else None,
            "fdatasync_p99_us": round(sync["lat_ns"]["percentile"]["99.000000"] / 1000.0, 2) if "lat_ns" in sync else None,
        }
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def check_fio_symmetry(ssd0: dict, ssd1: dict) -> dict:
    bw0 = float(ssd0["write_mib_s"])
    bw1 = float(ssd1["write_mib_s"])
    fsync0 = float(ssd0["fdatasync_mean_us"]) if ssd0["fdatasync_mean_us"] is not None else float("inf")
    fsync1 = float(ssd1["fdatasync_mean_us"]) if ssd1["fdatasync_mean_us"] is not None else float("inf")
    bw_diff_ratio = abs(bw0 - bw1) / max(bw0, bw1) if max(bw0, bw1) > 0 else 1.0
    fsync_diff_ratio = abs(fsync0 - fsync1) / max(fsync0, fsync1) if max(fsync0, fsync1) > 0 else 1.0
    symmetric = (
        min(bw0, bw1) >= 120.0
        and bw_diff_ratio <= 0.20
        and fsync_diff_ratio <= 0.25
        and max(fsync0, fsync1) <= 350.0
    )
    return {
        "ssd0": ssd0,
        "ssd1": ssd1,
        "bw_diff_ratio": round(bw_diff_ratio, 4),
        "fsync_diff_ratio": round(fsync_diff_ratio, 4),
        "thresholds": {
            "min_bw_mib_s": 120.0,
            "max_bw_diff_ratio": 0.20,
            "max_fsync_diff_ratio": 0.25,
            "max_fdatasync_mean_us": 350.0,
        },
        "symmetric": symmetric,
    }


def build_plan() -> list[dict]:
    plan = []
    for cfg in SUITES:
        for rnd, order in cfg["rounds"]:
            for arm in order:
                spec = ARMS[arm]
                plan.append(
                    {
                        "run_id": f"{cfg['suite']}_{spec['label'].lower()}_r{rnd}_{arm}",
                        "kind": "formal",
                        "build_key": "release_main",
                        "suite": cfg["suite"],
                        "mode": cfg["mode"],
                        "phases": cfg["phases"],
                        "round": rnd,
                        "arm": arm,
                        "label": spec["label"],
                        "lanes": LANES,
                        "workers": WORKERS,
                        "w_per_lane": W_PER_LANE,
                        "w_total": W_TOTAL,
                        "clients": cfg["clients"],
                        "tokio_threads": TOKIO_THREADS,
                        "p_total": P_TOTAL,
                        "measurement_secs": cfg["measurement_secs"],
                        "latency_sample_every": cfg["latency_sample_every"],
                        "segment_bytes": cfg["segment_bytes"],
                        "target_sst_size": cfg["target_sst_size"],
                        "sample_start_s": cfg["sample_start_s"],
                        "sample_wait_limit_s": cfg["sample_wait_limit_s"],
                        "sample_duration_s": cfg["sample_duration_s"],
                        "sample_dt_min_s": cfg["sample_dt_min_s"],
                        "sample_dt_max_s": cfg["sample_dt_max_s"],
                        "extra_env": dict(spec["extra_env"]),
                    }
                )
    for cfg in SUITES:
        for arm in DIAG_ARMS:
            spec = ARMS[arm]
            extra_env = dict(spec["extra_env"])
            extra_env["TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS"] = "0"
            plan.append(
                {
                    "run_id": f"diag_{cfg['suite']}_{spec['label'].lower()}_{arm}",
                    "kind": "diagnostic",
                    "build_key": "bench_main",
                    "suite": cfg["suite"],
                    "mode": cfg["mode"],
                    "phases": cfg["phases"],
                    "round": 1,
                    "arm": arm,
                    "label": spec["label"],
                    "lanes": LANES,
                    "workers": WORKERS,
                    "w_per_lane": W_PER_LANE,
                    "w_total": W_TOTAL,
                    "clients": cfg["clients"],
                    "tokio_threads": TOKIO_THREADS,
                    "p_total": P_TOTAL,
                    "measurement_secs": cfg["measurement_secs"],
                    "latency_sample_every": cfg["latency_sample_every"],
                    "segment_bytes": cfg["segment_bytes"],
                    "target_sst_size": cfg["target_sst_size"],
                    "sample_start_s": cfg["sample_start_s"],
                    "sample_wait_limit_s": cfg["sample_wait_limit_s"],
                    "sample_duration_s": cfg["sample_duration_s"],
                    "sample_dt_min_s": cfg["sample_dt_min_s"],
                    "sample_dt_max_s": cfg["sample_dt_max_s"],
                    "extra_env": extra_env,
                }
            )
    return plan


def build_one(
    repo_url: str,
    key: str,
    sha: str,
    features: str,
    patch_path: Path,
    expected_patch_sha: str,
) -> dict:
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    dst = BIN_DIR / f"write-perf-{key}-{sha[:8]}-{expected_patch_sha[:8]}"
    meta_path = BIN_DIR / f"{key}.json"
    if meta_path.exists() and dst.exists():
        cached = json.loads(meta_path.read_text())
        if (
            cached.get("sha") == sha
            and cached.get("source_patch_sha256") == expected_patch_sha
            and cached.get("features") == features
            and sha256_file(dst) == cached.get("sha256")
        ):
            return cached
    if not REPO_DIR.exists():
        run_cmd(["git", "clone", "--no-checkout", repo_url, str(REPO_DIR)])
    run_cmd(["git", "fetch", "origin", sha], cwd=REPO_DIR)
    run_cmd(["git", "reset", "--hard", "HEAD"], cwd=REPO_DIR)
    run_cmd(["git", "clean", "-fd"], cwd=REPO_DIR)
    run_cmd(["git", "checkout", "--detach", sha], cwd=REPO_DIR)
    actual_sha = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR, capture=True).stdout.strip()
    if actual_sha != sha:
        raise RuntimeError(f"{key} HEAD mismatch: {actual_sha} != {sha}")

    run_cmd(["git", "apply", str(patch_path)], cwd=REPO_DIR)
    diff_bytes = subprocess.run(
        ["git", "diff", "--no-ext-diff", "--no-textconv", "--full-index", "--binary"],
        cwd=str(REPO_DIR),
        check=True,
        capture_output=True,
    ).stdout
    actual_patch_sha = hashlib.sha256(diff_bytes).hexdigest()
    if actual_patch_sha != expected_patch_sha:
        raise RuntimeError(f"{key} patch SHA mismatch: {actual_patch_sha} != {expected_patch_sha}")

    cargo_cmd = ["cargo", "build", "--locked", "--release", "--no-default-features"]
    if features == "bench":
        cargo_cmd.extend(["--features", "bench"])
    elif features != "no-default-features":
        raise RuntimeError(f"Unsupported features value: {features}")
    cargo_cmd.extend(["--bin", "write-perf"])
    run_cmd(cargo_cmd, cwd=REPO_DIR)

    src = REPO_DIR / "target" / "release" / "write-perf"
    shutil.copy2(src, dst)
    rustc_v = run_cmd(["rustc", "--version"], cwd=REPO_DIR, capture=True).stdout.strip()
    info = {
        "path": str(dst),
        "sha": sha,
        "source_patch_sha256": actual_patch_sha,
        "features": features,
        "sha256": sha256_file(dst),
        "rustc": rustc_v,
    }
    meta_path.write_text(json.dumps(info, indent=2) + "\n")
    return info


def execute_run(
    row: dict,
    build: dict,
    ssd0_dev: str,
    ssd1_dev: str,
    ssd0_st_dev: int,
    ssd1_st_dev: int,
) -> tuple[dict, list[dict]]:
    run_id = row["run_id"]
    run_dir0 = SSD0_MOUNT / "work" / f"run-{run_id}"
    run_dir1 = SSD1_MOUNT / "work" / f"run-{run_id}"
    shutil.rmtree(run_dir0, ignore_errors=True)
    shutil.rmtree(run_dir1, ignore_errors=True)
    db_path = run_dir0 / "db"
    d0 = run_dir0 / "d0"
    d1 = run_dir1 / "d1"
    d0.mkdir(parents=True, exist_ok=True)
    d1.mkdir(parents=True, exist_ok=True)
    lane_dirs_arg = f"{d0},{d1}"

    cmd = [
        build["path"],
        "--path", str(db_path),
        "--threads", str(row["clients"]),
        "--value-size", str(VALUE_SIZE),
        "--pitr",
        "--pitr-format", "v8",
        "--wal",
        "--wal-io-mode", "parallel",
        "--compaction", "none",
        "--memtable-limit", "8",
        "--pitr-max-segment-bytes", str(row["segment_bytes"]),
        "--target-sst-size", str(row["target_sst_size"]),
        "--wal-v8-lane-dirs", lane_dirs_arg,
        "--latency-sample-every", str(row["latency_sample_every"]),
        "--output", "json",
        "--bench", "wal_async_point",
        "--tokio-threads", str(row["tokio_threads"]),
        "--no-cleanup",
    ]
    if row["mode"] == "dynamic":
        cmd.extend(["--wal-async-phases", row["phases"]])
    else:
        cmd.extend([
            "--timed-steady",
            "--warmup-secs", str(WARMUP_SECS),
            "--measurement-secs", str(row["measurement_secs"]),
        ])

    env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
    env.update(
        TOYKV_WAL_V8_LANES=str(row["lanes"]),
        TOYKV_WAL_V8_WORKERS=str(row["workers"]),
        TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=str(row["w_per_lane"]),
        TOYKV_WAL_V8_NATIVE_PREP_PERMITS=str(P_TOTAL),
    )
    env.update(row["extra_env"])

    devs = [ssd0_dev, ssd1_dev]
    out_dir = RESULTS_DIR / "runs" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = out_dir / "result.json"
    stderr_path = out_dir / "stderr.log"
    peak_rss_mib = 0.0
    placed_wals: dict[str, int] = {}
    min_tokio = min(row["clients"], row["tokio_threads"])
    proc: subprocess.Popen | None = None

    try:
        wait_idle(devs, quiet_s=0.75, timeout_s=60.0)
        with stdout_path.open("w") as stdout_f, stderr_path.open("w") as stderr_f:
            t_start = time.monotonic()
            proc = subprocess.Popen(cmd, stdout=stdout_f, stderr=stderr_f, env=env, text=True)

            thread_before = None
            disk_before = None
            sample_t0 = None
            sample_start_utc = None
            while proc.poll() is None:
                now = time.monotonic()
                if now >= t_start + row["sample_start_s"]:
                    cand = read_thread_ticks(proc.pid)
                    wc, tc = count_threads(cand)
                    if wc == row["workers"] and tc >= min_tokio:
                        thread_before = cand
                        disk_before = read_all_diskstats(devs)
                        sample_t0 = time.monotonic()
                        sample_start_utc = datetime.now(timezone.utc).isoformat()
                        break
                if now >= t_start + row["sample_wait_limit_s"]:
                    raise RuntimeError(
                        f"{run_id}: expected {row['workers']} workers and >={min_tokio} tokio threads before steady window"
                    )
                time.sleep(0.02)

            thread_after = None
            disk_after = None
            sample_t1 = None
            sample_end_utc = None
            while proc.poll() is None and sample_t0 is not None:
                now = time.monotonic()
                if now >= sample_t0 + row["sample_duration_s"]:
                    thread_after = read_thread_ticks(proc.pid)
                    disk_after = read_all_diskstats(devs)
                    sample_t1 = time.monotonic()
                    sample_end_utc = datetime.now(timezone.utc).isoformat()
                    break
                peak_rss_mib = max(peak_rss_mib, read_rss_mib(proc.pid))
                time.sleep(0.02)
            wait_deadline = t_start + row["measurement_secs"] + 90.0
            while proc.poll() is None:
                peak_rss_mib = max(peak_rss_mib, read_rss_mib(proc.pid))
                if time.monotonic() >= wait_deadline:
                    raise subprocess.TimeoutExpired(cmd, row["measurement_secs"] + 90.0)
                time.sleep(0.02)
            rc = proc.returncode
            elapsed = time.monotonic() - t_start

        if rc != 0:
            raise RuntimeError(f"{run_id} failed with rc={rc}: {stderr_path.read_text()[:800]}")
        if thread_before is None or thread_after is None or sample_t0 is None or sample_t1 is None:
            raise RuntimeError(f"{run_id}: incomplete steady-window telemetry")

        dt_s = sample_t1 - sample_t0
        if not (row["sample_dt_min_s"] <= dt_s <= row["sample_dt_max_s"]):
            raise RuntimeError(f"{run_id}: unexpected sample_dt_s={dt_s:.4f}")

        tcpu = summarize_thread_cpu(thread_before, thread_after, dt_s)
        if tcpu["wal_io_worker_count"] != row["workers"]:
            raise RuntimeError(f"{run_id}: expected {row['workers']} wal-io-workers, got {tcpu}")
        if tcpu["tokio_worker_count"] < min_tokio or tcpu["tokio_worker_cpu_sum_pct"] <= 0.0:
            raise RuntimeError(f"{run_id}: unexpected tokio thread stats {tcpu}")

        for lane_id in range(row["lanes"]):
            expected_dir = d0 if lane_id % 2 == 0 else d1
            expected_st_dev = ssd0_st_dev if lane_id % 2 == 0 else ssd1_st_dev
            matches = list(expected_dir.glob(f"pitr-l{lane_id:02d}-*.wal"))
            if len(matches) != 1:
                raise RuntimeError(f"{run_id}: expected 1 WAL for lane {lane_id} in {expected_dir}, found {matches}")
            actual_st_dev = matches[0].stat().st_dev
            if actual_st_dev != expected_st_dev:
                raise RuntimeError(f"{run_id}: lane {lane_id} WAL st_dev={actual_st_dev} != expected {expected_st_dev}")
            placed_wals[f"l{lane_id:02d}"] = actual_st_dev

        record = json.loads(stdout_path.read_text())
        params = record["params"]
        if params.get("v8_header_flags") != EXPECTED_FLAGS:
            raise RuntimeError(f"{run_id}: unexpected v8_header_flags: {params}")
        if params.get("v8_data_backend") != "worker":
            raise RuntimeError(f"{run_id}: unexpected v8_data_backend: {params}")
        if params.get("v8_max_inflight_tickets") != row["w_per_lane"]:
            raise RuntimeError(f"{run_id}: unexpected v8_max_inflight_tickets: {params}")
        if params.get("pitr_wal_lane_count") != row["lanes"]:
            raise RuntimeError(f"{run_id}: unexpected pitr_wal_lane_count: {params}")

        deltas = diff_diskstats(disk_before, disk_after)
        m0 = device_metrics(deltas[ssd0_dev], dt_s)
        m1 = device_metrics(deltas[ssd1_dev], dt_s)
        agg_mib_s = round(m0["write_mib_s"] + m1["write_mib_s"], 2)
        agg_iops = round(m0["write_iops"] + m1["write_iops"], 1)

        res = record["result"]
        ops = int(res["ops"])
        tps = float(res["ops_per_sec"])
        cpu_us_per_op = (res["process_cpu_user_ms"] + res["process_cpu_system_ms"]) * 1000.0 / ops
        worker_cpu_us_per_op = (tcpu["wal_io_worker_cpu_pct"] / 100.0) * 1e6 / tps if tps > 0 else None
        agg_bytes_per_op = round((agg_mib_s * 1024.0 * 1024.0) / tps, 1) if tps > 0 else None
        agg_iops_per_op = round(agg_iops / tps, 4) if tps > 0 else None
        lat = record["latency"]

        gate_diag = None
        if row["kind"] == "diagnostic":
            pipeline = res.get("wal_pipeline") or {}
            gate_diag = pipeline.get("v8_placement_gate_diagnostics")
            if not isinstance(gate_diag, dict):
                raise RuntimeError(f"{run_id}: missing wal_pipeline.v8_placement_gate_diagnostics")
            for field in DIAG_FIELDS:
                if field not in gate_diag:
                    raise RuntimeError(f"{run_id}: missing diagnostic field {field}")
            releases = (
                int(gate_diag["release_threshold_met"])
                + int(gate_diag["release_deadline_expired"])
                + int(gate_diag["release_inflight_dropped"])
                + int(gate_diag["release_outer_blocked"])
            )
            if int(gate_diag["hold_starts"]) != releases:
                raise RuntimeError(
                    f"{run_id}: hold_starts={gate_diag['hold_starts']} != sum(releases)={releases}"
                )
            armed = int(gate_diag["hysteresis_exit_armed"])
            exited = int(gate_diag["hysteresis_exit_high"])
            cancelled = int(gate_diag["hysteresis_exit_cancelled"])
            hold_us = int(row["extra_env"].get("TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_HOLD_US", "0"))
            if hold_us > 0:
                if armed < exited + cancelled:
                    raise RuntimeError(
                        f"{run_id}: exit_armed={armed} < exit_high({exited})+exit_cancelled({cancelled})"
                    )
            else:
                if armed != 0 or cancelled != 0:
                    raise RuntimeError(
                        f"{run_id}: expected zero exit_armed/cancelled for hold_us=0, got {armed}/{cancelled}"
                    )

        phase_rows: list[dict] = []
        if row["mode"] == "dynamic":
            raw_phases = res.get("dynamic_phases")
            if not isinstance(raw_phases, list) or len(raw_phases) == 0:
                raise RuntimeError(f"{run_id}: missing result.dynamic_phases")
            for pr in raw_phases:
                prow = {
                    "run_id": run_id,
                    "kind": row["kind"],
                    "suite": row["suite"],
                    "round": row["round"],
                    "arm": row["arm"],
                    "label": row["label"],
                    "phase_index": int(pr["phase_index"]),
                    "clients": int(pr["clients"]),
                    "duration_ms": int(pr["duration_ms"]),
                    "elapsed_ms": round(float(pr["elapsed_ms"]), 2),
                    "ops": int(pr["ops"]),
                    "ops_total": int(pr["ops_total"]),
                    "ops_per_sec": round(float(pr["ops_per_sec"]), 2),
                    "p50_ms": pr["p50_ms"],
                    "p99_ms": pr["p99_ms"],
                    "p999_ms": pr["p999_ms"],
                    "first_16_count": int(pr["first_16_count"]),
                    "first_16_p50_ms": pr["first_16_p50_ms"],
                    "first_16_p99_ms": pr["first_16_p99_ms"],
                    "first_16_max_ms": pr["first_16_max_ms"],
                    "first_64_count": int(pr["first_64_count"]),
                    "first_64_p50_ms": pr["first_64_p50_ms"],
                    "first_64_p99_ms": pr["first_64_p99_ms"],
                    "first_64_max_ms": pr["first_64_max_ms"],
                }
                if row["kind"] == "diagnostic":
                    gd = pr.get("gate_delta")
                    if not isinstance(gd, dict):
                        raise RuntimeError(f"{run_id}: phase {pr['phase_index']} missing gate_delta")
                    for field in DIAG_FIELDS:
                        prow[field] = int(gd[field])
                phase_rows.append(prow)

        meta = {
            "run_id": run_id,
            "kind": row["kind"],
            "build_key": row["build_key"],
            "suite": row["suite"],
            "mode": row["mode"],
            "phases": row["phases"],
            "round": row["round"],
            "arm": row["arm"],
            "label": row["label"],
            "lanes": row["lanes"],
            "workers": row["workers"],
            "w_per_lane": row["w_per_lane"],
            "w_total": row["w_total"],
            "clients": row["clients"],
            "tokio_threads": row["tokio_threads"],
            "p_total": row["p_total"],
            "measurement_secs": row["measurement_secs"],
            "extra_env": row["extra_env"],
            "status": "ok",
            "rc": rc,
            "elapsed_s": round(elapsed, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_start_offset_s": round(sample_t0 - t_start, 4),
            "sample_end_offset_s": round(sample_t1 - t_start, 4),
            "sample_start_utc": sample_start_utc,
            "sample_end_utc": sample_end_utc,
            "source_sha": build["sha"],
            "source_patch_sha256": build["source_patch_sha256"],
            "binary_sha256": build["sha256"],
            "lane_wal_st_dev": placed_wals,
            "thread_cpu": tcpu,
            "disk_ssd0": m0,
            "disk_ssd1": m1,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "ops": ops,
            "ops_total_including_drain": int(res.get("timed_ops_total_including_drain", ops)),
            "ops_in_drain": int(res.get("timed_ops_in_drain", 0)),
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(cpu_us_per_op, 3),
            "worker_cpu_us_per_op": round(worker_cpu_us_per_op, 4) if worker_cpu_us_per_op is not None else None,
            "agg_write_mib_s": agg_mib_s,
            "agg_write_iops": agg_iops,
            "agg_bytes_per_op": agg_bytes_per_op,
            "agg_iops_per_op": agg_iops_per_op,
            "v8_placement_gate_diagnostics": gate_diag,
        }
        (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

        out_row = {
            "run_id": run_id,
            "suite": row["suite"],
            "mode": row["mode"],
            "round": row["round"],
            "arm": row["arm"],
            "label": row["label"],
            "build_key": row["build_key"],
            "lanes": row["lanes"],
            "workers": row["workers"],
            "w_per_lane": row["w_per_lane"],
            "clients": row["clients"],
            "measurement_secs": row["measurement_secs"],
            "ops": ops,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(cpu_us_per_op, 3),
            "worker_cpu_us_per_op": round(worker_cpu_us_per_op, 4) if worker_cpu_us_per_op is not None else None,
            "p50_ms": lat["p50_ms"],
            "p99_ms": lat["p99_ms"],
            "p999_ms": lat["p999_ms"],
            "peak_rss_mib": round(peak_rss_mib, 2),
            "sample_dt_s": round(dt_s, 4),
            "wal_io_worker_cpu_pct": tcpu["wal_io_worker_cpu_pct"],
            "tokio_worker_cpu_sum_pct": tcpu["tokio_worker_cpu_sum_pct"],
            "ssd0_write_mib_s": m0["write_mib_s"],
            "ssd1_write_mib_s": m1["write_mib_s"],
            "ssd0_util_pct": m0["util_pct"],
            "ssd1_util_pct": m1["util_pct"],
            "ssd0_write_iops": m0["write_iops"],
            "ssd1_write_iops": m1["write_iops"],
            "ssd0_flush_iops": m0["flush_iops"],
            "ssd1_flush_iops": m1["flush_iops"],
            "agg_write_mib_s": agg_mib_s,
            "agg_write_iops": agg_iops,
            "agg_bytes_per_op": agg_bytes_per_op,
            "agg_iops_per_op": agg_iops_per_op,
        }
        if gate_diag is not None:
            for field in DIAG_FIELDS:
                out_row[field] = int(gate_diag[field])
        return out_row, phase_rows
    finally:
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        shutil.rmtree(run_dir0, ignore_errors=True)
        shutil.rmtree(run_dir1, ignore_errors=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-url", required=True)
    parser.add_argument("--sha", required=True)
    parser.add_argument("--patch-path", required=True)
    parser.add_argument("--expected-patch-sha", required=True)
    args = parser.parse_args()

    # Refuse to overwrite an existing results directory so failed retries cannot discard prior data.
    if RESULTS_DIR.exists():
        raise RuntimeError(f"Refusing to overwrite existing RESULTS_DIR: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=False)

    ssd0_src, ssd0_dev, ssd0_st_dev = verify_mount(SSD0_MOUNT)
    ssd1_src, ssd1_dev, ssd1_st_dev = verify_mount(SSD1_MOUNT)
    if ssd0_st_dev == ssd1_st_dev or ssd0_dev == ssd1_dev:
        raise RuntimeError("ssd0 and ssd1 must be distinct NVMe devices and filesystems")

    host_meta = {
        "platform": platform.platform(),
        "kernel": platform.release(),
        "cpu_count": os.cpu_count(),
        "ssd0": {"source": ssd0_src, "device": ssd0_dev, "st_dev": ssd0_st_dev},
        "ssd1": {"source": ssd1_src, "device": ssd1_dev, "st_dev": ssd1_st_dev},
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

    print("Running upfront fio SSD symmetry gate...", flush=True)
    fio_summary = check_fio_symmetry(
        run_fio(SSD0_MOUNT, "ssd0"),
        run_fio(SSD1_MOUNT, "ssd1"),
    )
    (RESULTS_DIR / "fio_summary.json").write_text(json.dumps(fio_summary, indent=2) + "\n")
    print(f"FIO_SUMMARY {json.dumps(fio_summary)}", flush=True)
    if not fio_summary["symmetric"]:
        remote_exit = {
            "failed": True,
            "runs_started": 0,
            "error": "fio SSD symmetry gate failed",
        }
        (RESULTS_DIR / "remote-exit.json").write_text(json.dumps(remote_exit, indent=2) + "\n")
        print("ERROR: SSD symmetry gate failed before building or running matrix.", file=sys.stderr, flush=True)
        sys.exit(2)

    patch_path = Path(args.patch_path).resolve(strict=True)
    builds = {
        "release_main": build_one(
            args.repo_url, "release_main", args.sha, "no-default-features", patch_path, args.expected_patch_sha
        ),
        "bench_main": build_one(
            args.repo_url, "bench_main", args.sha, "bench", patch_path, args.expected_patch_sha
        ),
    }
    (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

    runs_started = 0
    formal_rows: list[dict] = []
    diag_rows: list[dict] = []
    formal_phase_rows: list[dict] = []
    diag_phase_rows: list[dict] = []
    failed = False
    error_message = None
    try:
        for idx, row in enumerate(plan, start=1):
            runs_started += 1
            print(f"[{idx}/{len(plan)}] START {row['run_id']} ({row['kind']}/{row['mode']})", flush=True)
            result_row, phase_rows = execute_run(
                row, builds[row["build_key"]], ssd0_dev, ssd1_dev, ssd0_st_dev, ssd1_st_dev
            )
            if row["kind"] == "formal":
                formal_rows.append(result_row)
                formal_phase_rows.extend(phase_rows)
            else:
                diag_rows.append(result_row)
                diag_phase_rows.extend(phase_rows)
            extra = ""
            if row["kind"] == "diagnostic":
                extra = (
                    f" starts={result_row['hold_starts']}"
                    f" enter={result_row['hysteresis_enter_high']}"
                    f" exit={result_row['hysteresis_exit_high']}"
                    f" armed={result_row['hysteresis_exit_armed']}"
                    f" cancel={result_row['hysteresis_exit_cancelled']}"
                )
            print(
                f"[{idx}/{len(plan)}] OK {row['run_id']} tps={result_row['ops_per_sec']} "
                f"cpu={result_row['process_cpu_us_per_op']}us wcpu={result_row['worker_cpu_us_per_op']}us "
                f"p99={result_row['p99_ms']}ms b/op={result_row['agg_bytes_per_op']}{extra}",
                flush=True,
            )
    except Exception as exc:
        failed = True
        error_message = str(exc)
        raise
    finally:
        for name, data in (
            ("runs.csv", formal_rows),
            ("diag_runs.csv", diag_rows),
            ("dynamic_phases.csv", formal_phase_rows),
            ("diag_dynamic_phases.csv", diag_phase_rows),
        ):
            if data:
                with (RESULTS_DIR / name).open("w", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=list(data[0].keys()))
                    writer.writeheader()
                    writer.writerows(data)
        completed = len(formal_rows) + len(diag_rows)
        summary = {
            "complete": (not failed) and completed == len(plan),
            "planned_runs": len(plan),
            "completed_runs": completed,
            "formal_runs": len(formal_rows),
            "diagnostic_runs": len(diag_rows),
            "formal_phase_rows": len(formal_phase_rows),
            "diagnostic_phase_rows": len(diag_phase_rows),
            "sha": args.sha,
            "source_patch_sha256": args.expected_patch_sha,
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        (RESULTS_DIR / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        remote_exit = {
            "failed": failed,
            "runs_started": runs_started,
            "error": error_message,
        }
        (RESULTS_DIR / "remote-exit.json").write_text(json.dumps(remote_exit, indent=2) + "\n")


if __name__ == "__main__":
    main()
