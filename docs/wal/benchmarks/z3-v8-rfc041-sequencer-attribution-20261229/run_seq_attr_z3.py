#!/usr/bin/env python3
"""RFC 041 Z3 4-mode Sequencer critical-section attribution experiment (64 runs)."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import platform
import re
import shutil
import statistics
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

MOUNT_POINT = Path("/mnt/test-ssd")
DB_ROOT = MOUNT_POINT / "work" / "dbs"

BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_DIR = BOOT_WORK_DIR / "repo"
RESULTS_DIR = Path.home() / "bench-results" / "seq-attr-z3"

SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
VALUE_SIZE = 1024
TOKIO_THREADS = 12
MEASUREMENT_SECS = 2
WARMUP_SECS = 0
LATENCY_SAMPLE_EVERY = 10
ATTR_SAMPLE_EVERY = 256

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
EXPECTED_CPUS = frozenset(range(16))

ARMS = {
    "A": {
        "lanes": 1,
        "w_per_lane": 512,
        "w_total": 512,
        "p_total": 4,
        "expected_flags": 1,
        "expected_budget": 5 * SEGMENT_BYTES,
        "base_env": {
            "TOYKV_WAL_V8_LANES": "1",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "512",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "4",
        },
    },
    "B": {
        "lanes": 2,
        "w_per_lane": 256,
        "w_total": 512,
        "p_total": 4,
        "expected_flags": 3,
        "expected_budget": 10 * SEGMENT_BYTES,
        "base_env": {
            "TOYKV_WAL_V8_LANES": "2",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "256",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "4",
        },
    },
    "E": {
        "lanes": 4,
        "w_per_lane": 256,
        "w_total": 1024,
        "p_total": 6,
        "expected_flags": 3,
        "expected_budget": 20 * SEGMENT_BYTES,
        "base_env": {
            "TOYKV_WAL_V8_LANES": "4",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "256",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "6",
        },
    },
}

MODES = {
    "release": {
        "build": "release",
        "sample_every": None,
        "extra_env": {},
    },
    "bench_off": {
        "build": "bench",
        "sample_every": None,
        "extra_env": {
            "TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS": "0",
        },
    },
    "outer_only": {
        "build": "bench",
        "sample_every": ATTR_SAMPLE_EVERY,
        "extra_env": {
            "TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS": "0",
            "TOYKV_BENCH_V8_SEQ_DIAG_OUTER_ONLY": "1",
        },
    },
    "full_attr": {
        "build": "bench",
        "sample_every": ATTR_SAMPLE_EVERY,
        "extra_env": {
            "TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS": "0",
            "TOYKV_BENCH_V8_SEQ_DIAG_OUTER_ONLY": "0",
        },
    },
}

C1024_MODE_ORDERS = [
    ["release", "bench_off", "outer_only", "full_attr"],
    ["bench_off", "outer_only", "full_attr", "release"],
    ["outer_only", "full_attr", "release", "bench_off"],
    ["full_attr", "release", "bench_off", "outer_only"],
]
C1024_ARMS = ["A", "B", "E"]

C2048_MODE_ORDERS = [
    ["release", "bench_off", "outer_only", "full_attr"],
    ["full_attr", "outer_only", "bench_off", "release"],
]
C2048_ARMS = ["B", "E"]

INNER_SUBSTAGE_FIELDS = [
    "commit_setup_wall_ns",
    "commit_setup_cpu_ns",
    "commit_setup_check_routable_wall_ns",
    "commit_setup_check_routable_cpu_ns",
    "commit_setup_recorded_at_wall_ns",
    "commit_setup_recorded_at_cpu_ns",
    "commit_setup_reserve_ts_wall_ns",
    "commit_setup_reserve_ts_cpu_ns",
    "admission_wall_ns",
    "admission_cpu_ns",
    "admit_reserve_resources_wall_ns",
    "admit_reserve_resources_cpu_ns",
    "admit_data_buffer_acquire_wall_ns",
    "admit_data_buffer_acquire_cpu_ns",
    "admit_coordinator_enter_and_alloc_lock_wall_ns",
    "admit_coordinator_enter_and_alloc_lock_cpu_ns",
    "admit_deferred_alloc_wall_ns",
    "admit_deferred_alloc_cpu_ns",
    "admit_register_callback_wall_ns",
    "admit_register_callback_cpu_ns",
    "admit_ticket_publish_and_signal_wall_ns",
    "admit_ticket_publish_and_signal_cpu_ns",
    "admit_state_drop_wall_ns",
    "admit_state_drop_cpu_ns",
    "admit_ticket_resources_wall_ns",
    "admit_ticket_resources_cpu_ns",
    "admit_frame_job_construct_wall_ns",
    "admit_frame_job_construct_cpu_ns",
    "admit_wal_finish_wall_ns",
    "admit_wal_finish_cpu_ns",
    "frame_finish_wall_ns",
    "frame_finish_cpu_ns",
]

ALL_TIMING_FIELDS = [
    "sequencer_wait_wall_ns",
    "sequencer_wait_cpu_ns",
    "sequencer_hold_wall_ns",
    "sequencer_hold_cpu_ns",
    *INNER_SUBSTAGE_FIELDS,
    "v8_logical_encode_wall_ns",
    "v8_logical_encode_cpu_ns",
    "v8_digest_ready_wall_ns",
    "v8_digest_ready_cpu_ns",
    "v8_frame_encode_wall_ns",
    "v8_frame_encode_cpu_ns",
    "v8_frames_ready_submit_wall_ns",
    "v8_frames_ready_submit_cpu_ns",
    "producer_total_wall_ns",
    "producer_total_cpu_ns",
]

COMMIT_SETUP_CHILDREN = [
    "commit_setup_check_routable",
    "commit_setup_recorded_at",
    "commit_setup_reserve_ts",
]

ADMISSION_CHILDREN = [
    "admit_reserve_resources",
    "admit_data_buffer_acquire",
    "admit_coordinator_enter_and_alloc_lock",
    "admit_deferred_alloc",
    "admit_register_callback",
    "admit_ticket_publish_and_signal",
    "admit_state_drop",
    "admit_ticket_resources",
    "admit_frame_job_construct",
    "admit_wal_finish",
]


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


def resolve_single_nvme() -> tuple[str, str]:
    mount_src = run_cmd(["findmnt", "-no", "SOURCE", str(MOUNT_POINT)], capture=True).stdout.strip()
    if not mount_src.startswith("/dev/"):
        raise RuntimeError(f"Unexpected mount source for {MOUNT_POINT}: {mount_src!r}")
    resolved = Path(mount_src).resolve(strict=True)
    dev = resolved.name
    if dev.startswith("md") or dev.startswith("dm-"):
        raise RuntimeError(f"Refusing RAID/DM device {resolved} for single-NVMe run")
    match = re.fullmatch(r"(nvme[0-9]+n[0-9]+)(?:p[0-9]+)?", dev)
    if not match or not (Path("/sys/block") / match[1]).is_dir():
        raise RuntimeError(f"Expected a single NVMe namespace, found {dev!r}")
    fs, opts = run_cmd(
        ["findmnt", "-no", "FSTYPE,OPTIONS", str(MOUNT_POINT)], capture=True
    ).stdout.split()
    if fs != "ext4" or "noatime" not in opts.split(","):
        raise RuntimeError(f"Expected ext4 with noatime, found fstype={fs!r} opts={opts!r}")
    return mount_src, match[1]


def read_diskstats(dev: str) -> dict[str, int]:
    for line in Path("/proc/diskstats").read_text().splitlines():
        parts = line.split()
        if len(parts) >= 14 and parts[2] == dev:
            return {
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
    raise RuntimeError(f"Device missing in /proc/diskstats: {dev}")


def diff_diskstats(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    return {k: after[k] - before[k] for k in before}


def compute_storage_metrics(delta: dict[str, int] | None, dt_s: float | None) -> dict:
    empty = {
        "sample_dt_s": None,
        "write_mib_s": None,
        "write_iops": None,
        "avg_qd": None,
        "write_await_ms": None,
        "flush_iops": None,
        "flush_await_ms": None,
        "util_pct": None,
    }
    if not delta or dt_s is None or dt_s <= 0.05:
        return empty
    writes = delta["writes_completed"]
    sectors = delta["sectors_written"]
    write_ticks = delta["write_ticks"]
    io_ms = delta["io_ms"]
    weighted_ms = delta["weighted_io_ms"]
    flushes = delta["flushes_completed"]
    flush_ticks = delta["flush_ticks"]
    dt_ms = dt_s * 1000.0
    return {
        "sample_dt_s": round(dt_s, 4),
        "write_mib_s": round((sectors * 512.0) / (1024.0 * 1024.0) / dt_s, 2),
        "write_iops": round(writes / dt_s, 1),
        "avg_qd": round(weighted_ms / dt_ms, 3),
        "write_await_ms": round(write_ticks / writes, 3) if writes > 0 else None,
        "flush_iops": round(flushes / dt_s, 1),
        "flush_await_ms": round(flush_ticks / flushes, 3) if flushes > 0 else None,
        "util_pct": round(100.0 * io_ms / dt_ms, 2),
    }


def verify_device_idle(dev: str, *, quiet_s: float = 1.0, timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    prev = read_diskstats(dev)
    quiet_start = None
    while time.time() < deadline:
        time.sleep(0.25)
        cur = read_diskstats(dev)
        idle = (
            cur["io_in_progress"] == 0
            and cur["writes_completed"] == prev["writes_completed"]
            and cur["reads_completed"] == prev["reads_completed"]
        )
        if idle:
            if quiet_start is None:
                quiet_start = time.time()
            if time.time() - quiet_start >= quiet_s:
                return
        else:
            quiet_start = None
        prev = cur
    raise RuntimeError(f"Device {dev} did not become idle within {timeout_s}s")


def collect_host_metadata(head_sha: str, mount_src: str, nvme_dev: str) -> dict:
    def cmd_out(cmd):
        return run_cmd(cmd, capture=True, check=False).stdout.strip()

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpu_count": os.cpu_count(),
        "cpu_model": cmd_out(
            ["bash", "-c", "lscpu | sed -n 's/^Model name:[[:space:]]*//p' | head -n1"]
        ),
        "mem_total_kib": cmd_out(["bash", "-c", "awk '/MemTotal/ {print $2}' /proc/meminfo"]),
        "mount_point": str(MOUNT_POINT),
        "mount_source": mount_src,
        "nvme_device": nvme_dev,
        "mount_opts": cmd_out(["findmnt", "-no", "SOURCE,FSTYPE,OPTIONS", str(MOUNT_POINT)]),
        "head_sha": head_sha,
        "source_patch_sha256": None,
        "default_rustc_version": cmd_out(["rustc", "--version"]),
        "cargo_version": cmd_out(["cargo", "--version"]),
    }


def prepare_checkout(sha: str) -> None:
    BOOT_WORK_DIR.mkdir(parents=True, exist_ok=True)
    if not (REPO_DIR / ".git").exists():
        run_cmd(["git", "clone", "https://github.com/ben1009/toy-kv-engine.git", str(REPO_DIR)])
    run_cmd(["git", "-C", str(REPO_DIR), "fetch", "origin", sha], check=False)
    run_cmd(["git", "-C", str(REPO_DIR), "checkout", "--detach", sha])
    head = run_cmd(["git", "-C", str(REPO_DIR), "rev-parse", "HEAD"], capture=True).stdout.strip()
    if head != sha:
        raise RuntimeError(f"HEAD mismatch: got {head}, expected {sha}")
    dirty = run_cmd(
        ["git", "-C", str(REPO_DIR), "status", "--porcelain", "--untracked-files=all"],
        capture=True,
    ).stdout.strip()
    if dirty:
        raise RuntimeError(f"Dirty checkout: {REPO_DIR}")


def build_binary(
    sha: str,
    label: str,
    feature_args: list[str],
    target_dir: Path,
    cargo_env: dict[str, str],
) -> tuple[Path, str, float]:
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    bin_path = BIN_DIR / f"write-perf-{label}-{sha[:8]}"
    t0 = time.time()
    print(f"Building {bin_path.name} ({' '.join(feature_args)} --locked --release)...", flush=True)
    run_cmd(
        [
            "cargo",
            "build",
            "--locked",
            "--release",
            *feature_args,
            "--bin",
            "write-perf",
        ],
        cwd=REPO_DIR,
        env={**cargo_env, "CARGO_TARGET_DIR": str(target_dir)},
    )
    shutil.copy2(target_dir / "release" / "write-perf", bin_path)
    build_s = round(time.time() - t0, 2)
    digest = sha256_file(bin_path)
    print(f"Built {bin_path.name} in {build_s}s (sha256={digest[:12]})", flush=True)
    return bin_path, digest, build_s


def proc_alive_not_zombie(pid: int) -> bool:
    try:
        return os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None
    except ChildProcessError:
        return False


def terminate_and_reap(proc: subprocess.Popen | None) -> None:
    if proc is None:
        return
    try:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
    except OSError:
        pass


def snapshot_proc_threads(pid: int):
    ts = time.monotonic()
    out = {}
    task_dir = Path(f"/proc/{pid}/task")
    if not task_dir.is_dir():
        return ts, out
    for tdir in task_dir.iterdir():
        try:
            tid = int(tdir.name)
            comm = (tdir / "comm").read_text().strip()
            stat_txt = (tdir / "stat").read_text()
            r = stat_txt.rfind(")")
            fields = stat_txt[r + 2 :].split()
            out[tid] = (comm, int(fields[11]) + int(fields[12]))
        except (OSError, ValueError, IndexError):
            continue
    return ts, out


def compute_thread_stats(s0, s1) -> dict:
    t0, d0 = s0
    t1, d1 = s1
    dt = t1 - t0
    if dt <= 0.05 or not d0 or not d1:
        return {"sample_ok": False, "sample_dt_s": round(dt, 4), "cpu_sample_incomplete": True}
    wal_worker_pct = 0.0
    wal_worker_pcts = []
    tokio_pcts = []
    total_pct = 0.0
    per_tid = []
    for tid, (comm, ticks1) in d1.items():
        ticks0 = d0[tid][1] if tid in d0 else 0
        dticks = ticks1 - ticks0
        if dticks < 0:
            continue
        pct = 100.0 * (dticks / (CLK_TCK * dt))
        total_pct += pct
        if "wal-io-worker" in comm:
            wal_worker_pct += pct
            wal_worker_pcts.append(round(pct, 2))
        elif any(comm.startswith(p) for p in TOKIO_PREFIXES):
            tokio_pcts.append(pct)
        if pct >= 1.0:
            per_tid.append({"tid": tid, "comm": comm, "cpu_pct": round(pct, 2)})
    per_tid.sort(key=lambda x: x["cpu_pct"], reverse=True)
    exited = [(tid, comm) for tid, (comm, _) in d0.items() if tid not in d1]
    return {
        "sample_ok": True,
        "sample_dt_s": round(dt, 4),
        "wal_io_worker_cpu_pct": round(wal_worker_pct, 2),
        "wal_io_worker_count": len(wal_worker_pcts),
        "wal_io_worker_cpu_per_thread_pct": sorted(wal_worker_pcts, reverse=True),
        "tokio_worker_cpu_sum_pct": round(sum(tokio_pcts), 2),
        "tokio_worker_cpu_max_pct": round(max(tokio_pcts), 2) if tokio_pcts else 0.0,
        "tokio_worker_count": len(tokio_pcts),
        "all_threads_cpu_sum_pct": round(total_pct, 2),
        "exited_thread_count": len(exited),
        "cpu_sample_incomplete": len(exited) > 0 or len(wal_worker_pcts) == 0,
        "top_threads": per_tid[:12],
    }


def pin_cpus() -> list[int]:
    os.sched_setaffinity(0, EXPECTED_CPUS)
    actual = os.sched_getaffinity(0)
    if actual != EXPECTED_CPUS:
        raise RuntimeError(
            f"Unexpected CPU affinity: expected {sorted(EXPECTED_CPUS)}, got {sorted(actual)}"
        )
    return sorted(actual)


def run_cmd_with_rusage(
    cmd,
    *,
    env,
    dev: str,
    stdout_path: Path,
    stderr_path: Path,
    sample_start_s: float,
    sample_end_s: float,
):
    t_start = time.monotonic()
    win_ds0 = win_ds1 = None
    win_t0 = win_t1 = None
    proc = None
    reaped = False
    try:
        with stdout_path.open("w") as out_f, stderr_path.open("w") as err_f:
            proc = subprocess.Popen(cmd, env=env, stdout=out_f, stderr=err_f, preexec_fn=pin_cpus)
            s0 = s1 = None
            while proc_alive_not_zombie(proc.pid):
                now = time.monotonic()
                if s0 is None and now >= t_start + sample_start_s:
                    cand = snapshot_proc_threads(proc.pid)
                    if cand[1]:
                        s0 = cand
                        win_t0 = time.monotonic()
                        win_ds0 = read_diskstats(dev)
                elif s0 is not None and now >= t_start + sample_end_s:
                    cand = snapshot_proc_threads(proc.pid)
                    if cand[1]:
                        s1 = cand
                        win_t1 = time.monotonic()
                        win_ds1 = read_diskstats(dev)
                    break
                time.sleep(0.05)
            t_stats = (
                compute_thread_stats(s0, s1)
                if (s0 is not None and s1 is not None)
                else {"sample_ok": False, "cpu_sample_incomplete": True}
            )
            win_delta = (
                diff_diskstats(win_ds0, win_ds1)
                if (win_ds0 is not None and win_ds1 is not None)
                else None
            )
            win_dt_s = (win_t1 - win_t0) if (win_t0 is not None and win_t1 is not None) else None
            _, status, rusage = os.wait4(proc.pid, 0)
            reaped = True
            rc = os.waitstatus_to_exitcode(status)
        return (
            rc,
            int(rusage.ru_maxrss),
            round(time.monotonic() - t_start, 4),
            t_stats,
            win_delta,
            win_dt_s,
        )
    finally:
        if not reaped:
            terminate_and_reap(proc)


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    if start < 0:
        raise RuntimeError(f"No JSON object found in stdout: {text[-400:]!r}")
    return json.loads(text[start:])


def percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    pos = (len(sorted_vals) - 1) * (p / 100.0)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(sorted_vals[lo])
    frac = pos - lo
    return float(sorted_vals[lo]) * (1.0 - frac) + float(sorted_vals[hi]) * frac


def summarize_values(values: list[float]) -> dict:
    if not values:
        return {"count": 0, "mean": None, "p50": None, "p90": None, "p99": None, "min": None, "max": None}
    s = sorted(float(v) for v in values)
    return {
        "count": len(s),
        "mean": round(statistics.fmean(s), 2),
        "p50": round(percentile(s, 50), 2),
        "p90": round(percentile(s, 90), 2),
        "p99": round(percentile(s, 99), 2),
        "min": round(s[0], 2),
        "max": round(s[-1], 2),
    }


def make_plan_entry(idx: int, conc: int, round_idx: int, arm: str, mode: str) -> dict:
    aspec = ARMS[arm]
    mspec = MODES[mode]
    run_id = f"c{conc}_{arm}_r{round_idx}_{mode}"
    toykv_env = {**aspec["base_env"], **mspec["extra_env"]}
    return {
        "index": idx,
        "run_id": run_id,
        "cell": f"c{conc}",
        "writers": conc,
        "round": round_idx,
        "arm": arm,
        "mode": mode,
        "build": mspec["build"],
        "sample_every": mspec["sample_every"],
        "lanes": aspec["lanes"],
        "w_per_lane": aspec["w_per_lane"],
        "w_total": aspec["w_total"],
        "p_total": aspec["p_total"],
        "expected_flags": aspec["expected_flags"],
        "expected_budget": aspec["expected_budget"],
        "value_size": VALUE_SIZE,
        "tokio_threads": TOKIO_THREADS,
        "segment_bytes": SEGMENT_BYTES,
        "target_sst_size": TARGET_SST_SIZE,
        "warmup_secs": WARMUP_SECS,
        "measurement_secs": MEASUREMENT_SECS,
        "toykv_env": toykv_env,
    }


def build_plan() -> list[dict]:
    plan: list[dict] = []
    idx = 0
    for round_idx, mode_order in enumerate(C1024_MODE_ORDERS, start=1):
        for arm in C1024_ARMS:
            for mode in mode_order:
                idx += 1
                plan.append(make_plan_entry(idx, 1024, round_idx, arm, mode))
    for round_idx, mode_order in enumerate(C2048_MODE_ORDERS, start=1):
        for arm in C2048_ARMS:
            for mode in mode_order:
                idx += 1
                plan.append(make_plan_entry(idx, 2048, round_idx, arm, mode))
    return plan


def write_runs_csv(rows: list[dict]) -> None:
    if not rows:
        return
    with (RESULTS_DIR / "runs.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def build_attribution_summary(rows: list[dict], sample_buckets: dict[tuple[str, str, str], dict]) -> dict:
    groups: dict[str, dict] = {}
    row_groups: dict[tuple[str, str, str], list[dict]] = {}
    for row in rows:
        key = (row["cell"], row["arm"], row["mode"])
        row_groups.setdefault(key, []).append(row)

    for (cell, arm, mode), grp_rows in sorted(row_groups.items()):
        gkey = f"{cell}_{arm}_{mode}"
        tps_vals = [r["ops_per_sec"] for r in grp_rows]
        p50_vals = [r["p50_ms"] for r in grp_rows if r["p50_ms"] is not None]
        p99_vals = [r["p99_ms"] for r in grp_rows if r["p99_ms"] is not None]
        p999_vals = [r["p999_ms"] for r in grp_rows if r["p999_ms"] is not None]
        cpu_op_vals = [r["process_cpu_us_per_op"] for r in grp_rows if r["process_cpu_us_per_op"] != ""]
        worker_cpu_vals = [r["wal_io_worker_cpu_pct"] for r in grp_rows if r["wal_io_worker_cpu_pct"] != ""]
        tokio_cpu_vals = [r["tokio_worker_cpu_sum_pct"] for r in grp_rows if r["tokio_worker_cpu_sum_pct"] != ""]
        rss_vals = [r["peak_rss_mib"] for r in grp_rows]
        w_mib_vals = [r["nvme_write_mib_s"] for r in grp_rows if r["nvme_write_mib_s"] is not None]
        w_iops_vals = [r["nvme_write_iops"] for r in grp_rows if r["nvme_write_iops"] is not None]
        w_await_vals = [r["nvme_write_await_ms"] for r in grp_rows if r["nvme_write_await_ms"] is not None]
        util_vals = [r["nvme_util_pct"] for r in grp_rows if r["nvme_util_pct"] is not None]

        entry: dict = {
            "cell": cell,
            "arm": arm,
            "mode": mode,
            "runs": len(grp_rows),
            "tps_mean": round(statistics.fmean(tps_vals), 2),
            "tps_min": round(min(tps_vals), 2),
            "tps_max": round(max(tps_vals), 2),
            "p50_ms_mean": round(statistics.fmean(p50_vals), 3) if p50_vals else None,
            "p99_ms_mean": round(statistics.fmean(p99_vals), 3) if p99_vals else None,
            "p999_ms_mean": round(statistics.fmean(p999_vals), 3) if p999_vals else None,
            "process_cpu_us_per_op_mean": round(statistics.fmean(cpu_op_vals), 3) if cpu_op_vals else None,
            "wal_io_worker_cpu_pct_mean": round(statistics.fmean(worker_cpu_vals), 2) if worker_cpu_vals else None,
            "tokio_worker_cpu_sum_pct_mean": round(statistics.fmean(tokio_cpu_vals), 2) if tokio_cpu_vals else None,
            "peak_rss_mib_mean": round(statistics.fmean(rss_vals), 2),
            "nvme_write_mib_s_mean": round(statistics.fmean(w_mib_vals), 2) if w_mib_vals else None,
            "nvme_write_iops_mean": round(statistics.fmean(w_iops_vals), 1) if w_iops_vals else None,
            "nvme_write_await_ms_mean": round(statistics.fmean(w_await_vals), 3) if w_await_vals else None,
            "nvme_util_pct_mean": round(statistics.fmean(util_vals), 2) if util_vals else None,
        }

        bucket = sample_buckets.get((cell, arm, mode))
        if bucket:
            samples = bucket["samples"]
            entry["attribution"] = {
                "operations_seen_total": bucket["operations_seen"],
                "selected_samples_total": bucket["selected_samples"],
                "recorded_samples_total": len(samples),
                "dropped_producer_samples_total": bucket["dropped_producer"],
                "dropped_thread_samples_total": bucket["dropped_thread"],
                "incomplete_samples_total": sum(1 for s in samples if not s.get("completed", False)),
                "combiner_delegate_samples_total": sum(
                    1 for s in samples if s.get("admitted_by_combiner_delegate", False)
                ),
                "fields_ns": {
                    field: summarize_values([s.get(field, 0) for s in samples])
                    for field in ALL_TIMING_FIELDS
                },
                "residuals_ns": {
                    "sequencer_hold_unattributed_wall_ns": summarize_values(
                        [
                            max(
                                0,
                                s.get("sequencer_hold_wall_ns", 0)
                                - s.get("commit_setup_wall_ns", 0)
                                - s.get("admission_wall_ns", 0),
                            )
                            for s in samples
                        ]
                    ),
                    "sequencer_hold_unattributed_cpu_ns": summarize_values(
                        [
                            max(
                                0,
                                s.get("sequencer_hold_cpu_ns", 0)
                                - s.get("commit_setup_cpu_ns", 0)
                                - s.get("admission_cpu_ns", 0),
                            )
                            for s in samples
                        ]
                    ),
                    "commit_setup_unattributed_wall_ns": summarize_values(
                        [
                            max(
                                0,
                                s.get("commit_setup_wall_ns", 0)
                                - sum(s.get(f"{c}_wall_ns", 0) for c in COMMIT_SETUP_CHILDREN),
                            )
                            for s in samples
                        ]
                    ),
                    "commit_setup_unattributed_cpu_ns": summarize_values(
                        [
                            max(
                                0,
                                s.get("commit_setup_cpu_ns", 0)
                                - sum(s.get(f"{c}_cpu_ns", 0) for c in COMMIT_SETUP_CHILDREN),
                            )
                            for s in samples
                        ]
                    ),
                    "admission_unattributed_wall_ns": summarize_values(
                        [
                            max(
                                0,
                                s.get("admission_wall_ns", 0)
                                - sum(s.get(f"{c}_wall_ns", 0) for c in ADMISSION_CHILDREN),
                            )
                            for s in samples
                        ]
                    ),
                    "admission_unattributed_cpu_ns": summarize_values(
                        [
                            max(
                                0,
                                s.get("admission_cpu_ns", 0)
                                - sum(s.get(f"{c}_cpu_ns", 0) for c in ADMISSION_CHILDREN),
                            )
                            for s in samples
                        ]
                    ),
                },
            }
        groups[gkey] = entry

    return {"groups": groups}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--head-sha", required=True)
    args = parser.parse_args()
    head_sha = args.head_sha.strip()
    if not re.fullmatch(r"[0-9a-f]{40}", head_sha):
        raise RuntimeError(f"Expected 40-char lowercase head SHA, got {head_sha!r}")

    effective_cpus = pin_cpus()
    mount_src, nvme_dev = resolve_single_nvme()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / "runs").mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    cargo_env = dict(os.environ)
    cargo_bin = str(Path.home() / ".cargo" / "bin")
    if cargo_bin not in cargo_env.get("PATH", ""):
        cargo_env["PATH"] = f"{cargo_bin}:{cargo_env.get('PATH', '')}"

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")
    host_meta = collect_host_metadata(head_sha, mount_src, nvme_dev)
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    failed = False
    error_message: str | None = None
    rows: list[dict] = []
    sample_buckets: dict[tuple[str, str, str], dict] = {}
    runs_started = 0
    runs_completed = 0

    try:
        prepare_checkout(head_sha)
        builds = {}
        for label, feature_args in (
            ("release", ["--no-default-features"]),
            ("bench", ["--features", "bench"]),
        ):
            target_dir = BOOT_WORK_DIR / f"target-{label}"
            bpath, bsha, build_secs = build_binary(
                head_sha, label, feature_args, target_dir, cargo_env
            )
            builds[label] = {
                "sha": head_sha,
                "path": str(bpath),
                "sha256": bsha,
                "build_secs": build_secs,
                "feature_args": feature_args,
                "source_patch_sha256": None,
            }
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

        base_env = {k: v for k, v in cargo_env.items() if not k.startswith("TOYKV_")}
        for entry in plan:
            run_id = entry["run_id"]
            run_dir = RESULTS_DIR / "runs" / run_id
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
                "--path",
                str(db_dir),
                "--no-cleanup",
                "--threads",
                str(entry["writers"]),
                "--value-size",
                str(entry["value_size"]),
                "--pitr",
                "--pitr-format",
                "v8",
                "--wal",
                "--wal-io-mode",
                "parallel",
                "--compaction",
                "none",
                "--memtable-limit",
                "8",
                "--pitr-max-segment-bytes",
                str(entry["segment_bytes"]),
                "--target-sst-size",
                str(entry["target_sst_size"]),
                "--latency-sample-every",
                str(LATENCY_SAMPLE_EVERY),
                "--output",
                "json",
                "--bench",
                "wal_async_point",
                "--tokio-threads",
                str(entry["tokio_threads"]),
                "--timed-steady",
                "--warmup-secs",
                str(entry["warmup_secs"]),
                "--measurement-secs",
                str(entry["measurement_secs"]),
            ]
            if entry["sample_every"] is not None:
                cmd.extend(["--wal-cpu-attribution-sample-every", str(entry["sample_every"])])

            os.sync()
            verify_device_idle(nvme_dev)
            ds_before = read_diskstats(nvme_dev)
            runs_started += 1
            print(
                f"[{entry['index']}/{len(plan)}] Starting {run_id} "
                f"(build={entry['build']} mode={entry['mode']} env={entry['toykv_env']})...",
                flush=True,
            )
            rc, peak_rss_kib, wall_s, t_stats, win_delta, win_dt_s = run_cmd_with_rusage(
                cmd,
                env={**base_env, **entry["toykv_env"]},
                dev=nvme_dev,
                stdout_path=run_dir / "stdout.json",
                stderr_path=run_dir / "stderr.log",
                sample_start_s=0.25,
                sample_end_s=1.85,
            )
            ds_after = read_diskstats(nvme_dev)
            disk_delta = diff_diskstats(ds_before, ds_after)
            storage_win = compute_storage_metrics(win_delta, win_dt_s)

            for p in (db_dir, repo_pitr_dir):
                if p.exists():
                    shutil.rmtree(p, ignore_errors=True)

            if rc != 0:
                stderr_tail = (run_dir / "stderr.log").read_text(errors="replace")[-800:]
                raise RuntimeError(f"Run {run_id} failed with rc={rc}: {stderr_tail}")

            result = extract_json_stdout((run_dir / "stdout.json").read_text())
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
                    raise RuntimeError(
                        f"{run_id}: expected {key}={expected!r}, got {params.get(key)!r}"
                    )

            attr = (res.get("wal_pipeline") or {}).get("wal_cpu_attribution")
            ops_seen = ""
            sel_samples = ""
            rec_samples = ""
            drop_prod = ""
            drop_thread = ""
            seq_hold_mean_ns = ""
            seq_wait_mean_ns = ""
            if entry["mode"] in ("outer_only", "full_attr"):
                if not attr:
                    raise RuntimeError(f"{run_id}: missing wal_pipeline.wal_cpu_attribution")
                if attr.get("sample_every") != ATTR_SAMPLE_EVERY:
                    raise RuntimeError(
                        f"{run_id}: expected sample_every={ATTR_SAMPLE_EVERY}, got {attr.get('sample_every')!r}"
                    )
                if not attr.get("thread_cpu_time_supported"):
                    raise RuntimeError(f"{run_id}: thread_cpu_time_supported is not true")
                samples = attr.get("producer_samples") or []
                if not samples:
                    raise RuntimeError(f"{run_id}: producer_samples is empty")
                if entry["mode"] == "outer_only":
                    for s in samples:
                        for field in INNER_SUBSTAGE_FIELDS:
                            val = s.get(field, 0)
                            if val != 0:
                                raise RuntimeError(
                                    f"{run_id}: outer_only sample had non-zero {field}={val}"
                                )
                else:
                    if not any(s.get("sequencer_hold_wall_ns", 0) > 0 for s in samples):
                        raise RuntimeError(f"{run_id}: full_attr had no positive sequencer_hold_wall_ns")
                    if not any(s.get("commit_setup_wall_ns", 0) > 0 for s in samples):
                        raise RuntimeError(f"{run_id}: full_attr had no positive commit_setup_wall_ns")
                    if not any(s.get("admission_wall_ns", 0) > 0 for s in samples):
                        raise RuntimeError(f"{run_id}: full_attr had no positive admission_wall_ns")

                ops_seen = attr.get("operations_seen", 0)
                sel_samples = attr.get("selected_producer_samples", 0)
                rec_samples = len(samples)
                drop_prod = attr.get("dropped_producer_samples", 0)
                drop_thread = attr.get("dropped_thread_samples", 0)
                seq_hold_mean_ns = round(
                    statistics.fmean(s.get("sequencer_hold_wall_ns", 0) for s in samples), 2
                )
                seq_wait_mean_ns = round(
                    statistics.fmean(s.get("sequencer_wait_wall_ns", 0) for s in samples), 2
                )

                bkey = (entry["cell"], entry["arm"], entry["mode"])
                bucket = sample_buckets.setdefault(
                    bkey,
                    {
                        "operations_seen": 0,
                        "selected_samples": 0,
                        "dropped_producer": 0,
                        "dropped_thread": 0,
                        "samples": [],
                    },
                )
                bucket["operations_seen"] += int(ops_seen)
                bucket["selected_samples"] += int(sel_samples)
                bucket["dropped_producer"] += int(drop_prod)
                bucket["dropped_thread"] += int(drop_thread)
                bucket["samples"].extend(samples)

            ops = res.get("ops") or 0
            cpu_ms = (res.get("process_cpu_user_ms") or 0.0) + (
                res.get("process_cpu_system_ms") or 0.0
            )
            cpu_us_per_op = (cpu_ms * 1000.0 / ops) if ops > 0 else None

            meta = {
                "run_id": run_id,
                "cell": entry["cell"],
                "writers": entry["writers"],
                "round": entry["round"],
                "arm": entry["arm"],
                "mode": entry["mode"],
                "build": entry["build"],
                "sample_every": entry["sample_every"],
                "lanes": entry["lanes"],
                "w_per_lane": entry["w_per_lane"],
                "w_total": entry["w_total"],
                "p_total": entry["p_total"],
                "expected_flags": entry["expected_flags"],
                "expected_budget": entry["expected_budget"],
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
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            row = {
                "run_id": run_id,
                "cell": entry["cell"],
                "writers": entry["writers"],
                "round": entry["round"],
                "arm": entry["arm"],
                "mode": entry["mode"],
                "build": entry["build"],
                "sample_every": "" if entry["sample_every"] is None else entry["sample_every"],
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
                "attr_operations_seen": ops_seen,
                "attr_selected_samples": sel_samples,
                "attr_recorded_samples": rec_samples,
                "attr_dropped_producer": drop_prod,
                "attr_dropped_thread": drop_thread,
                "attr_seq_hold_wall_mean_ns": seq_hold_mean_ns,
                "attr_seq_wait_wall_mean_ns": seq_wait_mean_ns,
            }
            rows.append(row)
            runs_completed += 1
            extra = (
                f" hold={seq_hold_mean_ns}ns wait={seq_wait_mean_ns}ns rec={rec_samples} drop={drop_prod}"
                if entry["mode"] in ("outer_only", "full_attr")
                else ""
            )
            print(
                f"  -> OK TPS={row['ops_per_sec']:,.1f} P99={row['p99_ms']}ms "
                f"cpu={row['process_cpu_us_per_op']}us/op "
                f"w={row['wal_io_worker_cpu_pct']}% t={row['tokio_worker_cpu_sum_pct']}%{extra}",
                flush=True,
            )

        write_runs_csv(rows)
        attr_summary = build_attribution_summary(rows, sample_buckets)
        (RESULTS_DIR / "attribution_summary.json").write_text(
            json.dumps(attr_summary, indent=2) + "\n"
        )
    except Exception as exc:
        failed = True
        error_message = f"{type(exc).__name__}: {exc}"
        print(f"ERROR: {error_message}", flush=True)
        write_runs_csv(rows)

    summary = {
        "complete": (not failed and runs_completed == len(plan)),
        "planned_runs": len(plan),
        "completed_runs": runs_completed,
        "head_sha": head_sha,
        "source_patch_sha256": None,
        "error": error_message,
    }
    (RESULTS_DIR / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    remote_exit = {
        "failed": failed,
        "runs_started": runs_started,
        "runs_completed": runs_completed,
        "error": error_message,
    }
    (RESULTS_DIR / "remote-exit.json").write_text(json.dumps(remote_exit, indent=2) + "\n")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
