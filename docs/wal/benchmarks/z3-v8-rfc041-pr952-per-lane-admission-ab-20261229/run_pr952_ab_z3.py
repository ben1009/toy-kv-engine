#!/usr/bin/env python3
"""RFC 041 Z3 paired A/B for PR #952 per-lane admission (L=2/4, W=1024, P=4, C1024, T=10/12, 40 runs)."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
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
RESULTS_DIR = Path("/mnt/test-ssd/results") / "lane952"

SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
VALUE_SIZE = 1024
WRITERS = 1024
LANE_COUNTS = (2, 4)
W_TOTAL = 1024
P_TOTAL = 4
EXPECTED_FLAGS = 3
CPU_SAMPLE_EVERY = 256
MEASUREMENT_SECS = 2
WARMUP_SECS = 0
LATENCY_SAMPLE_EVERY = 10
MUTEX_SAMPLE_EVERY = 64

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
EXPECTED_CPUS = frozenset(range(16))

STALE_OUTPUT_FILES = (
    "summary.json",
    "remote-exit.json",
    "runs.csv",
    "sweep_summary.json",
    "builds.json",
    "plan.json",
    "host-metadata.json",
)

TOKIO_THREADS_LIST = (10, 12)
RELEASE_ROUND_ORDERS = (
    (1, ("A", "B")),
    (2, ("B", "A")),
    (3, ("A", "B")),
    (4, ("B", "A")),
)
DIAG_ORDERS = (
    (10, ("A", "B")),
    (12, ("B", "A")),
)

TRACKED_LOCKS = (
    "mvcc_sequencer",
    "mvcc_publication",
    "resource_ledger",
    "resource_ledger_admission",
    "resource_ledger_retire",
    "v8_data_submission",
    "v8_coordinator_state_admission",
    "v8_frontier_allocator_admission",
)

LOCK_SUFFIXES = (
    "acq",
    "contended_pct",
    "est_wait_ms",
    "est_hold_ms",
    "est_hold_us_per_op",
    "wait_p50_ns",
    "wait_p95_ns",
    "wait_p99_ns",
    "hold_p50_ns",
    "hold_p95_ns",
    "hold_p99_ns",
)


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


def cleanup_stale_outputs() -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    for name in STALE_OUTPUT_FILES:
        path = RESULTS_DIR / name
        if path.exists():
            path.unlink()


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


def collect_host_metadata(
    base_sha: str, head_sha: str, mount_src: str, nvme_dev: str, cargo_env: dict[str, str]
) -> dict:
    def cmd_out(cmd):
        return run_cmd(cmd, env=cargo_env, capture=True, check=False).stdout.strip()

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
        "base_sha": base_sha,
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
    arm: str,
    sha: str,
    profile: str,
    feature_args: list[str],
    target_dir: Path,
    cargo_env: dict[str, str],
) -> tuple[Path, str, float]:
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    bin_path = BIN_DIR / f"write-perf-{arm}-{profile}-{sha[:8]}"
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
    tokio_active_count = 0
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
                tokio_active_count += 1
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
        "tokio_active_worker_count": tokio_active_count,
        "all_threads_cpu_sum_pct": round(total_pct, 2),
        "exited_thread_count": len(exited),
        "cpu_sample_incomplete": len(exited) > 0 or len(wal_worker_pcts) == 0,
        "top_threads": per_tid[:16],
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


def make_plan_entry(idx: int, suite: str, tokio_threads: int, round_idx: int, arm: str, lanes: int) -> dict:
    profile = "release" if suite == "release" else "bench"
    extra_env = {} if suite == "release" else {"TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS": "0"}
    run_id = f"{suite}_l{lanes}_t{tokio_threads}_r{round_idx}_{arm}"
    return {
        "index": idx,
        "suite": suite,
        "run_id": run_id,
        "cell": f"l{lanes}_t{tokio_threads}",
        "round": round_idx,
        "arm": arm,
        "profile": profile,
        "writers": WRITERS,
        "lanes": lanes,
        "w_per_lane": (W_TOTAL // lanes),
        "w_total": W_TOTAL,
        "p_total": P_TOTAL,
        "expected_flags": EXPECTED_FLAGS,
        "expected_budget": 5 * lanes * SEGMENT_BYTES,
        "value_size": VALUE_SIZE,
        "tokio_threads": tokio_threads,
        "segment_bytes": SEGMENT_BYTES,
        "target_sst_size": TARGET_SST_SIZE,
        "warmup_secs": WARMUP_SECS,
        "measurement_secs": MEASUREMENT_SECS,
        "mutex_sample_every": MUTEX_SAMPLE_EVERY if suite == "diag" else None,
        "toykv_env": {
            "TOYKV_WAL_V8_LANES": str(lanes),
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": str((W_TOTAL // lanes)),
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": str(P_TOTAL),
            **extra_env,
        },
    }


def build_plan() -> list[dict]:
    plan: list[dict] = []
    for round_idx, order in RELEASE_ROUND_ORDERS:
        for t in TOKIO_THREADS_LIST:
            for lanes in (LANE_COUNTS if round_idx in (1, 4) else LANE_COUNTS[::-1]):
                for arm in order:
                    plan.append(make_plan_entry(len(plan)+1, "release", t, round_idx, arm, lanes))
    for t, order in DIAG_ORDERS:
        for lanes in LANE_COUNTS:
            for arm in (order if lanes == 2 else order[::-1]):
                plan.append(make_plan_entry(len(plan)+1, "diag", t, 1, arm, lanes))
    return plan


def write_runs_csv(rows: list[dict]) -> None:
    if not rows:
        return
    with (RESULTS_DIR / "runs.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def pct_delta(a: float | None, b: float | None) -> float | None:
    if a is None or b is None or a == 0:
        return None
    return round((b / a - 1.0) * 100.0, 3)


def empty_lock_cols() -> dict[str, object]:
    out: dict[str, object] = {}
    for lock_name in TRACKED_LOCKS:
        for suffix in LOCK_SUFFIXES:
            out[f"lock_{lock_name}_{suffix}"] = ""
    return out


def extract_lock_cols(mld: dict, ops: int) -> dict[str, object]:
    out = empty_lock_cols()
    by_name = {entry.get("name"): entry for entry in mld.get("locks", [])}
    for lock_name in TRACKED_LOCKS:
        entry = by_name.get(lock_name)
        if not entry:
            continue
        sampled_acq = int(entry.get("sampled_acquisition_count") or 0)
        sampled_cont = int(entry.get("sampled_contended_count") or 0)
        est_wait_ns = int(entry.get("estimated_wait_ns_total") or 0)
        est_hold_ns = int(entry.get("estimated_hold_ns_total") or 0)
        out[f"lock_{lock_name}_acq"] = int(entry.get("acquisition_count") or 0)
        out[f"lock_{lock_name}_contended_pct"] = (
            round(100.0 * sampled_cont / sampled_acq, 3) if sampled_acq > 0 else ""
        )
        out[f"lock_{lock_name}_est_wait_ms"] = round(est_wait_ns / 1e6, 3)
        out[f"lock_{lock_name}_est_hold_ms"] = round(est_hold_ns / 1e6, 3)
        out[f"lock_{lock_name}_est_hold_us_per_op"] = (
            round(est_hold_ns / (1000.0 * ops), 3) if ops > 0 else ""
        )
        for field in (
            "wait_p50_ns",
            "wait_p95_ns",
            "wait_p99_ns",
            "hold_p50_ns",
            "hold_p95_ns",
            "hold_p99_ns",
        ):
            val = entry.get(field)
            out[f"lock_{lock_name}_{field}"] = "" if val is None else int(val)
    return out


def build_sweep_summary(rows: list[dict]) -> dict:
    groups: dict[str, dict] = {}
    row_groups: dict[tuple[str, str, str], list[dict]] = {}
    for row in rows:
        row_groups.setdefault((row["suite"], row["cell"], row["arm"]), []).append(row)

    def mean_of(grp, field):
        vals = [r[field] for r in grp if r.get(field) not in ("", None)]
        return round(statistics.fmean(vals), 3) if vals else None

    for (suite, cell, arm), grp in sorted(row_groups.items()):
        tps_vals = [r["ops_per_sec"] for r in grp]
        entry = {
            "suite": suite,
            "cell": cell,
            "arm": arm,
            "tokio_threads": grp[0]["tokio_threads"],
            "runs": len(grp),
            "tps_mean": round(statistics.fmean(tps_vals), 2),
            "tps_min": round(min(tps_vals), 2),
            "tps_max": round(max(tps_vals), 2),
            "p50_ms_mean": mean_of(grp, "p50_ms"),
            "p95_ms_mean": mean_of(grp, "p95_ms"),
            "p99_ms_mean": mean_of(grp, "p99_ms"),
            "p999_ms_mean": mean_of(grp, "p999_ms"),
            "max_ms_mean": mean_of(grp, "max_ms"),
            "process_cpu_us_per_op_mean": mean_of(grp, "process_cpu_us_per_op"),
            "voluntary_ctx_switches_mean": mean_of(grp, "voluntary_ctx_switches"),
            "involuntary_ctx_switches_mean": mean_of(grp, "involuntary_ctx_switches"),
            "wal_io_worker_cpu_pct_mean": mean_of(grp, "wal_io_worker_cpu_pct"),
            "tokio_worker_cpu_sum_pct_mean": mean_of(grp, "tokio_worker_cpu_sum_pct"),
            "tokio_worker_cpu_max_pct_mean": mean_of(grp, "tokio_worker_cpu_max_pct"),
            "all_threads_cpu_sum_pct_mean": mean_of(grp, "all_threads_cpu_sum_pct"),
            "peak_rss_mib_mean": mean_of(grp, "peak_rss_mib"),
            "nvme_write_mib_s_mean": mean_of(grp, "nvme_write_mib_s"),
            "nvme_write_iops_mean": mean_of(grp, "nvme_write_iops"),
            "nvme_write_bytes_per_op_mean": mean_of(grp, "nvme_write_bytes_per_op"),
            "nvme_avg_qd_mean": mean_of(grp, "nvme_avg_qd"),
            "nvme_write_await_ms_mean": mean_of(grp, "nvme_write_await_ms"),
            "nvme_util_pct_mean": mean_of(grp, "nvme_util_pct"),
        }
        if suite == "diag":
            r = grp[0]
            for f in (
                "sync_count",
                "commit_groups",
                "frontier_writes",
                "ops_per_sync",
                "fsync_per_1k_ops",
                "fdatasync_mean_us",
                "frontier_write_mean_us",
                "v8_credit_grant_batches",
                "v8_credit_grants",
                "v8_inflight_tickets_max",
                "v8_inflight_occ_mean_per_lane",
                "outstanding_write_sqes_max",
            ):
                entry[f] = r.get(f)
            locks_out: dict[str, dict] = {}
            for lock_name in TRACKED_LOCKS:
                locks_out[lock_name] = {
                    suffix: r.get(f"lock_{lock_name}_{suffix}") for suffix in LOCK_SUFFIXES
                }
            entry["locks"] = locks_out
            seq_hold = locks_out["mvcc_sequencer"]["est_hold_us_per_op"]
            coord_hold = locks_out["v8_coordinator_state_admission"]["est_hold_us_per_op"]
            entry["seq_minus_coord_us_per_op"] = (
                round(seq_hold - coord_hold, 3)
                if seq_hold not in ("", None) and coord_hold not in ("", None)
                else None
            )
        groups[f"{suite}_{cell}_{arm}"] = entry

    release_b_vs_a: dict[str, dict] = {}
    diag_b_vs_a: dict[str, dict] = {}
    for cell in sorted({r["cell"] for r in rows}):
        ga = groups.get(f"release_{cell}_A")
        gb = groups.get(f"release_{cell}_B")
        if ga and gb:
            by_rd_a = {r["round"]: r for r in rows if (r["suite"], r["cell"], r["arm"]) == ("release", cell, "A")}
            by_rd_b = {r["round"]: r for r in rows if (r["suite"], r["cell"], r["arm"]) == ("release", cell, "B")}
            common = sorted(set(by_rd_a) & set(by_rd_b))
            tps_wins = sum(1 for rd in common if by_rd_b[rd]["ops_per_sec"] > by_rd_a[rd]["ops_per_sec"])
            p99_wins = sum(1 for rd in common if by_rd_b[rd]["p99_ms"] < by_rd_a[rd]["p99_ms"])
            release_b_vs_a[cell] = {
                "pairs": len(common),
                "tps_delta_pct": pct_delta(ga["tps_mean"], gb["tps_mean"]),
                "tps_wins": tps_wins,
                "p99_delta_pct": pct_delta(ga["p99_ms_mean"], gb["p99_ms_mean"]),
                "p99_wins": p99_wins,
                "cpu_us_per_op_delta_pct": pct_delta(
                    ga["process_cpu_us_per_op_mean"], gb["process_cpu_us_per_op_mean"]
                ),
                "vctx_delta_pct": pct_delta(
                    ga["voluntary_ctx_switches_mean"], gb["voluntary_ctx_switches_mean"]
                ),
                "ivctx_delta_pct": pct_delta(
                    ga["involuntary_ctx_switches_mean"], gb["involuntary_ctx_switches_mean"]
                ),
                "rss_mib_delta_pct": pct_delta(ga["peak_rss_mib_mean"], gb["peak_rss_mib_mean"]),
            }
        da = groups.get(f"diag_{cell}_A")
        db = groups.get(f"diag_{cell}_B")
        if da and db:
            seq_a = da["locks"]["mvcc_sequencer"]
            seq_b = db["locks"]["mvcc_sequencer"]
            coord_a = da["locks"]["v8_coordinator_state_admission"]
            coord_b = db["locks"]["v8_coordinator_state_admission"]
            diag_b_vs_a[cell] = {
                "tps_delta_pct": pct_delta(da["tps_mean"], db["tps_mean"]),
                "p99_delta_pct": pct_delta(da["p99_ms_mean"], db["p99_ms_mean"]),
                "cpu_us_per_op_delta_pct": pct_delta(
                    da["process_cpu_us_per_op_mean"], db["process_cpu_us_per_op_mean"]
                ),
                "seq_hold_us_delta": round(
                    seq_b["est_hold_us_per_op"] - seq_a["est_hold_us_per_op"], 3
                ),
                "seq_hold_us_delta_pct": pct_delta(
                    seq_a["est_hold_us_per_op"], seq_b["est_hold_us_per_op"]
                ),
                "seq_wait_ms_delta_pct": pct_delta(
                    seq_a["est_wait_ms"], seq_b["est_wait_ms"]
                ),
                "seq_contended_pct_delta_pp": round(
                    seq_b["contended_pct"] - seq_a["contended_pct"], 3
                ),
                "coord_hold_us_delta": round(
                    coord_b["est_hold_us_per_op"] - coord_a["est_hold_us_per_op"], 3
                ),
                "coord_wait_ms_delta_pct": pct_delta(
                    coord_a["est_wait_ms"], coord_b["est_wait_ms"]
                ),
                "outer_minus_coord_us_delta": round(
                    db["seq_minus_coord_us_per_op"] - da["seq_minus_coord_us_per_op"], 3
                ),
                "outer_minus_coord_us_delta_pct": pct_delta(
                    da["seq_minus_coord_us_per_op"], db["seq_minus_coord_us_per_op"]
                ),
            }

    return {
        "groups": groups,
        "release_B_vs_A": release_b_vs_a,
        "diag_B_vs_A": diag_b_vs_a,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-sha", required=True)
    parser.add_argument("--head-sha", required=True)
    args = parser.parse_args()
    base_sha = args.base_sha.strip()
    head_sha = args.head_sha.strip()
    for label, sha in (("base", base_sha), ("head", head_sha)):
        if not re.fullmatch(r"[0-9a-f]{40}", sha):
            raise RuntimeError(f"Expected 40-char lowercase {label} SHA, got {sha!r}")

    cleanup_stale_outputs()
    (RESULTS_DIR / "runs").mkdir(parents=True, exist_ok=True)
    plan = build_plan()

    failed = False
    error_message: str | None = None
    rows: list[dict] = []
    runs_started = 0
    runs_completed = 0

    try:
        effective_cpus = pin_cpus()
        mount_src, nvme_dev = resolve_single_nvme()
        DB_ROOT.mkdir(parents=True, exist_ok=True)

        cargo_env = dict(os.environ)
        cargo_bin = str(Path.home() / ".cargo" / "bin")
        if cargo_bin not in cargo_env.get("PATH", ""):
            cargo_env["PATH"] = f"{cargo_bin}:{cargo_env.get('PATH', '')}"

        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")
        host_meta = collect_host_metadata(base_sha, head_sha, mount_src, nvme_dev, cargo_env)
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

        builds: dict[tuple[str, str], dict] = {}
        for arm, sha in (("A", base_sha), ("B", head_sha)):
            prepare_checkout(sha)
            for profile, feature_args in (
                ("release", ["--no-default-features"]),
                ("bench", ["--features", "bench"]),
            ):
                target_dir = BOOT_WORK_DIR / f"target-{profile}"
                bpath, bsha, build_secs = build_binary(
                    arm, sha, profile, feature_args, target_dir, cargo_env
                )
                builds[(arm, profile)] = {
                    "arm": arm,
                    "sha": sha,
                    "profile": profile,
                    "path": str(bpath),
                    "sha256": bsha,
                    "build_secs": build_secs,
                    "feature_args": feature_args,
                    "source_patch_sha256": None,
                }
        (RESULTS_DIR / "builds.json").write_text(
            json.dumps({f"{a}_{p}": v for (a, p), v in builds.items()}, indent=2) + "\n"
        )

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

            binfo = builds[(entry["arm"], entry["profile"])]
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
            if entry["suite"] == "diag":
                cmd.extend(["--profile", "--mutex-lock-sample-every", str(MUTEX_SAMPLE_EVERY), "--wal-cpu-attribution-sample-every", str(CPU_SAMPLE_EVERY)])

            os.sync()
            verify_device_idle(nvme_dev)
            ds_before = read_diskstats(nvme_dev)
            runs_started += 1
            print(
                f"[{entry['index']}/{len(plan)}] Starting {run_id} "
                f"(arm={entry['arm']} T={entry['tokio_threads']})...",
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

            if not t_stats.get("sample_ok"):
                raise RuntimeError(f"{run_id}: thread CPU sampling failed")
            if t_stats.get("wal_io_worker_count") != entry["lanes"]:
                raise RuntimeError(
                    f"{run_id}: expected wal_io_worker_count={entry['lanes']}, got {t_stats.get('wal_io_worker_count')}"
                )
            if t_stats.get("tokio_worker_count", 0) < entry["tokio_threads"]:
                raise RuntimeError(
                    f"{run_id}: expected tokio_worker_count>={entry['tokio_threads']}, got {t_stats.get('tokio_worker_count')}"
                )
            if t_stats.get("tokio_active_worker_count") != entry["tokio_threads"]:
                raise RuntimeError(
                    f"{run_id}: expected tokio_active_worker_count={entry['tokio_threads']}, got {t_stats.get('tokio_active_worker_count')}"
                )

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

            ops = res.get("ops") or 0
            ops_per_sec = float(res.get("ops_per_sec") or 0.0)
            cpu_ms = (res.get("process_cpu_user_ms") or 0.0) + (
                res.get("process_cpu_system_ms") or 0.0
            )
            cpu_us_per_op = (cpu_ms * 1000.0 / ops) if ops > 0 else None
            write_b_per_op = (
                round((storage_win["write_mib_s"] * 1024.0 * 1024.0) / ops_per_sec, 1)
                if (storage_win["write_mib_s"] is not None and ops_per_sec > 0)
                else None
            )

            diag_cols: dict[str, object] = {
                "sync_count": "",
                "commit_groups": "",
                "frontier_writes": "",
                "ops_per_sync": "",
                "fsync_per_1k_ops": "",
                "fdatasync_mean_us": "",
                "frontier_write_mean_us": "",
                "v8_credit_grant_batches": "",
                "v8_credit_grants": "",
                "v8_inflight_tickets_max": "",
                "v8_inflight_occ_mean_per_lane": "",
                "outstanding_write_sqes_max": "",
                **empty_lock_cols(),
            }

            if entry["suite"] == "diag":
                wp = res.get("wal_pipeline")
                if not wp:
                    raise RuntimeError(f"{run_id}: missing result.wal_pipeline in --profile run")
                sync_count = int(wp.get("sync_count") or 0)
                commit_groups = int(wp.get("commit_groups") or 0)
                inflight_max = int(wp.get("v8_inflight_tickets_max") or 0)
                if sync_count <= 0 or commit_groups <= 0 or inflight_max <= 0:
                    raise RuntimeError(
                        f"{run_id}: invalid diag counters sync_count={sync_count} "
                        f"commit_groups={commit_groups} inflight_max={inflight_max}"
                    )
                mld = res.get("mutex_lock_diagnostics")
                if not mld or mld.get("sample_every") != MUTEX_SAMPLE_EVERY or not mld.get("locks"):
                    raise RuntimeError(f"{run_id}: invalid mutex_lock_diagnostics={mld!r}")
                occ_sum = int(wp.get("v8_inflight_tickets_event_sampled_occupancy_sum") or 0)
                occ_cnt = int(wp.get("v8_inflight_tickets_event_sampled_occupancy_samples") or 0)
                occ_mean = round(occ_sum / occ_cnt, 2) if occ_cnt > 0 else ""
                fw = int(wp.get("frontier_writes") or 0)
                fw_ns = int(wp.get("frontier_write_ns") or 0)
                fd_ns = int(wp.get("fdatasync_ns") or 0)
                diag_cols = {
                    "sync_count": sync_count,
                    "commit_groups": commit_groups,
                    "frontier_writes": fw,
                    "ops_per_sync": round(ops / sync_count, 2),
                    "fsync_per_1k_ops": round(1000.0 * sync_count / ops, 3) if ops > 0 else "",
                    "fdatasync_mean_us": round(fd_ns / (1000.0 * sync_count), 2),
                    "frontier_write_mean_us": round(fw_ns / (1000.0 * fw), 2) if fw > 0 else "",
                    "v8_credit_grant_batches": int(wp.get("v8_credit_grant_batches") or 0),
                    "v8_credit_grants": int(wp.get("v8_credit_grants") or 0),
                    "v8_inflight_tickets_max": inflight_max,
                    "v8_inflight_occ_mean_per_lane": occ_mean,
                    "outstanding_write_sqes_max": int(wp.get("outstanding_write_sqes_max") or 0),
                    **extract_lock_cols(mld, ops),
                }

            meta = {
                "run_id": run_id,
                "suite": entry["suite"],
                "cell": entry["cell"],
                "round": entry["round"],
                "arm": entry["arm"],
                "profile": entry["profile"],
                "writers": entry["writers"],
                "lanes": entry["lanes"],
                "w_per_lane": entry["w_per_lane"],
                "w_total": entry["w_total"],
                "p_total": entry["p_total"],
                "tokio_threads": entry["tokio_threads"],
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
                "suite": entry["suite"],
                "cell": entry["cell"],
                "round": entry["round"],
                "arm": entry["arm"],
                "profile": entry["profile"],
                "source_sha": binfo["sha"][:8],
                "writers": entry["writers"],
                "lanes": entry["lanes"],
                "w_per_lane": entry["w_per_lane"],
                "w_total": entry["w_total"],
                "p_total": entry["p_total"],
                "tokio_threads": entry["tokio_threads"],
                "v8_header_flags": params.get("v8_header_flags"),
                "ops": ops,
                "ops_per_sec": round(ops_per_sec, 2),
                "p50_ms": lat.get("p50_ms"),
                "p95_ms": lat.get("p95_ms"),
                "p99_ms": lat.get("p99_ms"),
                "p999_ms": lat.get("p999_ms"),
                "max_ms": lat.get("max_ms"),
                "process_cpu_us_per_op": (
                    round(cpu_us_per_op, 3) if cpu_us_per_op is not None else ""
                ),
                "voluntary_ctx_switches": res.get("voluntary_ctx_switches", ""),
                "involuntary_ctx_switches": res.get("involuntary_ctx_switches", ""),
                "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
                "wal_io_worker_cpu_pct": t_stats.get("wal_io_worker_cpu_pct", ""),
                "wal_io_worker_count": t_stats.get("wal_io_worker_count", ""),
                "tokio_worker_cpu_sum_pct": t_stats.get("tokio_worker_cpu_sum_pct", ""),
                "tokio_worker_cpu_max_pct": t_stats.get("tokio_worker_cpu_max_pct", ""),
                "tokio_worker_count": t_stats.get("tokio_worker_count", ""),
                "tokio_active_worker_count": t_stats.get("tokio_active_worker_count", ""),
                "all_threads_cpu_sum_pct": t_stats.get("all_threads_cpu_sum_pct", ""),
                "cpu_sample_incomplete": t_stats.get("cpu_sample_incomplete", True),
                "nvme_dev": nvme_dev,
                "nvme_write_mib_s": storage_win["write_mib_s"],
                "nvme_write_iops": storage_win["write_iops"],
                "nvme_write_bytes_per_op": write_b_per_op,
                "nvme_avg_qd": storage_win["avg_qd"],
                "nvme_write_await_ms": storage_win["write_await_ms"],
                "nvme_flush_iops": storage_win["flush_iops"],
                "nvme_flush_await_ms": storage_win["flush_await_ms"],
                "nvme_util_pct": storage_win["util_pct"],
                **diag_cols,
            }
            rows.append(row)
            runs_completed += 1
            extra = (
                f" seq_hold={diag_cols['lock_mvcc_sequencer_est_hold_us_per_op']}us/op"
                f" coord_hold={diag_cols['lock_v8_coordinator_state_admission_est_hold_us_per_op']}us/op"
                f" ops/sync={diag_cols['ops_per_sync']}"
                if entry["suite"] == "diag"
                else ""
            )
            print(
                f"  -> OK TPS={row['ops_per_sec']:,.1f} P99={row['p99_ms']}ms "
                f"cpu={row['process_cpu_us_per_op']}us/op ivctx={row['involuntary_ctx_switches']} "
                f"w={row['wal_io_worker_cpu_pct']}% t={row['tokio_worker_cpu_sum_pct']}% "
                f"util={row['nvme_util_pct']}%{extra}",
                flush=True,
            )

        write_runs_csv(rows)
        sweep_summary = build_sweep_summary(rows)
        (RESULTS_DIR / "sweep_summary.json").write_text(json.dumps(sweep_summary, indent=2) + "\n")
    except Exception as exc:
        failed = True
        error_message = f"{type(exc).__name__}: {exc}"
        print(f"ERROR: {error_message}", flush=True)
        write_runs_csv(rows)

    summary = {
        "complete": (not failed and runs_completed == len(plan)),
        "planned_runs": len(plan),
        "completed_runs": runs_completed,
        "base_sha": base_sha,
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
