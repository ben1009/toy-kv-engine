#!/usr/bin/env python3
"""RFC 041 PR #943 paired Z3 A/B (L=2, W=256/lane [total 512], P=4, 44 runs)."""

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
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

MOUNT_POINT = Path("/mnt/test-ssd")
DB_ROOT = MOUNT_POINT / "work" / "dbs"

BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_DIR = BOOT_WORK_DIR / "repo"
RESULTS_DIR = Path.home() / "bench-results" / "pr943-ab-z3"

SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
VALUE_SIZE = 1024
TOKIO_THREADS = 12
LANES = 2
W_PER_LANE = 256
W_TOTAL = 512
P_TOTAL = 4
EXPECTED_FLAGS = 3
EXPECTED_BUDGET = 10 * SEGMENT_BYTES
BASE_TOYKV_ENV = {
    "TOYKV_WAL_V8_LANES": str(LANES),
    "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": str(W_PER_LANE),
    "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": str(P_TOTAL),
}

FORMAL_MEASUREMENT_SECS = 2
PERF_MEASUREMENT_SECS = 3
PERF_DELAY_S = 0.35
PERF_DURATION_S = 2.2
PERF_FREQ_HZ = 997
WARMUP_SECS = 0
LATENCY_SAMPLE_EVERY = 10
PROBE_SAMPLE_EVERY = 256

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
EXPECTED_CPUS = frozenset(range(16))

STALE_OUTPUT_FILES = (
    "summary.json",
    "remote-exit.json",
    "runs.csv",
    "ab_summary.json",
    "builds.json",
    "plan.json",
    "host-metadata.json",
)

RELEASE_CONCURRENCIES = (512, 1024, 2048)
RELEASE_ROUND_ORDERS = (
    (1, ("A", "B")),
    (2, ("B", "A")),
    (3, ("A", "B")),
    (4, ("B", "A")),
)

STAGE_ROUND_SCHEDULES = (
    (1, ("bench_off", "memtable_publish_total", "memtable_copy_bytes"), ("A", "B")),
    (2, ("memtable_copy_bytes", "memtable_publish_total", "bench_off"), ("B", "A")),
    (3, ("memtable_publish_total", "bench_off", "memtable_copy_bytes"), ("A", "B")),
)

PERF_REPORTS = (
    ("perf-flat-self.txt", ["--no-children", "-g", "none", "--percent-limit", "0.2"]),
    ("perf-process-self.txt", ["--no-children", "--percent-limit", "0.3"]),
    (
        "perf-comm-self.txt",
        ["--no-children", "--sort", "comm,symbol", "--percent-limit", "0.2"],
    ),
    (
        "perf-callee-stacks.txt",
        ["--children", "-g", "graph,0.5,callee", "--percent-limit", "0.5"],
    ),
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


def collect_host_metadata(base_sha: str, cand_sha: str, mount_src: str, nvme_dev: str) -> dict:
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
        "base_sha": base_sha,
        "cand_sha": cand_sha,
        "source_patch_sha256": None,
        "default_rustc_version": cmd_out(["rustc", "--version"]),
        "cargo_version": cmd_out(["cargo", "--version"]),
        "perf_version": cmd_out(["perf", "--version"]),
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
    extra_env: dict[str, str] | None = None,
) -> tuple[Path, str, float]:
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    bin_path = BIN_DIR / f"write-perf-{arm}-{profile}-{sha[:8]}"
    t0 = time.time()
    env_desc = f" extra_env={extra_env}" if extra_env else ""
    print(
        f"Building {bin_path.name} ({' '.join(feature_args)} --locked --release{env_desc})...",
        flush=True,
    )
    build_env = {**cargo_env, "CARGO_TARGET_DIR": str(target_dir)}
    if extra_env:
        build_env.update(extra_env)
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
        env=build_env,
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


def probe_perf_prefix() -> list[str]:
    if not shutil.which("perf"):
        raise RuntimeError("`perf` binary not found in PATH")
    errors = []
    for prefix in ([], ["sudo", "-n"]):
        with tempfile.TemporaryDirectory(prefix="pr943-perf-probe-", dir="/tmp") as td:
            data = Path(td) / "probe.data"
            with data.open("wb") as out_f:
                cp = subprocess.run(
                    [
                        *prefix,
                        "perf",
                        "record",
                        "-e",
                        "cpu-clock:u",
                        "-F",
                        str(PERF_FREQ_HZ),
                        "--call-graph",
                        "fp",
                        "-o",
                        "-",
                        "--",
                        "python3",
                        "-c",
                        "x=0\nfor i in range(500000):\n x+=i",
                    ],
                    stdout=out_f,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            if cp.returncode == 0 and data.exists() and data.stat().st_size > 0:
                return prefix
            errors.append(
                f"prefix={prefix!r} rc={cp.returncode} size={data.stat().st_size if data.exists() else 0} "
                f"stderr={cp.stderr.strip()[-200:]!r}"
            )
    raise RuntimeError(f"perf record --call-graph fp unavailable: {'; '.join(errors)}")


def run_cmd_with_rusage(
    cmd,
    *,
    env,
    dev: str,
    stdout_path: Path,
    stderr_path: Path,
    sample_start_s: float,
    sample_end_s: float,
    perf_attach=None,
):
    t_start = time.monotonic()
    win_ds0 = win_ds1 = None
    win_t0 = win_t1 = None
    proc = None
    rec = None
    reaped = False
    perf_rc = None
    try:
        with stdout_path.open("w") as out_f, stderr_path.open("w") as err_f:
            proc = subprocess.Popen(cmd, env=env, stdout=out_f, stderr=err_f, preexec_fn=pin_cpus)
            s0 = s1 = None
            if perf_attach is None:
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
            else:
                perf_prefix, perf_data_path, perf_log_path, delay_s, dur_s = perf_attach
                time.sleep(delay_s)
                if proc_alive_not_zombie(proc.pid):
                    s0 = snapshot_proc_threads(proc.pid)
                    win_t0 = time.monotonic()
                    win_ds0 = read_diskstats(dev)
                    with perf_data_path.open("wb") as pdata_f, perf_log_path.open("w") as plog_f:
                        rec = subprocess.Popen(
                            [
                                *perf_prefix,
                                "perf",
                                "record",
                                "-e",
                                "cpu-clock:u",
                                "-F",
                                str(PERF_FREQ_HZ),
                                "--call-graph",
                                "fp",
                                "-o",
                                "-",
                                "-p",
                                str(proc.pid),
                                "--",
                                "sleep",
                                str(dur_s),
                            ],
                            stdout=pdata_f,
                            stderr=plog_f,
                        )
                        perf_rc = rec.wait(timeout=30)
                        rec = None
                    s1 = snapshot_proc_threads(proc.pid)
                    win_t1 = time.monotonic()
                    win_ds1 = read_diskstats(dev)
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
            perf_rc,
        )
    finally:
        terminate_and_reap(rec)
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
        return {
            "count": 0,
            "mean": None,
            "p50": None,
            "p90": None,
            "p99": None,
            "min": None,
            "max": None,
        }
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


def make_plan_entry(
    idx: int,
    suite: str,
    round_idx: int,
    writers: int,
    arm: str,
    mode: str,
) -> dict:
    if suite == "release_ab":
        profile = "release"
        stage_probe = None
        sample_every = None
        measurement_secs = FORMAL_MEASUREMENT_SECS
        extra_env: dict[str, str] = {}
        run_id = f"rel_c{writers}_r{round_idx}_{arm}"
    elif suite == "stage_ab":
        profile = "bench"
        stage_probe = None if mode == "bench_off" else mode
        sample_every = None if mode == "bench_off" else PROBE_SAMPLE_EVERY
        measurement_secs = FORMAL_MEASUREMENT_SECS
        extra_env = {"TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS": "0"}
        run_id = f"stg_c{writers}_r{round_idx}_{mode}_{arm}"
    else:
        profile = "release_fp"
        stage_probe = None
        sample_every = None
        measurement_secs = PERF_MEASUREMENT_SECS
        extra_env = {}
        run_id = f"perf_c{writers}_{arm}"

    return {
        "index": idx,
        "suite": suite,
        "run_id": run_id,
        "cell": f"c{writers}",
        "writers": writers,
        "round": round_idx,
        "arm": arm,
        "mode": mode,
        "profile": profile,
        "build_key": f"{arm}_{profile}",
        "stage_probe": stage_probe,
        "sample_every": sample_every,
        "lanes": LANES,
        "w_per_lane": W_PER_LANE,
        "w_total": W_TOTAL,
        "p_total": P_TOTAL,
        "expected_flags": EXPECTED_FLAGS,
        "expected_budget": EXPECTED_BUDGET,
        "value_size": VALUE_SIZE,
        "tokio_threads": TOKIO_THREADS,
        "segment_bytes": SEGMENT_BYTES,
        "target_sst_size": TARGET_SST_SIZE,
        "warmup_secs": WARMUP_SECS,
        "measurement_secs": measurement_secs,
        "toykv_env": {**BASE_TOYKV_ENV, **extra_env},
    }


def build_plan() -> list[dict]:
    plan: list[dict] = []
    idx = 0
    for round_idx, arm_order in RELEASE_ROUND_ORDERS:
        for writers in RELEASE_CONCURRENCIES:
            for arm in arm_order:
                idx += 1
                plan.append(make_plan_entry(idx, "release_ab", round_idx, writers, arm, "release"))
    for round_idx, mode_order, arm_order in STAGE_ROUND_SCHEDULES:
        for mode in mode_order:
            for arm in arm_order:
                idx += 1
                plan.append(make_plan_entry(idx, "stage_ab", round_idx, 1024, arm, mode))
    for arm in ("A", "B"):
        idx += 1
        plan.append(make_plan_entry(idx, "perf_ab", 1, 1024, arm, "perf_fp"))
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


def build_ab_summary(rows: list[dict], sample_buckets: dict[tuple[str, str], dict]) -> dict:
    groups: dict[str, dict] = {}
    row_groups: dict[tuple[str, str, str, str], list[dict]] = {}
    for row in rows:
        key = (row["suite"], row["cell"], row["mode"], row["arm"])
        row_groups.setdefault(key, []).append(row)

    for (suite, cell, mode, arm), grp_rows in sorted(row_groups.items()):
        gkey = f"{suite}_{cell}_{mode}_{arm}"
        tps_vals = [r["ops_per_sec"] for r in grp_rows]
        p50_vals = [r["p50_ms"] for r in grp_rows if r["p50_ms"] is not None]
        p99_vals = [r["p99_ms"] for r in grp_rows if r["p99_ms"] is not None]
        p999_vals = [r["p999_ms"] for r in grp_rows if r["p999_ms"] is not None]
        cpu_op_vals = [
            r["process_cpu_us_per_op"] for r in grp_rows if r["process_cpu_us_per_op"] != ""
        ]
        worker_cpu_vals = [
            r["wal_io_worker_cpu_pct"] for r in grp_rows if r["wal_io_worker_cpu_pct"] != ""
        ]
        tokio_cpu_vals = [
            r["tokio_worker_cpu_sum_pct"] for r in grp_rows if r["tokio_worker_cpu_sum_pct"] != ""
        ]
        rss_vals = [r["peak_rss_mib"] for r in grp_rows]
        w_mib_vals = [r["nvme_write_mib_s"] for r in grp_rows if r["nvme_write_mib_s"] is not None]
        w_iops_vals = [r["nvme_write_iops"] for r in grp_rows if r["nvme_write_iops"] is not None]
        w_qd_vals = [r["nvme_avg_qd"] for r in grp_rows if r["nvme_avg_qd"] is not None]
        util_vals = [r["nvme_util_pct"] for r in grp_rows if r["nvme_util_pct"] is not None]

        entry: dict = {
            "suite": suite,
            "cell": cell,
            "mode": mode,
            "arm": arm,
            "runs": len(grp_rows),
            "tps_mean": round(statistics.fmean(tps_vals), 2),
            "tps_min": round(min(tps_vals), 2),
            "tps_max": round(max(tps_vals), 2),
            "p50_ms_mean": round(statistics.fmean(p50_vals), 3) if p50_vals else None,
            "p99_ms_mean": round(statistics.fmean(p99_vals), 3) if p99_vals else None,
            "p999_ms_mean": round(statistics.fmean(p999_vals), 3) if p999_vals else None,
            "process_cpu_us_per_op_mean": (
                round(statistics.fmean(cpu_op_vals), 3) if cpu_op_vals else None
            ),
            "wal_io_worker_cpu_pct_mean": (
                round(statistics.fmean(worker_cpu_vals), 2) if worker_cpu_vals else None
            ),
            "tokio_worker_cpu_sum_pct_mean": (
                round(statistics.fmean(tokio_cpu_vals), 2) if tokio_cpu_vals else None
            ),
            "peak_rss_mib_mean": round(statistics.fmean(rss_vals), 2),
            "nvme_write_mib_s_mean": round(statistics.fmean(w_mib_vals), 2) if w_mib_vals else None,
            "nvme_write_iops_mean": round(statistics.fmean(w_iops_vals), 1) if w_iops_vals else None,
            "nvme_avg_qd_mean": round(statistics.fmean(w_qd_vals), 3) if w_qd_vals else None,
            "nvme_util_pct_mean": round(statistics.fmean(util_vals), 2) if util_vals else None,
        }
        bucket = sample_buckets.get((arm, mode))
        if bucket:
            samples = bucket["samples"]
            entry["stage_probe"] = {
                "stage": mode,
                "sample_every": PROBE_SAMPLE_EVERY,
                "operations_seen_total": bucket["operations_seen"],
                "selected_samples_total": bucket["selected_samples"],
                "dropped_samples_total": bucket["dropped_samples"],
                "recorded_samples_total": len(samples),
                "duration_ns": summarize_values(samples),
            }
        groups[gkey] = entry

    paired: dict[str, dict] = {}
    paired_keys = sorted({(r["suite"], r["cell"], r["mode"]) for r in rows})
    for suite, cell, mode in paired_keys:
        ga = groups.get(f"{suite}_{cell}_{mode}_A")
        gb = groups.get(f"{suite}_{cell}_{mode}_B")
        if not ga or not gb:
            continue
        by_round_a = {r["round"]: r for r in rows if (r["suite"], r["cell"], r["mode"], r["arm"]) == (suite, cell, mode, "A")}
        by_round_b = {r["round"]: r for r in rows if (r["suite"], r["cell"], r["mode"], r["arm"]) == (suite, cell, mode, "B")}
        common_rounds = sorted(set(by_round_a) & set(by_round_b))
        tps_wins_b = sum(1 for rd in common_rounds if by_round_b[rd]["ops_per_sec"] > by_round_a[rd]["ops_per_sec"])
        cpu_wins_b = sum(
            1 for rd in common_rounds
            if by_round_a[rd]["process_cpu_us_per_op"] != ""
            and by_round_b[rd]["process_cpu_us_per_op"] != ""
            and by_round_b[rd]["process_cpu_us_per_op"] < by_round_a[rd]["process_cpu_us_per_op"]
        )
        p99_wins_b = sum(
            1 for rd in common_rounds
            if by_round_a[rd]["p99_ms"] is not None
            and by_round_b[rd]["p99_ms"] is not None
            and by_round_b[rd]["p99_ms"] < by_round_a[rd]["p99_ms"]
        )
        comp = {
            "pairs": len(common_rounds),
            "tps_delta_pct": pct_delta(ga["tps_mean"], gb["tps_mean"]),
            "tps_wins_b": tps_wins_b,
            "cpu_us_per_op_delta_pct": pct_delta(
                ga["process_cpu_us_per_op_mean"], gb["process_cpu_us_per_op_mean"]
            ),
            "cpu_wins_b": cpu_wins_b,
            "p50_ms_delta_pct": pct_delta(ga["p50_ms_mean"], gb["p50_ms_mean"]),
            "p99_ms_delta_pct": pct_delta(ga["p99_ms_mean"], gb["p99_ms_mean"]),
            "p99_wins_b": p99_wins_b,
            "p999_ms_delta_pct": pct_delta(ga["p999_ms_mean"], gb["p999_ms_mean"]),
            "rss_mib_delta_pct": pct_delta(ga["peak_rss_mib_mean"], gb["peak_rss_mib_mean"]),
            "wal_worker_cpu_delta_pct": pct_delta(
                ga["wal_io_worker_cpu_pct_mean"], gb["wal_io_worker_cpu_pct_mean"]
            ),
            "tokio_worker_cpu_delta_pct": pct_delta(
                ga["tokio_worker_cpu_sum_pct_mean"], gb["tokio_worker_cpu_sum_pct_mean"]
            ),
        }
        if "stage_probe" in ga and "stage_probe" in gb:
            da = ga["stage_probe"]["duration_ns"]
            db = gb["stage_probe"]["duration_ns"]
            comp["stage_mean_ns_a"] = da["mean"]
            comp["stage_mean_ns_b"] = db["mean"]
            comp["stage_mean_ns_delta"] = round(db["mean"] - da["mean"], 2)
            comp["stage_mean_ns_delta_pct"] = pct_delta(da["mean"], db["mean"])
            comp["stage_p50_ns_a"] = da["p50"]
            comp["stage_p50_ns_b"] = db["p50"]
        paired[f"{suite}_{cell}_{mode}"] = comp

    return {"groups": groups, "paired_b_vs_a": paired}


def run_perf_reports(
    perf_prefix: list[str],
    pdata: Path,
    run_dir: Path,
) -> tuple[dict[str, int], dict[str, int]]:
    report_rcs: dict[str, int] = {}
    report_sizes: dict[str, int] = {}
    err_path = run_dir / "perf-report.stderr"
    for fname, extra_args in PERF_REPORTS:
        out_rep = run_dir / fname
        with out_rep.open("w") as rep_f, err_path.open("a") as rep_err_f:
            rr = subprocess.run(
                [
                    "perf",
                    "report",
                    "--stdio",
                    *extra_args,
                    "--demangle",
                    "-i",
                    str(pdata),
                ],
                stdout=rep_f,
                stderr=rep_err_f,
                check=False,
            )
        final_rc = rr.returncode
        if final_rc != 0 or not out_rep.exists() or out_rep.stat().st_size == 0:
            with out_rep.open("w") as rep_f, err_path.open("a") as rep_err_f:
                rr2 = subprocess.run(
                    [
                        *perf_prefix,
                        "perf",
                        "report",
                        "-f",
                        "--stdio",
                        *extra_args,
                        "--demangle",
                        "-i",
                        str(pdata),
                    ],
                    stdout=rep_f,
                    stderr=rep_err_f,
                    check=False,
                )
            final_rc = rr2.returncode
        size = out_rep.stat().st_size if out_rep.exists() else 0
        report_rcs[fname] = final_rc
        report_sizes[fname] = size
        if final_rc != 0 or size == 0:
            raise RuntimeError(
                f"perf report failed for {fname}: rc={final_rc} size={size} "
                f"stderr={err_path.read_text(errors='replace')[-400:]!r}"
            )
    return report_rcs, report_sizes


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-sha", required=True)
    parser.add_argument("--cand-sha", required=True)
    args = parser.parse_args()
    base_sha = args.base_sha.strip()
    cand_sha = args.cand_sha.strip()
    for label, sha in (("base", base_sha), ("cand", cand_sha)):
        if not re.fullmatch(r"[0-9a-f]{40}", sha):
            raise RuntimeError(f"Expected 40-char lowercase {label} SHA, got {sha!r}")
    if base_sha == cand_sha:
        raise RuntimeError("base_sha and cand_sha must differ")

    cleanup_stale_outputs()
    (RESULTS_DIR / "runs").mkdir(parents=True, exist_ok=True)
    plan = build_plan()

    failed = False
    error_message: str | None = None
    rows: list[dict] = []
    sample_buckets: dict[tuple[str, str], dict] = {}
    runs_started = 0
    runs_completed = 0

    try:
        effective_cpus = pin_cpus()
        mount_src, nvme_dev = resolve_single_nvme()
        perf_prefix = probe_perf_prefix()
        DB_ROOT.mkdir(parents=True, exist_ok=True)

        cargo_env = dict(os.environ)
        cargo_bin = str(Path.home() / ".cargo" / "bin")
        if cargo_bin not in cargo_env.get("PATH", ""):
            cargo_env["PATH"] = f"{cargo_bin}:{cargo_env.get('PATH', '')}"

        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")
        host_meta = collect_host_metadata(base_sha, cand_sha, mount_src, nvme_dev)
        host_meta["perf_prefix"] = perf_prefix
        host_meta["perf_freq_hz"] = PERF_FREQ_HZ
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

        profile_specs = (
            ("release", ["--no-default-features"], None),
            ("bench", ["--features", "bench"], None),
            (
                "release_fp",
                ["--no-default-features"],
                {
                    "RUSTFLAGS": "-C force-frame-pointers=yes",
                    "CARGO_PROFILE_RELEASE_DEBUG": "line-tables-only",
                },
            ),
        )
        builds: dict[str, dict] = {}
        for arm, sha in (("A", base_sha), ("B", cand_sha)):
            prepare_checkout(sha)
            for profile, feature_args, extra_env in profile_specs:
                target_dir = BOOT_WORK_DIR / f"target-{profile}"
                bpath, bsha, build_secs = build_binary(
                    arm, sha, profile, feature_args, target_dir, cargo_env, extra_env
                )
                builds[f"{arm}_{profile}"] = {
                    "arm": arm,
                    "profile": profile,
                    "sha": sha,
                    "path": str(bpath),
                    "sha256": bsha,
                    "build_secs": build_secs,
                    "feature_args": feature_args,
                    "extra_env": extra_env,
                    "source_patch_sha256": None,
                }
        for profile, _, _ in profile_specs:
            if builds[f"A_{profile}"]["sha256"] == builds[f"B_{profile}"]["sha256"]:
                raise RuntimeError(f"Profile {profile}: Arm A and Arm B produced identical sha256")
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

            binfo = builds[entry["build_key"]]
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
            if entry["stage_probe"] is not None:
                cmd.extend(
                    [
                        "--producer-stage-probe",
                        entry["stage_probe"],
                        "--producer-stage-probe-sample-every",
                        str(entry["sample_every"]),
                    ]
                )

            is_perf = entry["suite"] == "perf_ab"
            perf_root: Path | None = None
            perf_attach = None
            perf_report_rcs: dict[str, int] = {}
            perf_report_sizes: dict[str, int] = {}
            perf_data_bytes = 0

            os.sync()
            verify_device_idle(nvme_dev)
            ds_before = read_diskstats(nvme_dev)
            runs_started += 1
            print(
                f"[{entry['index']}/{len(plan)}] Starting {run_id} "
                f"(suite={entry['suite']} arm={entry['arm']} mode={entry['mode']})...",
                flush=True,
            )

            try:
                if is_perf:
                    perf_root = Path(tempfile.mkdtemp(prefix="pr943-perf-", dir="/tmp"))
                    perf_attach = (
                        perf_prefix,
                        perf_root / "perf.data",
                        run_dir / "perf.log",
                        PERF_DELAY_S,
                        PERF_DURATION_S,
                    )
                rc, peak_rss_kib, wall_s, t_stats, win_delta, win_dt_s, perf_rc = (
                    run_cmd_with_rusage(
                        cmd,
                        env={**base_env, **entry["toykv_env"]},
                        dev=nvme_dev,
                        stdout_path=run_dir / "stdout.json",
                        stderr_path=run_dir / "stderr.log",
                        sample_start_s=0.25,
                        sample_end_s=1.85,
                        perf_attach=perf_attach,
                    )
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

                if is_perf and perf_root is not None:
                    pdata = perf_root / "perf.data"
                    perf_data_bytes = pdata.stat().st_size if pdata.exists() else 0
                    if perf_rc != 0 or perf_data_bytes == 0:
                        plog = (
                            (run_dir / "perf.log").read_text(errors="replace")[-400:]
                            if (run_dir / "perf.log").exists()
                            else ""
                        )
                        raise RuntimeError(
                            f"{run_id}: perf record failed rc={perf_rc} bytes={perf_data_bytes} log={plog!r}"
                        )
                    perf_report_rcs, perf_report_sizes = run_perf_reports(
                        perf_prefix, pdata, run_dir
                    )
            finally:
                if perf_root is not None and perf_root.exists():
                    shutil.rmtree(perf_root, ignore_errors=True)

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

            probe = (res.get("wal_pipeline") or {}).get("producer_stage_probe")
            ops_seen = ""
            sel_samples = ""
            drop_samples = ""
            rec_samples = ""
            stage_mean_ns = ""
            stage_p50_ns = ""
            if entry["stage_probe"] is not None:
                if not probe:
                    raise RuntimeError(f"{run_id}: missing wal_pipeline.producer_stage_probe")
                if probe.get("stage") != entry["stage_probe"]:
                    raise RuntimeError(
                        f"{run_id}: expected stage={entry['stage_probe']!r}, got {probe.get('stage')!r}"
                    )
                if probe.get("sample_every") != PROBE_SAMPLE_EVERY:
                    raise RuntimeError(
                        f"{run_id}: expected sample_every={PROBE_SAMPLE_EVERY}, got {probe.get('sample_every')!r}"
                    )
                dropped = int(probe.get("dropped_samples", 0))
                if dropped != 0:
                    raise RuntimeError(
                        f"{run_id}: non-zero dropped_samples={dropped} for stage {entry['stage_probe']}"
                    )
                selected = int(probe.get("selected_samples", 0))
                samples_ns = probe.get("samples_ns") or []
                if selected <= 0 or not samples_ns:
                    raise RuntimeError(
                        f"{run_id}: empty stage probe samples (selected={selected}, len={len(samples_ns)})"
                    )
                ops_seen = int(probe.get("operations_seen", 0))
                sel_samples = selected
                drop_samples = dropped
                rec_samples = len(samples_ns)
                s_sorted = sorted(float(v) for v in samples_ns)
                stage_mean_ns = round(statistics.fmean(s_sorted), 2)
                stage_p50_ns = round(percentile(s_sorted, 50), 2)

                bucket = sample_buckets.setdefault(
                    (entry["arm"], entry["stage_probe"]),
                    {
                        "operations_seen": 0,
                        "selected_samples": 0,
                        "dropped_samples": 0,
                        "samples": [],
                    },
                )
                bucket["operations_seen"] += ops_seen
                bucket["selected_samples"] += selected
                bucket["dropped_samples"] += dropped
                bucket["samples"].extend(samples_ns)
            elif probe is not None:
                raise RuntimeError(
                    f"{run_id}: unexpected producer_stage_probe in non-probe mode {entry['mode']}: {probe!r}"
                )

            ops = res.get("ops") or 0
            cpu_ms = (res.get("process_cpu_user_ms") or 0.0) + (
                res.get("process_cpu_system_ms") or 0.0
            )
            cpu_us_per_op = (cpu_ms * 1000.0 / ops) if ops > 0 else None

            meta = {
                "run_id": run_id,
                "suite": entry["suite"],
                "cell": entry["cell"],
                "writers": entry["writers"],
                "round": entry["round"],
                "arm": entry["arm"],
                "mode": entry["mode"],
                "profile": entry["profile"],
                "stage_probe": entry["stage_probe"],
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
                "perf_rc": perf_rc,
                "perf_data_bytes": perf_data_bytes if is_perf else None,
                "perf_report_rcs": perf_report_rcs if is_perf else None,
                "perf_report_sizes": perf_report_sizes if is_perf else None,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            row = {
                "run_id": run_id,
                "suite": entry["suite"],
                "cell": entry["cell"],
                "writers": entry["writers"],
                "round": entry["round"],
                "arm": entry["arm"],
                "mode": entry["mode"],
                "profile": entry["profile"],
                "stage_probe": entry["stage_probe"] or "",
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
                "process_cpu_us_per_op": (
                    round(cpu_us_per_op, 3) if cpu_us_per_op is not None else ""
                ),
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
                "probe_operations_seen": ops_seen,
                "probe_selected_samples": sel_samples,
                "probe_dropped_samples": drop_samples,
                "probe_recorded_samples": rec_samples,
                "probe_mean_ns": stage_mean_ns,
                "probe_p50_ns": stage_p50_ns,
                "perf_data_bytes": perf_data_bytes if is_perf else "",
            }
            rows.append(row)
            runs_completed += 1
            extra = (
                f" mean={stage_mean_ns}ns p50={stage_p50_ns}ns rec={rec_samples}"
                if entry["stage_probe"] is not None
                else (f" perf_bytes={perf_data_bytes}" if is_perf else "")
            )
            print(
                f"  -> OK TPS={row['ops_per_sec']:,.1f} P99={row['p99_ms']}ms "
                f"cpu={row['process_cpu_us_per_op']}us/op rss={row['peak_rss_mib']}MiB "
                f"w={row['wal_io_worker_cpu_pct']}% t={row['tokio_worker_cpu_sum_pct']}%{extra}",
                flush=True,
            )

        write_runs_csv(rows)
        ab_summary = build_ab_summary(rows, sample_buckets)
        (RESULTS_DIR / "ab_summary.json").write_text(json.dumps(ab_summary, indent=2) + "\n")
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
        "cand_sha": cand_sha,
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
