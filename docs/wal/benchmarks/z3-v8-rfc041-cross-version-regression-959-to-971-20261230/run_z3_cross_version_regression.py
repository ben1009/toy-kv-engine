#!/usr/bin/env python3
"""Z3 Same-Host Cross-Version Regression Acceptance (#959 vs Latest main).

Strict gates (fail-closed):
- Actual GCP instance machine type MUST equal z3-highmem-16-highlssd (no fallback).
- CPU affinity MUST equal 0..15 (matching #959).
- /mnt/ssd0 and /mnt/ssd1 MUST be distinct ext4 rw,noatime NVMe devices.
- Upfront fio gate on BOTH SSDs: BW >= 1000 MiB/s, fdatasync mean <= 40 us,
  BW asymmetry <= 15%.
- Exact rustc --version match between #959 and main builds.
- Exact SHA-256 verification for historical shared-worker-waitfix.patch and both
  minimal main harness/diagnostics patches.

Plan (184 runs + 2 fio):
- Phase 1 (48 runs): C1024 x 8 arms (A..H) x 6 counterbalanced rounds (Release).
- Phase 2 (120 runs): C1/16/32/64/128/512 x 5 arms (D..H) x 4 counterbalanced rounds (Release).
- Phase 3 (16 runs): C128/C1024 x 8 arms (A..H) x 1 diagnostic run (bench).
"""

from __future__ import annotations

import argparse
import csv
import errno
import hashlib
import json
import os
import platform
import re
import resource
import shutil
import subprocess
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

EXPECTED_MACHINE_TYPE = "z3-highmem-16-highlssd"
EXPECTED_CPUS = frozenset(range(16))
EXPECTED_FLAGS = 3  # PACKED_DATA | MULTI_LANE

FIO_MIN_BW_MIB_S = 1000.0
FIO_MAX_FSYNC_MEAN_US = 40.0
FIO_MAX_BW_DIFF_RATIO = 0.15

SSD0_MOUNT = Path("/mnt/ssd0")
SSD1_MOUNT = Path("/mnt/ssd1")

BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_959 = BOOT_WORK_DIR / "repo-959"
REPO_MAIN = BOOT_WORK_DIR / "repo-main"
RESULTS_DIR = Path.home() / "bench-results" / "z3-cross-ver-reg"

REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"

SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
VALUE_SIZE = 1024
P_TOTAL = 4
TOKIO_THREADS = 10
MEASUREMENT_SECS = 2
WARMUP_SECS = 0
WAIT_TIMEOUT_SECS = MEASUREMENT_SECS + 90

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")

H4_ENV = {
    "TOYKV_WAL_V8_PLACEMENT_BATCH_MIN_TICKETS": "6",
    "TOYKV_WAL_V8_PLACEMENT_BATCH_MAX_WAIT_US": "100",
    "TOYKV_WAL_V8_COALESCING": "point-target20",
    "TOYKV_WAL_V8_WORKER_COALESCE_US": "200",
}

ARMS = {
    "A": {
        "label": "959_2L_2W",
        "version": "959",
        "lanes": 2,
        "workers": 2,
        "w_per_lane": 512,
        "w_total": 1024,
        "extra_env": {},
    },
    "B": {
        "label": "959_4L_2W_FIX",
        "version": "959",
        "lanes": 4,
        "workers": 2,
        "w_per_lane": 256,
        "w_total": 1024,
        "extra_env": {
            "TOYKV_WAL_V8_SHARED_WAIT_CHECK_DEFERRED": "0",
        },
    },
    "C": {
        "label": "959_4L_2W_H4_FIX",
        "version": "959",
        "lanes": 4,
        "workers": 2,
        "w_per_lane": 256,
        "w_total": 1024,
        "extra_env": {
            **H4_ENV,
            "TOYKV_WAL_V8_SHARED_WAIT_CHECK_DEFERRED": "0",
        },
    },
    "D": {
        "label": "main_2L_2W",
        "version": "main",
        "lanes": 2,
        "workers": 2,
        "w_per_lane": 512,
        "w_total": 1024,
        "extra_env": {},
    },
    "E": {
        "label": "main_4L_2W",
        "version": "main",
        "lanes": 4,
        "workers": 2,
        "w_per_lane": 256,
        "w_total": 1024,
        "extra_env": {},
    },
    "F": {
        "label": "main_4L_2W_H4_static",
        "version": "main",
        "lanes": 4,
        "workers": 2,
        "w_per_lane": 256,
        "w_total": 1024,
        "extra_env": dict(H4_ENV),
    },
    "G": {
        "label": "main_4L_2W_h12_4_0us",
        "version": "main",
        "lanes": 4,
        "workers": 2,
        "w_per_lane": 256,
        "w_total": 1024,
        "extra_env": {
            **H4_ENV,
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_ENTER_INFLIGHT": "12",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_INFLIGHT": "4",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_HOLD_US": "0",
        },
    },
    "H": {
        "label": "main_4L_2W_h12_4_50us",
        "version": "main",
        "lanes": 4,
        "workers": 2,
        "w_per_lane": 256,
        "w_total": 1024,
        "extra_env": {
            **H4_ENV,
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_ENTER_INFLIGHT": "12",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_INFLIGHT": "4",
            "TOYKV_WAL_V8_ADAPTIVE_HYSTERESIS_EXIT_HOLD_US": "50",
        },
    },
}

PHASE1_ORDERS = (
    (1, ("A", "B", "C", "D", "E", "F", "G", "H")),
    (2, ("H", "G", "F", "E", "D", "C", "B", "A")),
    (3, ("C", "E", "G", "A", "H", "F", "D", "B")),
    (4, ("F", "D", "B", "H", "A", "G", "E", "C")),
    (5, ("B", "H", "D", "F", "C", "A", "E", "G")),
    (6, ("G", "A", "E", "C", "B", "H", "F", "D")),
)

PHASE2_CLIENTS = (1, 16, 32, 64, 128, 512)
PHASE2_ORDERS = (
    (1, ("D", "E", "F", "G", "H")),
    (2, ("H", "G", "F", "E", "D")),
    (3, ("F", "H", "E", "D", "G")),
    (4, ("G", "D", "H", "F", "E")),
)

PHASE3_CLIENTS = (128, 1024)
PHASE3_ARMS = ("A", "B", "C", "D", "E", "F", "G", "H")

GATE_DIAG_FIELDS = (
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

LANE_DIAG_FIELDS = (
    "worker_packed_data_frames",
    "worker_packed_tickets",
    "worker_solo_deferred_data_frames",
    "worker_data_sqes_submitted",
    "worker_data_cqes_completed",
    "worker_data_buffers_completed",
    "worker_data_writev_sqe_count",
    "worker_data_writev_buffers_coalesced",
    "worker_fsync_sqe_count",
    "worker_linked_fsync_sqe_count",
    "worker_durability_completion_count",
    "worker_deferred_allocator_busy_retries",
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


def gcp_metadata(path: str) -> str:
    req = urllib.request.Request(
        f"http://metadata.google.internal/computeMetadata/v1/{path}",
        headers={"Metadata-Flavor": "Google"},
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.read().decode("utf-8").strip()


def read_cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return "unknown"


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
    if not task_dir.is_dir():
        return out
    for entry in task_dir.iterdir():
        try:
            comm = (entry / "comm").read_text().strip()
            stat_text = (entry / "stat").read_text()
            rest = stat_text.rsplit(")", 1)[1].split()
            ticks = int(rest[11]) + int(rest[12])
            out[int(entry.name)] = (comm, ticks)
        except OSError:
            continue
    return out


def count_threads(snap: dict[int, tuple[str, int]]) -> tuple[int, int]:
    workers = sum(1 for comm, _ in snap.values() if "wal-io-worker" in comm)
    tokios = sum(1 for comm, _ in snap.values() if any(comm.startswith(p) for p in TOKIO_PREFIXES))
    return workers, tokios


def summarize_thread_cpu(before: dict, after: dict, dt_s: float) -> dict:
    worker_ticks = 0
    worker_tids = 0
    worker_each = []
    tokio_ticks = 0
    tokio_tids = 0
    tokio_max = 0.0
    for tid, (comm, ticks_after) in after.items():
        if tid not in before:
            continue
        delta = ticks_after - before[tid][1]
        if delta < 0:
            continue
        pct = 100.0 * (delta / CLK_TCK) / dt_s
        if "wal-io-worker" in comm:
            worker_ticks += delta
            worker_tids += 1
            worker_each.append(round(pct, 2))
        elif any(comm.startswith(p) for p in TOKIO_PREFIXES):
            tokio_ticks += delta
            tokio_tids += 1
            tokio_max = max(tokio_max, pct)
    return {
        "wal_io_worker_cpu_pct": round(100.0 * (worker_ticks / CLK_TCK) / dt_s, 2),
        "wal_io_worker_cpu_each_pct": sorted(worker_each),
        "wal_io_worker_count": worker_tids,
        "tokio_worker_cpu_sum_pct": round(100.0 * (tokio_ticks / CLK_TCK) / dt_s, 2),
        "tokio_worker_cpu_max_pct": round(tokio_max, 2),
        "tokio_worker_count": tokio_tids,
    }


def read_rss_mib(pid: int) -> float:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return 0.0


def wait4_with_timeout(proc: subprocess.Popen, timeout_s: float) -> tuple[int, int]:
    """Reap proc with a hard timeout and return (exit_code, ru_maxrss_kib)."""
    deadline = time.monotonic() + timeout_s
    killed = False
    while True:
        try:
            pid, status, rusage = os.wait4(proc.pid, os.WNOHANG)
        except ChildProcessError:
            return proc.returncode if proc.returncode is not None else -1, 0
        if pid == proc.pid:
            if os.WIFEXITED(status):
                rc = os.WEXITSTATUS(status)
            elif os.WIFSIGNALED(status):
                rc = -os.WTERMSIG(status)
            else:
                rc = status
            proc.returncode = rc
            return rc, int(rusage.ru_maxrss)
        if time.monotonic() >= deadline:
            if not killed:
                try:
                    proc.terminate()
                except OSError:
                    pass
                killed = True
                deadline = time.monotonic() + 10.0
            else:
                try:
                    proc.kill()
                except OSError:
                    pass
                _, status, rusage = os.wait4(proc.pid, 0)
                rc = -os.WTERMSIG(status) if os.WIFSIGNALED(status) else os.WEXITSTATUS(status)
                proc.returncode = rc
                raise RuntimeError(f"process pid={proc.pid} timed out after {timeout_s}s (killed, rc={rc})")
        time.sleep(0.02)


def stop_and_reap(proc: subprocess.Popen | None, timeout_s: float = 10.0) -> None:
    if proc is None or proc.returncode is not None:
        return
    try:
        proc.terminate()
        wait4_with_timeout(proc, timeout_s)
    except BaseException:
        try:
            proc.kill()
            os.wait4(proc.pid, 0)
        except OSError as exc:
            if exc.errno != errno.ECHILD:
                pass


def run_fio(label: str, directory: Path) -> dict:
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


def check_fio_gate(fio0: dict, fio1: dict) -> dict:
    bw0 = float(fio0["write_mib_s"])
    bw1 = float(fio1["write_mib_s"])
    fs0 = fio0["fdatasync_mean_us"]
    fs1 = fio1["fdatasync_mean_us"]
    bw_diff_ratio = abs(bw0 - bw1) / max(bw0, bw1) if max(bw0, bw1) > 0 else 1.0
    reasons = []
    if bw0 < FIO_MIN_BW_MIB_S:
        reasons.append(f"ssd0 write_mib_s={bw0} < {FIO_MIN_BW_MIB_S}")
    if bw1 < FIO_MIN_BW_MIB_S:
        reasons.append(f"ssd1 write_mib_s={bw1} < {FIO_MIN_BW_MIB_S}")
    if fs0 is None or float(fs0) > FIO_MAX_FSYNC_MEAN_US:
        reasons.append(f"ssd0 fdatasync_mean_us={fs0} > {FIO_MAX_FSYNC_MEAN_US}")
    if fs1 is None or float(fs1) > FIO_MAX_FSYNC_MEAN_US:
        reasons.append(f"ssd1 fdatasync_mean_us={fs1} > {FIO_MAX_FSYNC_MEAN_US}")
    if bw_diff_ratio > FIO_MAX_BW_DIFF_RATIO:
        reasons.append(f"bw_diff_ratio={bw_diff_ratio:.4f} > {FIO_MAX_BW_DIFF_RATIO}")
    return {
        "passed": len(reasons) == 0,
        "bw_diff_ratio": round(bw_diff_ratio, 4),
        "thresholds": {
            "min_bw_mib_s": FIO_MIN_BW_MIB_S,
            "max_fdatasync_mean_us": FIO_MAX_FSYNC_MEAN_US,
            "max_bw_diff_ratio": FIO_MAX_BW_DIFF_RATIO,
        },
        "reasons": reasons,
    }


def build_plan() -> list[dict]:
    plan = []
    # Phase 1: C1024 x 8 arms x 6 counterbalanced rounds = 48 runs (Release).
    for rnd, order in PHASE1_ORDERS:
        for arm in order:
            spec = ARMS[arm]
            plan.append(
                {
                    "run_id": f"p1_c1024_{spec['label']}_r{rnd}_{arm}",
                    "phase": "phase1",
                    "kind": "formal",
                    "build_key": f"release_{spec['version']}",
                    "suite": "c1024",
                    "round": rnd,
                    "arm": arm,
                    "label": spec["label"],
                    "version": spec["version"],
                    "lanes": spec["lanes"],
                    "workers": spec["workers"],
                    "w_per_lane": spec["w_per_lane"],
                    "w_total": spec["w_total"],
                    "clients": 1024,
                    "latency_sample_every": 10,
                    "quiet_s": 0.75,
                    "tokio_threads": TOKIO_THREADS,
                    "p_total": P_TOTAL,
                    "extra_env": spec["extra_env"],
                }
            )
    # Phase 2: C1/16/32/64/128/512 x 5 arms (D..H) x 4 rounds = 120 runs (Release).
    for clients in PHASE2_CLIENTS:
        lat_every = 1 if clients <= 32 else 10
        for rnd, order in PHASE2_ORDERS:
            for arm in order:
                spec = ARMS[arm]
                plan.append(
                    {
                        "run_id": f"p2_c{clients}_{spec['label']}_r{rnd}_{arm}",
                        "phase": "phase2",
                        "kind": "formal",
                        "build_key": f"release_{spec['version']}",
                        "suite": f"c{clients}",
                        "round": rnd,
                        "arm": arm,
                        "label": spec["label"],
                        "version": spec["version"],
                        "lanes": spec["lanes"],
                        "workers": spec["workers"],
                        "w_per_lane": spec["w_per_lane"],
                        "w_total": spec["w_total"],
                        "clients": clients,
                        "latency_sample_every": lat_every,
                        "quiet_s": 0.50,
                        "tokio_threads": TOKIO_THREADS,
                        "p_total": P_TOTAL,
                        "extra_env": spec["extra_env"],
                    }
                )
    # Phase 3: C128/C1024 x 8 arms x 1 diagnostic = 16 runs (bench).
    for clients in PHASE3_CLIENTS:
        for arm in PHASE3_ARMS:
            spec = ARMS[arm]
            plan.append(
                {
                    "run_id": f"p3_diag_c{clients}_{spec['label']}_{arm}",
                    "phase": "phase3",
                    "kind": "diagnostic",
                    "build_key": f"bench_{spec['version']}",
                    "suite": f"diag_c{clients}",
                    "round": 1,
                    "arm": arm,
                    "label": spec["label"],
                    "version": spec["version"],
                    "lanes": spec["lanes"],
                    "workers": spec["workers"],
                    "w_per_lane": spec["w_per_lane"],
                    "w_total": spec["w_total"],
                    "clients": clients,
                    "latency_sample_every": 10,
                    "quiet_s": 0.75,
                    "tokio_threads": TOKIO_THREADS,
                    "p_total": P_TOTAL,
                    "extra_env": spec["extra_env"],
                }
            )
    return plan


def build_all(args) -> dict:
    p959 = args.patch_959.resolve(strict=True)
    p_cli = args.patch_main_cli.resolve(strict=True)
    p_diag = args.patch_main_diag.resolve(strict=True)
    for label, path, expected in (
        ("patch_959", p959, args.patch_959_sha256),
        ("patch_main_cli", p_cli, args.patch_main_cli_sha256),
        ("patch_main_diag", p_diag, args.patch_main_diag_sha256),
    ):
        actual = sha256_file(path)
        if actual != expected:
            raise RuntimeError(f"{label} SHA-256 mismatch: {actual} != {expected}")

    BIN_DIR.mkdir(parents=True, exist_ok=True)
    builds: dict[str, dict] = {}

    # 1) Historical #959 builds (exact SHA + shared-worker-waitfix.patch)
    if REPO_959.exists():
        shutil.rmtree(REPO_959)
    run_cmd(["git", "clone", "--no-checkout", REPO_URL, str(REPO_959)])
    run_cmd(["git", "checkout", "--detach", args.base_959_sha], cwd=REPO_959)
    run_cmd(["git", "apply", "--check", str(p959)], cwd=REPO_959)
    run_cmd(["git", "apply", str(p959)], cwd=REPO_959)
    rustc_959 = run_cmd(["rustc", "--version"], cwd=REPO_959, capture=True).stdout.strip()

    for key, feat_args in (
        ("release_959", ["--no-default-features"]),
        ("bench_959", ["--no-default-features", "--features", "bench"]),
    ):
        t0 = time.monotonic()
        run_cmd(["cargo", "build", "--locked", "--release", *feat_args, "--bin", "write-perf"], cwd=REPO_959)
        secs = round(time.monotonic() - t0, 2)
        src = REPO_959 / "target" / "release" / "write-perf"
        dst = BIN_DIR / f"write-perf-{key}-{args.base_959_sha[:8]}"
        shutil.copy2(src, dst)
        builds[key] = {
            "sha": args.base_959_sha,
            "key": key,
            "path": str(dst),
            "sha256": sha256_file(dst),
            "build_secs": secs,
            "feature_args": feat_args,
            "rustc_version": rustc_959,
            "patches": [{"name": p959.name, "sha256": args.patch_959_sha256}],
        }

    # 2) Latest main builds (CLI-only patch for release_main; + bench diag patch for bench_main)
    if REPO_MAIN.exists():
        shutil.rmtree(REPO_MAIN)
    run_cmd(["git", "clone", "--no-checkout", REPO_URL, str(REPO_MAIN)])
    run_cmd(["git", "checkout", "--detach", args.main_sha], cwd=REPO_MAIN)
    rustc_main = run_cmd(["rustc", "--version"], cwd=REPO_MAIN, capture=True).stdout.strip()
    if rustc_959 != rustc_main:
        raise RuntimeError(f"Rust toolchain mismatch between #959 ({rustc_959}) and main ({rustc_main})")

    run_cmd(["git", "apply", "--check", str(p_cli)], cwd=REPO_MAIN)
    run_cmd(["git", "apply", str(p_cli)], cwd=REPO_MAIN)
    t0 = time.monotonic()
    run_cmd(
        ["cargo", "build", "--locked", "--release", "--no-default-features", "--bin", "write-perf"],
        cwd=REPO_MAIN,
    )
    secs = round(time.monotonic() - t0, 2)
    src = REPO_MAIN / "target" / "release" / "write-perf"
    dst = BIN_DIR / f"write-perf-release_main-{args.main_sha[:8]}"
    shutil.copy2(src, dst)
    builds["release_main"] = {
        "sha": args.main_sha,
        "key": "release_main",
        "path": str(dst),
        "sha256": sha256_file(dst),
        "build_secs": secs,
        "feature_args": ["--no-default-features"],
        "rustc_version": rustc_main,
        "patches": [{"name": p_cli.name, "sha256": args.patch_main_cli_sha256}],
    }

    run_cmd(["git", "apply", "--check", str(p_diag)], cwd=REPO_MAIN)
    run_cmd(["git", "apply", str(p_diag)], cwd=REPO_MAIN)
    t0 = time.monotonic()
    run_cmd(
        ["cargo", "build", "--locked", "--release", "--no-default-features", "--features", "bench", "--bin", "write-perf"],
        cwd=REPO_MAIN,
    )
    secs = round(time.monotonic() - t0, 2)
    dst = BIN_DIR / f"write-perf-bench_main-{args.main_sha[:8]}"
    shutil.copy2(src, dst)
    builds["bench_main"] = {
        "sha": args.main_sha,
        "key": "bench_main",
        "path": str(dst),
        "sha256": sha256_file(dst),
        "build_secs": secs,
        "feature_args": ["--no-default-features", "--features", "bench"],
        "rustc_version": rustc_main,
        "patches": [
            {"name": p_cli.name, "sha256": args.patch_main_cli_sha256},
            {"name": p_diag.name, "sha256": args.patch_main_diag_sha256},
        ],
    }

    return builds


def aggregate_lanes(starts: list[dict], ends: list[dict], expected_lanes: int) -> dict:
    if len(starts) != expected_lanes or len(ends) != expected_lanes:
        raise RuntimeError(f"Expected {expected_lanes} lane diagnostics, got start={len(starts)} end={len(ends)}")
    totals = {field: 0 for field in LANE_DIAG_FIELDS}
    for idx, (s, e) in enumerate(zip(starts, ends)):
        for field in LANE_DIAG_FIELDS:
            delta = int(e.get(field, 0)) - int(s.get(field, 0))
            if delta < 0:
                raise RuntimeError(f"Negative lane {idx} delta for {field}: {delta}")
            totals[field] += delta
    return totals


def execute_run(row: dict, build: dict, ssd0_dev: str, ssd1_dev: str, ssd0_st_dev: int, ssd1_st_dev: int) -> dict:
    run_id = row["run_id"]
    run_dir0 = SSD0_MOUNT / "work" / run_id
    run_dir1 = SSD1_MOUNT / "work" / run_id
    shutil.rmtree(run_dir0, ignore_errors=True)
    shutil.rmtree(run_dir1, ignore_errors=True)
    db_path = run_dir0 / "db"
    d0 = run_dir0 / "d0"
    d1 = run_dir1 / "d1"
    d0.mkdir(parents=True, exist_ok=True)
    d1.mkdir(parents=True, exist_ok=True)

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
        "--pitr-max-segment-bytes", str(SEGMENT_BYTES),
        "--target-sst-size", str(TARGET_SST_SIZE),
        "--wal-v8-lane-dirs", f"{d0},{d1}",
        "--latency-sample-every", str(row["latency_sample_every"]),
        "--output", "json",
        "--bench", "wal_async_point",
        "--tokio-threads", str(row["tokio_threads"]),
        "--timed-steady",
        "--warmup-secs", str(WARMUP_SECS),
        "--measurement-secs", str(MEASUREMENT_SECS),
        "--no-cleanup",
    ]

    env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
    env.update(
        TOYKV_WAL_V8_LANES=str(row["lanes"]),
        TOYKV_WAL_V8_WORKERS=str(row["workers"]),
        TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=str(row["w_per_lane"]),
        TOYKV_WAL_V8_NATIVE_PREP_PERMITS=str(P_TOTAL),
    )
    if row["kind"] == "diagnostic":
        env["TOYKV_BENCH_V8_EXTENT_POLICY_SCAN_DIAGNOSTICS"] = "0"
    env.update(row["extra_env"])

    devs = [ssd0_dev, ssd1_dev]
    out_dir = RESULTS_DIR / "runs" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = out_dir / "result.json"
    stderr_path = out_dir / "stderr.log"
    peak_rss_mib = 0.0
    placed_wals: dict[str, int] = {}
    proc: subprocess.Popen | None = None

    try:
        wait_idle(devs, quiet_s=float(row["quiet_s"]), timeout_s=60.0)
        with stdout_path.open("w") as stdout_f, stderr_path.open("w") as stderr_f:
            t_start = time.monotonic()
            proc = subprocess.Popen(cmd, stdout=stdout_f, stderr=stderr_f, env=env, text=True)

            thread_before = None
            disk_before = None
            sample_t0 = None
            sample_start_utc = None
            while proc.poll() is None:
                now = time.monotonic()
                if now >= t_start + 0.65:
                    cand = read_thread_ticks(proc.pid)
                    wc, tc = count_threads(cand)
                    if wc == row["workers"] and tc >= row["tokio_threads"]:
                        thread_before = cand
                        disk_before = read_all_diskstats(devs)
                        sample_t0 = time.monotonic()
                        sample_start_utc = datetime.now(timezone.utc).isoformat()
                        break
                if now >= t_start + 1.45:
                    raise RuntimeError(f"{run_id}: expected {row['workers']} workers did not spawn before steady window")
                time.sleep(0.02)

            thread_after = None
            disk_after = None
            sample_t1 = None
            sample_end_utc = None
            while proc.poll() is None and sample_t0 is not None:
                now = time.monotonic()
                if now >= sample_t0 + 1.00:
                    thread_after = read_thread_ticks(proc.pid)
                    disk_after = read_all_diskstats(devs)
                    sample_t1 = time.monotonic()
                    sample_end_utc = datetime.now(timezone.utc).isoformat()
                    break
                peak_rss_mib = max(peak_rss_mib, read_rss_mib(proc.pid))
                time.sleep(0.02)

            # Wait for process exit with bounded timeout and collect exact kernel ru_maxrss.
            rc, ru_maxrss_kib = wait4_with_timeout(proc, WAIT_TIMEOUT_SECS)
            elapsed = time.monotonic() - t_start

        if rc != 0:
            raise RuntimeError(f"{run_id} failed with rc={rc}: {stderr_path.read_text()[:500]}")
        if thread_before is None or thread_after is None or sample_t0 is None or sample_t1 is None:
            raise RuntimeError(f"{run_id}: incomplete steady-window telemetry")

        dt_s = sample_t1 - sample_t0
        if not (0.85 <= dt_s <= 1.25):
            raise RuntimeError(f"{run_id}: unexpected sample_dt_s={dt_s:.4f}")

        tcpu = summarize_thread_cpu(thread_before, thread_after, dt_s)
        if tcpu["wal_io_worker_count"] != row["workers"]:
            raise RuntimeError(f"{run_id}: expected {row['workers']} wal-io-workers, got {tcpu}")
        if tcpu["tokio_worker_count"] < row["tokio_threads"] or tcpu["tokio_worker_cpu_sum_pct"] <= 0.0:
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
        if params.get("pitr_wal_lane_count") != row["lanes"]:
            raise RuntimeError(f"{run_id}: unexpected pitr_wal_lane_count: {params}")
        if row["version"] == "main" and params.get("v8_data_backend") != "worker":
            raise RuntimeError(f"{run_id}: unexpected v8_data_backend: {params}")

        deltas = diff_diskstats(disk_before, disk_after)
        m0 = device_metrics(deltas[ssd0_dev], dt_s)
        m1 = device_metrics(deltas[ssd1_dev], dt_s)
        agg_mib_s = round(m0["write_mib_s"] + m1["write_mib_s"], 2)
        agg_iops = round(m0["write_iops"] + m1["write_iops"], 1)

        res = record["result"]
        ops = int(res["ops"])
        ops_total_drain = int(res.get("ops_total_including_drain", ops))
        ops_in_drain = int(res.get("ops_completed_in_drain", max(0, ops_total_drain - ops)))
        ops_for_wal = ops_total_drain if res.get("wal_pipeline_includes_drain") else ops
        tps = float(res["ops_per_sec"])
        cpu_us_per_op = (res["process_cpu_user_ms"] + res["process_cpu_system_ms"]) * 1000.0 / ops if ops > 0 else None
        worker_cpu_us_per_op = (tcpu["wal_io_worker_cpu_pct"] / 100.0) * 1e6 / tps if tps > 0 else None
        agg_bytes_per_op = round((agg_mib_s * 1024.0 * 1024.0) / tps, 1) if tps > 0 else None
        agg_iops_per_op = round(agg_iops / tps, 4) if tps > 0 else None
        ru_maxrss_mib = round(ru_maxrss_kib / 1024.0, 2)
        lat = record["latency"]

        diag_extra: dict = {}
        gate_diag = None
        lane_totals = None
        if row["kind"] == "diagnostic":
            wp = res.get("wal_pipeline") or {}
            lane_totals = aggregate_lanes(
                wp["wal_lane_io_start"],
                wp["wal_lane_io_end"],
                row["lanes"],
            )
            packed_frames = lane_totals["worker_packed_data_frames"]
            packed_tickets = lane_totals["worker_packed_tickets"]
            solo_frames = lane_totals["worker_solo_deferred_data_frames"]
            total_frames = packed_frames + solo_frames
            lane_tickets = packed_tickets + solo_frames
            data_sqes = lane_totals["worker_data_sqes_submitted"]
            fsync_sqes = lane_totals["worker_fsync_sqe_count"]
            sync_count = int(wp["sync_count"])
            frontier_writes = int(wp["frontier_writes"])
            diag_extra.update(
                {
                    "lane_tickets": lane_tickets,
                    "sync_count": sync_count,
                    "frontier_writes": frontier_writes,
                    "fsync_sqes": fsync_sqes,
                    "packed_frames": packed_frames,
                    "packed_tickets": packed_tickets,
                    "solo_frames": solo_frames,
                    "total_data_frames": total_frames,
                    "tickets_per_page": round(lane_tickets / total_frames, 3) if total_frames else None,
                    "records_per_packed_page": round(packed_tickets / packed_frames, 3) if packed_frames else None,
                    "solo_frame_pct": round(100.0 * solo_frames / total_frames, 3) if total_frames else None,
                    "data_sqes": data_sqes,
                    "frames_per_sqe": round(total_frames / data_sqes, 3) if data_sqes else None,
                    "tickets_per_fsync": round(ops_for_wal / sync_count, 3) if sync_count else None,
                    "fsync_per_1k_ops": round(1000.0 * sync_count / ops_for_wal, 3) if ops_for_wal else None,
                }
            )
            if row["version"] == "main":
                gate_diag = wp.get("v8_placement_gate_diagnostics")
                if not isinstance(gate_diag, dict):
                    raise RuntimeError(f"{run_id}: missing v8_placement_gate_diagnostics on main diagnostic run")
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
                for field in GATE_DIAG_FIELDS:
                    diag_extra[field] = int(gate_diag[field])
                diag_extra["hold_wait_ms"] = round(int(gate_diag["hold_wait_ns"]) / 1e6, 3)
            else:
                for field in GATE_DIAG_FIELDS:
                    diag_extra[field] = "N/A"
                diag_extra["hold_wait_ms"] = "N/A"

        meta = {
            **row,
            "status": "ok",
            "rc": rc,
            "elapsed_s": round(elapsed, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_start_offset_s": round(sample_t0 - t_start, 4),
            "sample_end_offset_s": round(sample_t1 - t_start, 4),
            "sample_start_utc": sample_start_utc,
            "sample_end_utc": sample_end_utc,
            "effective_cpus": sorted(os.sched_getaffinity(0)),
            "source_sha": build["sha"],
            "binary_sha256": build["sha256"],
            "lane_wal_st_dev": placed_wals,
            "thread_cpu": tcpu,
            "disk_ssd0": m0,
            "disk_ssd1": m1,
            "ru_maxrss_kib": ru_maxrss_kib,
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "ops": ops,
            "ops_total_including_drain": ops_total_drain,
            "ops_completed_in_drain": ops_in_drain,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(cpu_us_per_op, 3) if cpu_us_per_op is not None else None,
            "worker_cpu_us_per_op": round(worker_cpu_us_per_op, 4) if worker_cpu_us_per_op is not None else None,
            "agg_write_mib_s": agg_mib_s,
            "agg_write_iops": agg_iops,
            "agg_bytes_per_op": agg_bytes_per_op,
            "agg_iops_per_op": agg_iops_per_op,
            "lane_totals": lane_totals,
            "v8_placement_gate_diagnostics": gate_diag,
        }
        (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

        csv_row = {
            "run_id": run_id,
            "phase": row["phase"],
            "kind": row["kind"],
            "suite": row["suite"],
            "round": row["round"],
            "arm": row["arm"],
            "label": row["label"],
            "version": row["version"],
            "build_key": row["build_key"],
            "lanes": row["lanes"],
            "workers": row["workers"],
            "w_per_lane": row["w_per_lane"],
            "clients": row["clients"],
            "latency_sample_every": row["latency_sample_every"],
            "ops": ops,
            "ops_total_including_drain": ops_total_drain,
            "ops_completed_in_drain": ops_in_drain,
            "ops_per_sec": round(tps, 2),
            "kv_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(cpu_us_per_op, 3) if cpu_us_per_op is not None else None,
            "worker_cpu_us_per_op": round(worker_cpu_us_per_op, 4) if worker_cpu_us_per_op is not None else None,
            "wal_io_worker_cpu_pct": tcpu["wal_io_worker_cpu_pct"],
            "tokio_worker_cpu_sum_pct": tcpu["tokio_worker_cpu_sum_pct"],
            "p50_ms": lat["p50_ms"],
            "p99_ms": lat["p99_ms"],
            "p999_ms": lat["p999_ms"],
            "max_ms": lat.get("max_ms"),
            "ru_maxrss_kib": ru_maxrss_kib,
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "sample_dt_s": round(dt_s, 4),
            "ssd0_write_mib_s": m0["write_mib_s"],
            "ssd0_write_iops": m0["write_iops"],
            "ssd0_util_pct": m0["util_pct"],
            "ssd0_await_ms": m0["write_await_ms"],
            "ssd0_flush_iops": m0["flush_iops"],
            "ssd0_qd": m0["avg_qd"],
            "ssd1_write_mib_s": m1["write_mib_s"],
            "ssd1_write_iops": m1["write_iops"],
            "ssd1_util_pct": m1["util_pct"],
            "ssd1_await_ms": m1["write_await_ms"],
            "ssd1_flush_iops": m1["flush_iops"],
            "ssd1_qd": m1["avg_qd"],
            "agg_write_mib_s": agg_mib_s,
            "agg_write_iops": agg_iops,
            "agg_bytes_per_op": agg_bytes_per_op,
            "agg_iops_per_op": agg_iops_per_op,
            **diag_extra,
        }
        return csv_row
    finally:
        stop_and_reap(proc)
        shutil.rmtree(run_dir0, ignore_errors=True)
        shutil.rmtree(run_dir1, ignore_errors=True)


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    fieldnames: list[str] = []
    for r in rows:
        for k in r:
            if k not in fieldnames:
                fieldnames.append(k)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-959-sha", required=True)
    parser.add_argument("--patch-959", type=Path, required=True)
    parser.add_argument("--patch-959-sha256", required=True)
    parser.add_argument("--main-sha", required=True)
    parser.add_argument("--patch-main-cli", type=Path, required=True)
    parser.add_argument("--patch-main-cli-sha256", required=True)
    parser.add_argument("--patch-main-diag", type=Path, required=True)
    parser.add_argument("--patch-main-diag-sha256", required=True)
    args = parser.parse_args()

    if RESULTS_DIR.exists():
        raise RuntimeError(f"Refusing to overwrite existing RESULTS_DIR: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=False)

    # Hard machine-type & zone verification via GCP metadata (fail closed, no fallback).
    machine_type_raw = gcp_metadata("instance/machine-type")
    zone_raw = gcp_metadata("instance/zone")
    machine_type = machine_type_raw.rsplit("/", 1)[-1]
    zone = zone_raw.rsplit("/", 1)[-1]
    if machine_type != EXPECTED_MACHINE_TYPE:
        raise RuntimeError(
            f"MACHINE TYPE GATE FAILED: actual={machine_type!r} != expected={EXPECTED_MACHINE_TYPE!r}"
        )

    aff = set(os.sched_getaffinity(0))
    if aff != EXPECTED_CPUS:
        raise RuntimeError(f"CPU AFFINITY GATE FAILED: {sorted(aff)} != {sorted(EXPECTED_CPUS)}")

    ssd0_src, ssd0_dev, ssd0_st_dev = verify_mount(SSD0_MOUNT)
    ssd1_src, ssd1_dev, ssd1_st_dev = verify_mount(SSD1_MOUNT)
    if ssd0_dev == ssd1_dev or ssd0_st_dev == ssd1_st_dev:
        raise RuntimeError(f"Expected two distinct NVMe devices, got {ssd0_dev} / {ssd1_dev}")

    rustc_ver = run_cmd(["rustc", "--version"], capture=True).stdout.strip()
    host_meta = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "machine_type": machine_type,
        "zone": zone,
        "cpu_model": read_cpu_model(),
        "cpu_count": os.cpu_count(),
        "effective_cpus": sorted(aff),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "rustc_version": rustc_ver,
        "ssd0": {"source": ssd0_src, "dev": ssd0_dev, "st_dev": ssd0_st_dev},
        "ssd1": {"source": ssd1_src, "dev": ssd1_dev, "st_dev": ssd1_st_dev},
        "base_959_sha": args.base_959_sha,
        "patch_959_sha256": args.patch_959_sha256,
        "main_sha": args.main_sha,
        "patch_main_cli_sha256": args.patch_main_cli_sha256,
        "patch_main_diag_sha256": args.patch_main_diag_sha256,
    }
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

    started = 0
    completed = 0
    export_complete = False
    fio_gate_passed = False
    err_msg = None
    rows_out: list[dict] = []

    try:
        print("=== Running upfront fio gate ===", flush=True)
        fio0 = run_fio("fio-ssd0", SSD0_MOUNT / "work" / "fio")
        fio1 = run_fio("fio-ssd1", SSD1_MOUNT / "work" / "fio")
        gate = check_fio_gate(fio0, fio1)
        fio_gate_passed = bool(gate["passed"])
        (RESULTS_DIR / "fio_summary.json").write_text(
            json.dumps({"ssd0": fio0, "ssd1": fio1, "gate": gate}, indent=2) + "\n"
        )
        print(f"fio ssd0={fio0['write_mib_s']} MiB/s fsync={fio0['fdatasync_mean_us']} us", flush=True)
        print(f"fio ssd1={fio1['write_mib_s']} MiB/s fsync={fio1['fdatasync_mean_us']} us", flush=True)
        print(f"fio gate={gate}", flush=True)
        if not fio_gate_passed:
            raise RuntimeError(f"FIO GATE FAILED: {gate['reasons']}")

        print("=== Building pinned binaries ===", flush=True)
        builds = build_all(args)
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")
        print("=== Builds complete ===", flush=True)

        for idx, row in enumerate(plan, 1):
            started += 1
            print(f"[{idx}/{len(plan)}] {row['run_id']}", flush=True)
            out_row = execute_run(
                row, builds[row["build_key"]], ssd0_dev, ssd1_dev, ssd0_st_dev, ssd1_st_dev
            )
            rows_out.append(out_row)
            completed += 1

        write_csv(RESULTS_DIR / "runs.csv", rows_out)
        export_complete = True
    except BaseException as exc:
        err_msg = repr(exc)
        if rows_out:
            write_csv(RESULTS_DIR / "runs.partial.csv", rows_out)
        raise
    finally:
        ok = fio_gate_passed and completed == len(plan) and export_complete and err_msg is None
        (RESULTS_DIR / "summary.json").write_text(
            json.dumps(
                {
                    "complete": ok,
                    "export_complete": export_complete,
                    "machine_type": machine_type,
                    "zone": zone,
                    "fio_gate_passed": fio_gate_passed,
                    "planned_runs": len(plan),
                    "completed_runs": completed,
                    "base_959_sha": args.base_959_sha,
                    "main_sha": args.main_sha,
                    "error": err_msg,
                },
                indent=2,
            )
            + "\n"
        )
        (RESULTS_DIR / "remote-exit.json").write_text(
            json.dumps(
                {
                    "failed": not ok,
                    "runs_started": started,
                    "runs_completed": completed,
                    "export_complete": export_complete,
                    "fio_gate_passed": fio_gate_passed,
                    "error": err_msg,
                },
                indent=2,
            )
            + "\n"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
