#!/usr/bin/env python3
"""RFC 041 Dual-SSD RAID0 vs Same-VM Single-SSD Z3 control experiment (95 runs + 2 fio checks)."""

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
import time
from datetime import datetime, timezone
from pathlib import Path

MOUNT_POINT = Path("/mnt/test-ssd")
DB_ROOT = MOUNT_POINT / "work" / "dbs"
FIO_DIR = MOUNT_POINT / "work" / "fio-test"

# Kept on the boot disk so reformatting /mnt/test-ssd between phases preserves
# compiled binaries and Phase 1 results.
BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_DIR = BOOT_WORK_DIR / "repo"
RESULTS_DIR = Path.home() / "bench-results" / "dual-ssd-control-z3"

SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
VALUE_SIZE = 1024
TOKIO_THREADS = 12
MEASUREMENT_SECS = 2
WARMUP_SECS = 0
LATENCY_SAMPLE_EVERY = 10
DIAG_MUTEX_SAMPLE_EVERY = 64
DIAG_PUB_SAMPLE_EVERY = 64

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
        "toykv_env": {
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
        "toykv_env": {
            "TOYKV_WAL_V8_LANES": "2",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "256",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "4",
        },
    },
    "C": {
        "lanes": 4,
        "w_per_lane": 128,
        "w_total": 512,
        "p_total": 4,
        "expected_flags": 3,
        "expected_budget": 20 * SEGMENT_BYTES,
        "toykv_env": {
            "TOYKV_WAL_V8_LANES": "4",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "128",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "4",
        },
    },
    "D": {
        "lanes": 4,
        "w_per_lane": 256,
        "w_total": 1024,
        "p_total": 4,
        "expected_flags": 3,
        "expected_budget": 20 * SEGMENT_BYTES,
        "toykv_env": {
            "TOYKV_WAL_V8_LANES": "4",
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
        "toykv_env": {
            "TOYKV_WAL_V8_LANES": "4",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "256",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "6",
        },
    },
}

RAID0_ROUND_ORDERS = [
    ["A", "B", "C", "D", "E"],
    ["B", "C", "D", "E", "A"],
    ["C", "D", "E", "A", "B"],
    ["D", "E", "A", "B", "C"],
]
SINGLE_ROUND_ORDERS = [
    ["A", "B", "C", "D", "E"],
    ["E", "D", "C", "B", "A"],
]
CONCURRENCY_LEVELS = [512, 1024, 2048]
DIAG_ARMS = ["A", "B", "C", "D", "E"]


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


def resolve_raid0_devices() -> tuple[str, str, list[str]]:
    mount_src = run_cmd(["findmnt", "-no", "SOURCE", str(MOUNT_POINT)], capture=True).stdout.strip()
    if not mount_src.startswith("/dev/"):
        raise RuntimeError(f"Unexpected mount source for {MOUNT_POINT}: {mount_src!r}")
    resolved = Path(mount_src).resolve(strict=True)
    md_dev = resolved.name
    if not md_dev.startswith("md"):
        raise RuntimeError(f"Expected RAID md device for raid0 phase, found {resolved}")
    fs, opts = run_cmd(
        ["findmnt", "-no", "FSTYPE,OPTIONS", str(MOUNT_POINT)], capture=True
    ).stdout.split()
    if fs != "ext4" or "noatime" not in opts.split(","):
        raise RuntimeError(f"Expected ext4 with noatime, found fstype={fs!r} opts={opts!r}")
    level = (Path("/sys/block") / md_dev / "md" / "level").read_text().strip()
    if level != "raid0":
        raise RuntimeError(f"Expected md level raid0, found {level!r}")
    slaves_dir = Path("/sys/block") / md_dev / "slaves"
    slaves = sorted(p.name for p in slaves_dir.iterdir())
    if len(slaves) != 2 or not all(re.fullmatch(r"nvme[0-9]+n[0-9]+", s) for s in slaves):
        raise RuntimeError(f"Expected exactly 2 NVMe slaves under {md_dev}, found {slaves}")
    return mount_src, md_dev, slaves


def resolve_single_nvme() -> tuple[str, str, list[str]]:
    mount_src = run_cmd(["findmnt", "-no", "SOURCE", str(MOUNT_POINT)], capture=True).stdout.strip()
    if not mount_src.startswith("/dev/"):
        raise RuntimeError(f"Unexpected mount source for {MOUNT_POINT}: {mount_src!r}")
    resolved = Path(mount_src).resolve(strict=True)
    dev = resolved.name
    if dev.startswith("md") or dev.startswith("dm-"):
        raise RuntimeError(f"Refusing RAID/DM device {resolved} for single phase")
    match = re.fullmatch(r"(nvme[0-9]+n[0-9]+)(?:p[0-9]+)?", dev)
    if not match or not (Path("/sys/block") / match[1]).is_dir():
        raise RuntimeError(f"Expected a single NVMe namespace, found {dev!r}")
    fs, opts = run_cmd(
        ["findmnt", "-no", "FSTYPE,OPTIONS", str(MOUNT_POINT)], capture=True
    ).stdout.split()
    if fs != "ext4" or "noatime" not in opts.split(","):
        raise RuntimeError(f"Expected ext4 with noatime, found fstype={fs!r} opts={opts!r}")
    nvme = match[1]
    return mount_src, nvme, [nvme]


def read_all_diskstats(devs: list[str]) -> dict[str, dict[str, int]]:
    wanted = set(devs)
    out: dict[str, dict[str, int]] = {}
    for line in Path("/proc/diskstats").read_text().splitlines():
        parts = line.split()
        if len(parts) >= 14 and parts[2] in wanted:
            entry = {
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
                "has_flush_stats": 1 if len(parts) >= 20 else 0,
            }
            out[parts[2]] = entry
    missing = wanted - set(out.keys())
    if missing:
        raise RuntimeError(f"Devices missing in /proc/diskstats: {sorted(missing)}")
    return out


def diff_all_diskstats(
    before: dict[str, dict[str, int]], after: dict[str, dict[str, int]]
) -> dict[str, dict[str, int]]:
    return {
        dev: {k: after[dev][k] - before[dev][k] for k in before[dev]}
        for dev in before
    }


def compute_device_metrics(delta: dict[str, int] | None, dt_s: float | None) -> dict:
    empty = {
        "sample_dt_s": None,
        "write_mib_s": None,
        "write_iops": None,
        "avg_qd": None,
        "write_await_ms": None,
        "flush_iops": None,
        "flush_await_ms": None,
        "util_pct": None,
        "weighted_ms_per_write": None,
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
        "weighted_ms_per_write": round(weighted_ms / writes, 3) if writes > 0 else None,
    }


def compute_storage_summary(
    deltas: dict[str, dict[str, int]] | None,
    dt_s: float | None,
    primary_dev: str,
    nvme_devs: list[str],
) -> dict:
    if not deltas or dt_s is None or dt_s <= 0.05:
        return {
            "primary_dev": primary_dev,
            "nvme_devs": nvme_devs,
            "per_device": {},
            "nvme_agg": {},
        }
    per_device = {dev: compute_device_metrics(deltas[dev], dt_s) for dev in deltas}
    agg_sectors = sum(deltas[d]["sectors_written"] for d in nvme_devs)
    agg_writes = sum(deltas[d]["writes_completed"] for d in nvme_devs)
    agg_write_ticks = sum(deltas[d]["write_ticks"] for d in nvme_devs)
    agg_flushes = sum(deltas[d]["flushes_completed"] for d in nvme_devs)
    agg_flush_ticks = sum(deltas[d]["flush_ticks"] for d in nvme_devs)
    agg_weighted = sum(deltas[d]["weighted_io_ms"] for d in nvme_devs)
    max_util = max(per_device[d]["util_pct"] for d in nvme_devs if per_device[d]["util_pct"] is not None)
    dt_ms = dt_s * 1000.0
    return {
        "primary_dev": primary_dev,
        "nvme_devs": nvme_devs,
        "per_device": per_device,
        "nvme_agg": {
            "sample_dt_s": round(dt_s, 4),
            "write_mib_s": round((agg_sectors * 512.0) / (1024.0 * 1024.0) / dt_s, 2),
            "write_iops": round(agg_writes / dt_s, 1),
            "avg_qd_sum": round(agg_weighted / dt_ms, 3),
            "write_await_ms": round(agg_write_ticks / agg_writes, 3) if agg_writes > 0 else None,
            "flush_iops": round(agg_flushes / dt_s, 1),
            "flush_await_ms": round(agg_flush_ticks / agg_flushes, 3) if agg_flushes > 0 else None,
            "max_util_pct": max_util,
        },
    }


def verify_devices_idle(devs: list[str], *, quiet_s: float = 1.0, timeout_s: float = 60.0) -> None:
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
            if quiet_start is None:
                quiet_start = time.time()
            if time.time() - quiet_start >= quiet_s:
                return
        else:
            quiet_start = None
        prev = cur
    raise RuntimeError(f"Devices {devs} did not become idle within {timeout_s}s")


def run_fio_check(phase: str, out_path: Path) -> dict:
    if FIO_DIR.exists():
        shutil.rmtree(FIO_DIR)
    FIO_DIR.mkdir(parents=True, exist_ok=True)
    cmd = [
        "fio",
        "--name=wal_sync_check",
        f"--directory={FIO_DIR}",
        "--rw=write",
        "--bs=16k",
        "--direct=1",
        "--fdatasync=1",
        "--numjobs=4",
        "--size=512m",
        "--runtime=5",
        "--time_based=1",
        "--group_reporting=1",
        "--output-format=json",
    ]
    try:
        cp = run_cmd(cmd, capture=True, check=True)
        raw = json.loads(cp.stdout)
        job = raw["jobs"][0]["write"]
        sync = raw["jobs"][0].get("sync", {})
        summary = {
            "phase": phase,
            "write_iops": round(job.get("iops", 0.0), 1),
            "write_mib_s": round(job.get("bw_bytes", 0.0) / (1024.0 * 1024.0), 2),
            "write_clat_mean_us": round(job.get("clat_ns", {}).get("mean", 0.0) / 1000.0, 2),
            "write_clat_p99_us": round(
                job.get("clat_ns", {}).get("percentile", {}).get("99.000000", 0.0) / 1000.0, 2
            ),
            "sync_lat_mean_us": round(sync.get("lat_ns", {}).get("mean", 0.0) / 1000.0, 2),
            "sync_lat_p99_us": round(
                sync.get("lat_ns", {}).get("percentile", {}).get("99.000000", 0.0) / 1000.0, 2
            ),
            "raw_job": raw,
        }
        out_path.write_text(json.dumps(summary, indent=2) + "\n")
        print(
            f"FIO {phase}: {summary['write_mib_s']} MiB/s, {summary['write_iops']} IOPS, "
            f"clat p99={summary['write_clat_p99_us']} us, fdatasync p99={summary['sync_lat_p99_us']} us",
            flush=True,
        )
        return summary
    finally:
        if FIO_DIR.exists():
            shutil.rmtree(FIO_DIR, ignore_errors=True)


def collect_host_metadata(head_sha: str, mount_src: str, primary_dev: str, nvme_devs: list[str]) -> dict:
    def cmd_out(cmd):
        return run_cmd(cmd, capture=True, check=False).stdout.strip()

    mdadm_detail = cmd_out(["sudo", "-n", "mdadm", "--detail", "/dev/md/test-ssd"]) if primary_dev.startswith("md") else ""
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
        "raid0_mount_source": mount_src,
        "raid0_device": primary_dev,
        "nvme_devices": nvme_devs,
        "raid0_mount_opts": cmd_out(["findmnt", "-no", "SOURCE,FSTYPE,OPTIONS", str(MOUNT_POINT)]),
        "mdadm_detail": mdadm_detail,
        "head_sha": head_sha,
        "source_patch_sha256": None,
        "default_rustc_version": cmd_out(["rustc", "--version"]),
        "cargo_version": cmd_out(["cargo", "--version"]),
    }


def prepare_checkout(sha: str, cargo_env: dict[str, str]) -> None:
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
    exited_wal_worker_count = sum(1 for _, comm in exited if "wal-io-worker" in comm)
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
        "exited_wal_io_worker_count": exited_wal_worker_count,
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
    devs: list[str],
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
                        win_ds0 = read_all_diskstats(devs)
                elif s0 is not None and now >= t_start + sample_end_s:
                    cand = snapshot_proc_threads(proc.pid)
                    if cand[1]:
                        s1 = cand
                        win_t1 = time.monotonic()
                        win_ds1 = read_all_diskstats(devs)
                    break
                time.sleep(0.05)
            t_stats = (
                compute_thread_stats(s0, s1)
                if (s0 is not None and s1 is not None)
                else {"sample_ok": False, "cpu_sample_incomplete": True}
            )
            win_deltas = (
                diff_all_diskstats(win_ds0, win_ds1)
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
            win_deltas,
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


def make_plan_entry(
    idx: int, phase: str, suite: str, round_idx: int, conc: int, arm: str, build: str
) -> dict:
    spec = ARMS[arm]
    prefix = "rel" if suite == "release" else suite
    run_id = (
        f"{phase}_{prefix}_r{round_idx}_c{conc}_{arm}"
        if suite == "release"
        else f"{phase}_{prefix}_c{conc}_{arm}"
    )
    return {
        "index": idx,
        "run_id": run_id,
        "phase": phase,
        "suite": suite,
        "round": round_idx,
        "cell": f"c{conc}",
        "writers": conc,
        "arm": arm,
        "build": build,
        "lanes": spec["lanes"],
        "w_per_lane": spec["w_per_lane"],
        "w_total": spec["w_total"],
        "p_total": spec["p_total"],
        "expected_flags": spec["expected_flags"],
        "expected_budget": spec["expected_budget"],
        "value_size": VALUE_SIZE,
        "tokio_threads": TOKIO_THREADS,
        "segment_bytes": SEGMENT_BYTES,
        "target_sst_size": TARGET_SST_SIZE,
        "warmup_secs": WARMUP_SECS,
        "measurement_secs": MEASUREMENT_SECS,
        "toykv_env": dict(spec["toykv_env"]),
    }


def build_full_plan() -> list[dict]:
    plan: list[dict] = []
    idx = 0
    for round_idx, order in enumerate(RAID0_ROUND_ORDERS, start=1):
        for conc in CONCURRENCY_LEVELS:
            for arm in order:
                idx += 1
                plan.append(make_plan_entry(idx, "raid0", "release", round_idx, conc, arm, "release"))
    for arm in DIAG_ARMS:
        idx += 1
        plan.append(make_plan_entry(idx, "raid0", "diag", 1, 1024, arm, "diag"))
    for round_idx, order in enumerate(SINGLE_ROUND_ORDERS, start=1):
        for conc in CONCURRENCY_LEVELS:
            for arm in order:
                idx += 1
                plan.append(make_plan_entry(idx, "single", "release", round_idx, conc, arm, "release"))
    return plan


def scan_wal_files(db_dir: Path) -> list[dict]:
    workload_dir = db_dir / "wal_async_point"
    scan_dir = workload_dir if workload_dir.is_dir() else db_dir
    if not scan_dir.is_dir():
        return []
    return sorted(
        [
            {"name": p.name, "size": p.stat().st_size}
            for p in scan_dir.iterdir()
            if p.is_file() and p.name.endswith(".wal")
        ],
        key=lambda x: x["name"],
    )


def write_runs_csv(rows: list[dict]) -> None:
    if not rows:
        return
    with (RESULTS_DIR / "runs.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["raid0", "single"], required=True)
    parser.add_argument("--head-sha", required=True)
    args = parser.parse_args()
    phase = args.phase
    head_sha = args.head_sha.strip()
    if not re.fullmatch(r"[0-9a-f]{40}", head_sha):
        raise RuntimeError(f"Expected 40-char lowercase head SHA, got {head_sha!r}")

    effective_cpus = pin_cpus()
    if phase == "raid0":
        mount_src, primary_dev, nvme_devs = resolve_raid0_devices()
        all_devs = [primary_dev, *nvme_devs]
    else:
        mount_src, primary_dev, nvme_devs = resolve_single_nvme()
        all_devs = [primary_dev]

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / "runs").mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    cargo_env = dict(os.environ)
    cargo_bin = str(Path.home() / ".cargo" / "bin")
    if cargo_bin not in cargo_env.get("PATH", ""):
        cargo_env["PATH"] = f"{cargo_bin}:{cargo_env.get('PATH', '')}"

    full_plan = build_full_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(full_plan, indent=2) + "\n")
    phase_plan = [e for e in full_plan if e["phase"] == phase]

    if phase == "raid0":
        host_meta = collect_host_metadata(head_sha, mount_src, primary_dev, nvme_devs)
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")
    else:
        hm_path = RESULTS_DIR / "host-metadata.json"
        host_meta = json.loads(hm_path.read_text()) if hm_path.exists() else {}
        host_meta["single_mount_source"] = mount_src
        host_meta["single_device"] = primary_dev
        host_meta["single_mount_opts"] = run_cmd(
            ["findmnt", "-no", "SOURCE,FSTYPE,OPTIONS", str(MOUNT_POINT)], capture=True
        ).stdout.strip()
        hm_path.write_text(json.dumps(host_meta, indent=2) + "\n")

    state_path = RESULTS_DIR / "state.json"
    state = (
        json.loads(state_path.read_text())
        if state_path.exists()
        else {"runs_started": 0, "runs_completed": 0, "failed": False, "error": None, "rows": []}
    )
    if phase == "raid0":
        state = {"runs_started": 0, "runs_completed": 0, "failed": False, "error": None, "rows": []}

    failed = bool(state["failed"])
    error_message = state["error"]
    rows: list[dict] = list(state["rows"])
    runs_started = int(state["runs_started"])
    runs_completed = int(state["runs_completed"])

    try:
        builds_path = RESULTS_DIR / "builds.json"
        if phase == "raid0":
            prepare_checkout(head_sha, cargo_env)
            builds = {}
            for label, feature_args in (
                ("release", ["--no-default-features"]),
                ("diag", ["--features", "bench"]),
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
            builds_path.write_text(json.dumps(builds, indent=2) + "\n")
        else:
            builds = json.loads(builds_path.read_text())
            if builds["release"]["sha"] != head_sha:
                raise RuntimeError(
                    f"Cached release binary SHA mismatch: {builds['release']['sha']} != {head_sha}"
                )
            if sha256_file(Path(builds["release"]["path"])) != builds["release"]["sha256"]:
                raise RuntimeError("Cached release binary SHA-256 checksum mismatch")

        run_fio_check(phase, RESULTS_DIR / f"fio-{phase}.json")

        base_env = {k: v for k, v in cargo_env.items() if not k.startswith("TOYKV_")}
        for entry in phase_plan:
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
            if entry["suite"] == "diag":
                cmd.extend(
                    [
                        "--profile",
                        "--mutex-lock-sample-every",
                        str(DIAG_MUTEX_SAMPLE_EVERY),
                        "--mvcc-publication-sample-every",
                        str(DIAG_PUB_SAMPLE_EVERY),
                    ]
                )

            os.sync()
            verify_devices_idle(all_devs)
            ds_before = read_all_diskstats(all_devs)
            runs_started += 1
            print(
                f"[{entry['index']}/{len(full_plan)}] Starting {run_id} "
                f"(phase={phase} build={entry['build']} env={entry['toykv_env']})...",
                flush=True,
            )
            rc, peak_rss_kib, wall_s, t_stats, win_deltas, win_dt_s = run_cmd_with_rusage(
                cmd,
                env={**base_env, **entry["toykv_env"]},
                devs=all_devs,
                stdout_path=run_dir / "stdout.json",
                stderr_path=run_dir / "stderr.log",
                sample_start_s=0.25,
                sample_end_s=1.85,
            )
            ds_after = read_all_diskstats(all_devs)
            disk_deltas = diff_all_diskstats(ds_before, ds_after)
            storage_win = compute_storage_summary(win_deltas, win_dt_s, primary_dev, nvme_devs)

            wal_files = scan_wal_files(db_dir)
            (run_dir / "wal-files.json").write_text(json.dumps(wal_files, indent=2) + "\n")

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
                    raise RuntimeError(f"{run_id}: expected {key}={expected!r}, got {params.get(key)!r}")

            ops = res.get("ops") or 0
            cpu_ms = (res.get("process_cpu_user_ms") or 0.0) + (
                res.get("process_cpu_system_ms") or 0.0
            )
            cpu_us_per_op = (cpu_ms * 1000.0 / ops) if ops > 0 else None

            meta = {
                "run_id": run_id,
                "phase": phase,
                "suite": entry["suite"],
                "round": entry["round"],
                "cell": entry["cell"],
                "writers": entry["writers"],
                "arm": entry["arm"],
                "build": entry["build"],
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
                "diskstats_deltas": disk_deltas,
                "diskstats_window_deltas": win_deltas,
                "storage_window_metrics": storage_win,
                "thread_stats": t_stats,
                "toykv_env": entry["toykv_env"],
                "wal_file_count": len(wal_files),
                "wal_files": wal_files,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            agg = storage_win["nvme_agg"]
            per_dev = storage_win["per_device"]
            prim = per_dev.get(primary_dev, {})
            d0 = per_dev.get(nvme_devs[0], {})
            d1 = per_dev.get(nvme_devs[1], {}) if len(nvme_devs) > 1 else {}

            row = {
                "run_id": run_id,
                "phase": phase,
                "suite": entry["suite"],
                "round": entry["round"],
                "cell": entry["cell"],
                "writers": entry["writers"],
                "arm": entry["arm"],
                "build": entry["build"],
                "lanes": entry["lanes"],
                "w_per_lane": entry["w_per_lane"],
                "w_total": entry["w_total"],
                "p_total": entry["p_total"],
                "v8_header_flags": params.get("v8_header_flags"),
                "v8_data_backend": params.get("v8_data_backend"),
                "pitr_max_unarchived_bytes": params.get("pitr_max_unarchived_bytes"),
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
                "primary_dev": primary_dev,
                "prim_write_mib_s": prim.get("write_mib_s"),
                "prim_write_iops": prim.get("write_iops"),
                "prim_avg_qd": prim.get("avg_qd"),
                "prim_write_await_ms": prim.get("write_await_ms"),
                "prim_flush_await_ms": prim.get("flush_await_ms"),
                "prim_util_pct": prim.get("util_pct"),
                "nvme_agg_write_mib_s": agg.get("write_mib_s"),
                "nvme_agg_write_iops": agg.get("write_iops"),
                "nvme_agg_write_await_ms": agg.get("write_await_ms"),
                "nvme_agg_flush_await_ms": agg.get("flush_await_ms"),
                "nvme_max_util_pct": agg.get("max_util_pct"),
                "nvme0_write_mib_s": d0.get("write_mib_s"),
                "nvme0_util_pct": d0.get("util_pct"),
                "nvme1_write_mib_s": d1.get("write_mib_s"),
                "nvme1_util_pct": d1.get("util_pct"),
                "wal_rotation_retry_count": res.get("wal_rotation_retry_count", 0),
                "pitr_barrier_retry_count": res.get("pitr_barrier_retry_count", 0),
                "wal_file_count": len(wal_files),
            }
            rows.append(row)
            runs_completed += 1
            print(
                f"  -> OK TPS={row['ops_per_sec']:,.1f} P99={row['p99_ms']}ms "
                f"workers={row['wal_io_worker_count']}({row['wal_io_worker_cpu_pct']}%) "
                f"nvme_agg={row['nvme_agg_write_mib_s']}MiB/s {row['nvme_agg_write_iops']}iops "
                f"w_await={row['nvme_agg_write_await_ms']}ms max_util={row['nvme_max_util_pct']}%",
                flush=True,
            )

        write_runs_csv(rows)
    except Exception as exc:
        failed = True
        error_message = f"{type(exc).__name__}: {exc}"
        print(f"ERROR: {error_message}", flush=True)

    state = {
        "runs_started": runs_started,
        "runs_completed": runs_completed,
        "failed": failed,
        "error": error_message,
        "rows": rows,
    }
    state_path.write_text(json.dumps(state, indent=2) + "\n")

    summary = {
        "complete": (not failed and runs_completed == len(full_plan)),
        "planned_runs": len(full_plan),
        "completed_runs": runs_completed,
        "last_phase": phase,
        "head_sha": head_sha,
        "source_patch_sha256": None,
        "error": error_message,
    }
    (RESULTS_DIR / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    remote_exit = {
        "failed": failed,
        "runs_started": runs_started,
        "runs_completed": runs_completed,
        "last_phase": phase,
        "error": error_message,
    }
    (RESULTS_DIR / "remote-exit.json").write_text(json.dumps(remote_exit, indent=2) + "\n")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
