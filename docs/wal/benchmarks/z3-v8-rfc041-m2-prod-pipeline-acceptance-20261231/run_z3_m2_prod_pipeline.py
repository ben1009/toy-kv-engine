#!/usr/bin/env python3
"""RFC 041 M2 Full-Production-Pipeline Z3 Acceptance (1L1W vs 2L2W vs 4L2W vs 4L4W).

Strict fail-closed gates:
- Actual GCP instance machine type MUST equal z3-highmem-16-highlssd (no fallback).
- CPU affinity MUST equal 0..15.
- /mnt/ssd0 and /mnt/ssd1 MUST be distinct ext4 rw,noatime NVMe devices.
- Upfront fio gate on BOTH SSDs: BW >= 1000 MiB/s, fdatasync mean <= 40 us,
  BW asymmetry <= 15%.
- Exact SHA-256 verification for main-prod-pipeline-cli.patch (CLI-only write-perf patch).
- Uniform global TOYKV_WAL_V8_NATIVE_PREP_PERMITS=4 across all 4 arms.
- Fixed 256 MiB aggregate WAL generation budget and 2 GiB unarchived/spool budget.
- Production defaults for H4 (OFF) and leveled compaction (target SST 32 MiB, memtable limit 4).

Plan (60 runs + 2 fio):
- Phase 1 (16 runs): Dual-SSD sustained full pipeline, C=1024, Release, 4 rotated rounds x 4 arms (A..D), warmup=3s, measure=10s.
- Phase 2 (12 runs): Single-SSD sustained full pipeline, C=1024, Release, 3 rotated rounds x 4 arms (A1..D1), warmup=3s, measure=10s.
- Phase 3 (24 runs): Dual-SSD concurrency curve, C=16/128/512, Release, 2 rotated rounds x 3 C x 4 arms (A..D), warmup=2s, measure=6s.
- Phase 4 (8 runs): Full pipeline diagnostics, C=1024, bench build, 1 round x 8 arms (A..D, A1..D1), warmup=3s, measure=10s.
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
import shutil
import subprocess
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

EXPECTED_MACHINE_TYPE = "z3-highmem-16-highlssd"
EXPECTED_CPUS = frozenset(range(16))

FIO_MIN_BW_MIB_S = 1000.0
FIO_MAX_FSYNC_MEAN_US = 40.0
FIO_MAX_BW_DIFF_RATIO = 0.15

SSD0_MOUNT = Path("/mnt/ssd0")
SSD1_MOUNT = Path("/mnt/ssd1")

BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_MAIN = BOOT_WORK_DIR / "repo-main"
RESULTS_DIR = Path.home() / "bench-results" / "z3-m2-prod-pipeline"

REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"

AGG_SEGMENT_BYTES = 256 * 1024 * 1024  # 256 MiB across all lanes
UNARCHIVED_BUDGET_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB
TARGET_SST_SIZE = 32 * 1024 * 1024  # 32 MiB
MEMTABLE_LIMIT = 4
VALUE_SIZE = 1024
LOGICAL_BYTES_PER_OP = 21 + VALUE_SIZE  # format!("k_{key_id:019}") + 1024
P_GLOBAL = 4
TOKIO_THREADS = 10

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")

BASE_ARMS = {
    "A": {"label": "1L1W", "lanes": 1, "workers": 1, "w_per_lane": 1024, "expected_flags": 1},
    "B": {"label": "2L2W", "lanes": 2, "workers": 2, "w_per_lane": 512, "expected_flags": 3},
    "C": {"label": "4L2W", "lanes": 4, "workers": 2, "w_per_lane": 256, "expected_flags": 3},
    "D": {"label": "4L4W", "lanes": 4, "workers": 4, "w_per_lane": 256, "expected_flags": 3},
}

PHASE1_ORDERS = (
    (1, ("A", "B", "C", "D")),
    (2, ("D", "C", "B", "A")),
    (3, ("B", "D", "A", "C")),
    (4, ("C", "A", "D", "B")),
)

PHASE2_ORDERS = (
    (1, ("A1", "B1", "C1", "D1")),
    (2, ("D1", "C1", "B1", "A1")),
    (3, ("B1", "D1", "A1", "C1")),
)

PHASE3_CLIENTS = (16, 128, 512)
PHASE3_ORDERS = (
    (1, ("A", "B", "C", "D")),
    (2, ("D", "C", "B", "A")),
)

PHASE4_ORDER = ("A", "B", "C", "D", "A1", "B1", "C1", "D1")

STALL_PHASE_FIELDS = (
    "pitr_barrier_lock_wait",
    "pitr_admission_stopped",
    "pitr_stop_admission_capture",
    "pitr_reconcile_before_seal",
    "v8_seal_sync_wal",
    "v8_seal_total",
    "pitr_archive_total",
    "archive_read_source",
    "archive_verify_objects",
    "archive_stage_and_sync",
    "flush_wait_state_lock",
    "flush_wait_flush_lock",
    "flush_build_sst",
    "flush_manifest_and_publish",
    "flush_total",
    "flush_pitr_reclaim",
)


def arm_spec(arm: str) -> dict:
    if arm.endswith("1"):
        base = BASE_ARMS[arm[:-1]]
        return {**base, "layout": "single_ssd"}
    base = BASE_ARMS[arm]
    return {**base, "layout": "dual_ssd"}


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


def read_proc_ticks(pid: int) -> int | None:
    try:
        stat_text = Path(f"/proc/{pid}/stat").read_text()
        rest = stat_text.rsplit(")", 1)[1].split()
        return int(rest[11]) + int(rest[12])
    except (OSError, IndexError, ValueError):
        return None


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
        except (OSError, IndexError, ValueError):
            continue
    return out


def count_threads(snap: dict[int, tuple[str, int]]) -> tuple[int, int]:
    workers = sum(1 for comm, _ in snap.values() if "wal-io-worker" in comm)
    tokios = sum(1 for comm, _ in snap.values() if any(comm.startswith(p) for p in TOKIO_PREFIXES))
    return workers, tokios


def classify_comm(comm: str) -> str:
    if "wal-io-worker" in comm:
        return "worker"
    if any(comm.startswith(p) for p in TOKIO_PREFIXES):
        return "tokio"
    return "other"


def read_rss_mib(pid: int) -> float:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return 0.0


def wait4_with_timeout(proc: subprocess.Popen, timeout_s: float) -> tuple[int, int]:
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


def make_plan_row(
    *,
    phase: str,
    kind: str,
    build_key: str,
    suite: str,
    rnd: int,
    arm: str,
    clients: int,
    warmup_secs: int,
    measure_secs: int,
    quiet_s: float,
) -> dict:
    spec = arm_spec(arm)
    seg_bytes = AGG_SEGMENT_BYTES // spec["lanes"]
    prefix = "p4_diag" if phase == "phase4" else phase.replace("phase", "p")
    return {
        "run_id": f"{prefix}_{spec['layout']}_c{clients}_{spec['label']}_r{rnd}_{arm}",
        "phase": phase,
        "kind": kind,
        "build_key": build_key,
        "suite": suite,
        "round": rnd,
        "arm": arm,
        "label": spec["label"],
        "layout": spec["layout"],
        "lanes": spec["lanes"],
        "workers": spec["workers"],
        "w_per_lane": spec["w_per_lane"],
        "expected_flags": spec["expected_flags"],
        "segment_bytes": seg_bytes,
        "clients": clients,
        "warmup_secs": warmup_secs,
        "measure_secs": measure_secs,
        "latency_sample_every": 16,
        "quiet_s": quiet_s,
        "tokio_threads": TOKIO_THREADS,
        "p_global": P_GLOBAL,
    }


def build_plan() -> list[dict]:
    plan: list[dict] = []
    # Phase 1: Dual-SSD sustained full pipeline, C=1024, 4 rotated rounds x 4 arms = 16 runs
    for rnd, order in PHASE1_ORDERS:
        for arm in order:
            plan.append(
                make_plan_row(
                    phase="phase1",
                    kind="formal",
                    build_key="release",
                    suite="dual_c1024",
                    rnd=rnd,
                    arm=arm,
                    clients=1024,
                    warmup_secs=3,
                    measure_secs=10,
                    quiet_s=0.75,
                )
            )
    # Phase 2: Single-SSD sustained full pipeline, C=1024, 3 rotated rounds x 4 arms = 12 runs
    for rnd, order in PHASE2_ORDERS:
        for arm in order:
            plan.append(
                make_plan_row(
                    phase="phase2",
                    kind="formal",
                    build_key="release",
                    suite="single_c1024",
                    rnd=rnd,
                    arm=arm,
                    clients=1024,
                    warmup_secs=3,
                    measure_secs=10,
                    quiet_s=0.75,
                )
            )
    # Phase 3: Dual-SSD concurrency curve, C=16/128/512, 2 rotated rounds x 3 C x 4 arms = 24 runs
    for clients in PHASE3_CLIENTS:
        for rnd, order in PHASE3_ORDERS:
            for arm in order:
                plan.append(
                    make_plan_row(
                        phase="phase3",
                        kind="formal",
                        build_key="release",
                        suite=f"dual_c{clients}",
                        rnd=rnd,
                        arm=arm,
                        clients=clients,
                        warmup_secs=2,
                        measure_secs=6,
                        quiet_s=0.50,
                    )
                )
    # Phase 4: Diagnostics, C=1024, bench build, 1 round x 8 arms = 8 runs
    for arm in PHASE4_ORDER:
        spec = arm_spec(arm)
        plan.append(
            make_plan_row(
                phase="phase4",
                kind="diagnostic",
                build_key="bench",
                suite=f"diag_{spec['layout']}_c1024",
                rnd=1,
                arm=arm,
                clients=1024,
                warmup_secs=3,
                measure_secs=10,
                quiet_s=0.75,
            )
        )
    return plan


def build_all(args) -> dict:
    p_cli = args.patch_main_cli.resolve(strict=True)
    actual = sha256_file(p_cli)
    if actual != args.patch_main_cli_sha256:
        raise RuntimeError(f"patch_main_cli SHA-256 mismatch: {actual} != {args.patch_main_cli_sha256}")

    BIN_DIR.mkdir(parents=True, exist_ok=True)
    if REPO_MAIN.exists():
        shutil.rmtree(REPO_MAIN)
    run_cmd(["git", "clone", "--no-checkout", REPO_URL, str(REPO_MAIN)])
    run_cmd(["git", "checkout", "--detach", args.main_sha], cwd=REPO_MAIN)
    rustc_ver = run_cmd(["rustc", "--version"], cwd=REPO_MAIN, capture=True).stdout.strip()

    run_cmd(["git", "apply", "--check", str(p_cli)], cwd=REPO_MAIN)
    run_cmd(["git", "apply", str(p_cli)], cwd=REPO_MAIN)

    builds: dict[str, dict] = {}
    for key, feat_args in (
        ("release", ["--no-default-features"]),
        ("bench", ["--no-default-features", "--features", "bench"]),
    ):
        t0 = time.monotonic()
        run_cmd(
            ["cargo", "build", "--locked", "--release", *feat_args, "--bin", "write-perf"],
            cwd=REPO_MAIN,
        )
        secs = round(time.monotonic() - t0, 2)
        src = REPO_MAIN / "target" / "release" / "write-perf"
        dst = BIN_DIR / f"write-perf-{key}-{args.main_sha[:8]}"
        shutil.copy2(src, dst)
        builds[key] = {
            "sha": args.main_sha,
            "key": key,
            "path": str(dst),
            "sha256": sha256_file(dst),
            "build_secs": secs,
            "feature_args": feat_args,
            "rustc_version": rustc_ver,
            "patches": [{"name": p_cli.name, "sha256": args.patch_main_cli_sha256}],
        }
    return builds


def dir_stats(root: Path, predicate=None) -> tuple[int, int]:
    count = 0
    total = 0
    if not root.exists():
        return count, total
    for p in root.rglob("*"):
        if not p.is_file():
            continue
        if predicate is not None and not predicate(p):
            continue
        try:
            total += p.stat().st_size
            count += 1
        except OSError:
            continue
    return count, total


def audit_storage(
    *,
    lanes: int,
    layout: str,
    db_path: Path,
    repo_path: Path,
    lane0: Path,
    lane1: Path,
    ssd0_st_dev: int,
    ssd1_st_dev: int,
) -> dict:
    sst_count, sst_bytes = dir_stats(db_path, lambda p: p.suffix == ".sst")
    arch_wal_count, arch_wal_bytes = dir_stats(
        repo_path / "wal",
        lambda p: ".tmp" not in p.name,
    )
    repo_file_count, repo_total_bytes = dir_stats(repo_path)

    placed_st_devs: dict[str, list[int]] = {}
    rem_wal_count = 0
    rem_wal_bytes = 0
    if lanes == 1:
        matches = sorted(db_path.glob("pitr-*.wal"))
        devs = []
        for p in matches:
            st = p.stat()
            if st.st_dev != ssd0_st_dev:
                raise RuntimeError(f"1L WAL {p} st_dev={st.st_dev} != ssd0 {ssd0_st_dev}")
            devs.append(st.st_dev)
            rem_wal_count += 1
            rem_wal_bytes += st.st_size
        placed_st_devs["l00"] = devs
    else:
        for lane_id in range(lanes):
            use_ssd1 = layout == "dual_ssd" and (lane_id % 2 == 1)
            expected_dir = lane1 if use_ssd1 else lane0
            expected_st_dev = ssd1_st_dev if use_ssd1 else ssd0_st_dev
            matches = sorted(expected_dir.glob(f"pitr-l{lane_id:02d}-*.wal"))
            devs = []
            for p in matches:
                st = p.stat()
                if st.st_dev != expected_st_dev:
                    raise RuntimeError(
                        f"lane {lane_id} WAL {p} st_dev={st.st_dev} != expected {expected_st_dev}"
                    )
                devs.append(st.st_dev)
                rem_wal_count += 1
                rem_wal_bytes += st.st_size
            placed_st_devs[f"l{lane_id:02d}"] = devs

    return {
        "sst_count": sst_count,
        "sst_bytes": sst_bytes,
        "archived_wal_count": arch_wal_count,
        "archived_wal_bytes": arch_wal_bytes,
        "archived_generations": arch_wal_count // lanes,
        "repo_file_count": repo_file_count,
        "repo_total_bytes": repo_total_bytes,
        "remaining_active_wal_count": rem_wal_count,
        "remaining_active_wal_bytes": rem_wal_bytes,
        "placed_wal_st_devs": placed_st_devs,
    }


def extract_stall_summary(rfs: dict | None) -> dict:
    if not isinstance(rfs, dict):
        return {}
    out: dict = {
        "rfs_rotation_events": len(rfs.get("rotation_events") or []),
        "rfs_admission_stopped_in_progress_ms": rfs.get("admission_stopped_in_progress_ms"),
    }
    for field in STALL_PHASE_FIELDS:
        entry = rfs.get(field)
        if isinstance(entry, dict):
            out[f"rfs_{field}_count"] = int(entry.get("count", 0))
            out[f"rfs_{field}_total_ms"] = entry.get("total_ms")
            out[f"rfs_{field}_p99_ms"] = entry.get("p99_ms")
    return out


def execute_run(row: dict, build: dict, ssd0_dev: str, ssd1_dev: str, ssd0_st_dev: int, ssd1_st_dev: int) -> dict:
    run_id = row["run_id"]
    layout = row["layout"]
    lanes = row["lanes"]
    warmup_s = int(row["warmup_secs"])
    measure_s = int(row["measure_secs"])
    wait_timeout_s = warmup_s + measure_s + 120

    run_dir0 = SSD0_MOUNT / "work" / run_id
    run_dir1 = SSD1_MOUNT / "work" / run_id
    shutil.rmtree(run_dir0, ignore_errors=True)
    shutil.rmtree(run_dir1, ignore_errors=True)
    run_dir0.mkdir(parents=True, exist_ok=True)
    if layout == "dual_ssd":
        run_dir1.mkdir(parents=True, exist_ok=True)

    db_path = run_dir0 / "db"
    repo_path = (run_dir1 / "repo") if layout == "dual_ssd" else (run_dir0 / "repo")
    lane0 = run_dir0 / "lane0"
    lane1 = (run_dir1 / "lane1") if layout == "dual_ssd" else (run_dir0 / "lane1")
    if lanes >= 2:
        lane0.mkdir(parents=True, exist_ok=True)
        lane1.mkdir(parents=True, exist_ok=True)

    cmd = [
        build["path"],
        "--bench", "wal_async_point",
        "--path", str(db_path),
        "--pitr",
        "--pitr-format", "v8",
        "--pitr-repository", str(repo_path),
        "--wal",
        "--wal-io-mode", "parallel",
        "--compaction", "leveled",
        "--timed-steady",
        "--warmup-secs", str(warmup_s),
        "--measurement-secs", str(measure_s),
        "--no-cleanup",
        "--threads", str(row["clients"]),
        "--value-size", str(VALUE_SIZE),
        "--target-sst-size", str(TARGET_SST_SIZE),
        "--memtable-limit", str(MEMTABLE_LIMIT),
        "--tokio-threads", str(row["tokio_threads"]),
        "--pitr-max-segment-bytes", str(row["segment_bytes"]),
        "--pitr-max-unarchived-bytes", str(UNARCHIVED_BUDGET_BYTES),
        "--latency-sample-every", str(row["latency_sample_every"]),
        "--output", "json",
    ]
    if lanes >= 2:
        cmd.extend(["--wal-v8-lane-dirs", f"{lane0},{lane1}"])

    env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
    env.update(
        TOYKV_WAL_V8_LANES=str(lanes),
        TOYKV_WAL_V8_WORKERS=str(row["workers"]),
        TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=str(row["w_per_lane"]),
        TOYKV_WAL_V8_NATIVE_PREP_PERMITS=str(P_GLOBAL),
    )

    devs = [ssd0_dev, ssd1_dev]
    out_dir = RESULTS_DIR / "runs" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = out_dir / "result.json"
    stderr_path = out_dir / "stderr.log"

    peak_rss_mib = 0.0
    sample_polls = 0
    worker_ticks = 0
    tokio_ticks = 0
    max_workers_seen = 0
    max_tokios_seen = 0
    proc: subprocess.Popen | None = None

    try:
        wait_idle(devs, quiet_s=float(row["quiet_s"]), timeout_s=60.0)
        with stdout_path.open("w") as stdout_f, stderr_path.open("w") as stderr_f:
            t_start = time.monotonic()
            proc = subprocess.Popen(cmd, stdout=stdout_f, stderr=stderr_f, env=env, text=True)

            # Wait for initial worker and tokio threads to spawn (PITR bootstrap + enable).
            t_spawn = None
            spawn_deadline = t_start + 30.0
            while proc.poll() is None:
                cand = read_thread_ticks(proc.pid)
                wc, tc = count_threads(cand)
                if wc >= row["workers"] and tc >= row["tokio_threads"]:
                    t_spawn = time.monotonic()
                    max_workers_seen = max(max_workers_seen, wc)
                    max_tokios_seen = max(max_tokios_seen, tc)
                    break
                if time.monotonic() >= spawn_deadline:
                    raise RuntimeError(
                        f"{run_id}: expected >= {row['workers']} wal-io-workers and >= {row['tokio_threads']} tokio threads"
                    )
                time.sleep(0.02)

            if t_spawn is None:
                rc, _ = wait4_with_timeout(proc, 5.0)
                raise RuntimeError(f"{run_id}: exited before worker spawn (rc={rc}): {stderr_path.read_text()[:500]}")

            # Wait until strictly inside the steady-state measurement window.
            target_t0 = t_spawn + warmup_s + 0.5
            while proc.poll() is None and time.monotonic() < target_t0:
                peak_rss_mib = max(peak_rss_mib, read_rss_mib(proc.pid))
                time.sleep(0.02)

            sample_t0 = time.monotonic()
            sample_start_utc = datetime.now(timezone.utc).isoformat()
            disk_before = read_all_diskstats(devs)
            proc_ticks_before = read_proc_ticks(proc.pid)
            last_ticks = read_thread_ticks(proc.pid)

            sample_dur_target = max(1.0, float(measure_s) - 1.0)
            target_t1 = sample_t0 + sample_dur_target
            while proc.poll() is None and time.monotonic() < target_t1:
                time.sleep(0.05)
                cur = read_thread_ticks(proc.pid)
                wc, tc = count_threads(cur)
                max_workers_seen = max(max_workers_seen, wc)
                max_tokios_seen = max(max_tokios_seen, tc)
                for tid, (comm, ticks_now) in cur.items():
                    prev = last_ticks.get(tid)
                    delta = ticks_now if prev is None else max(0, ticks_now - prev[1])
                    bucket = classify_comm(comm)
                    if bucket == "worker":
                        worker_ticks += delta
                    elif bucket == "tokio":
                        tokio_ticks += delta
                last_ticks = cur
                peak_rss_mib = max(peak_rss_mib, read_rss_mib(proc.pid))
                sample_polls += 1

            sample_t1 = time.monotonic()
            sample_end_utc = datetime.now(timezone.utc).isoformat()
            disk_after = read_all_diskstats(devs)
            proc_ticks_after = read_proc_ticks(proc.pid)

            rc, ru_maxrss_kib = wait4_with_timeout(proc, wait_timeout_s)
            elapsed = time.monotonic() - t_start

        if rc != 0:
            raise RuntimeError(f"{run_id} failed with rc={rc}: {stderr_path.read_text()[:800]}")
        if proc_ticks_before is None or proc_ticks_after is None or sample_polls == 0:
            raise RuntimeError(
                f"{run_id}: incomplete steady-window telemetry (polls={sample_polls}, proc_before={proc_ticks_before}, proc_after={proc_ticks_after})"
            )

        dt_s = sample_t1 - sample_t0
        if dt_s < 0.8 * sample_dur_target:
            raise RuntimeError(f"{run_id}: sample window too short: dt_s={dt_s:.3f} < {0.8 * sample_dur_target:.3f}")

        proc_delta_ticks = max(0, proc_ticks_after - proc_ticks_before)
        proc_sample_cpu_pct = 100.0 * (proc_delta_ticks / CLK_TCK) / dt_s
        worker_cpu_pct = 100.0 * (worker_ticks / CLK_TCK) / dt_s
        tokio_cpu_pct = 100.0 * (tokio_ticks / CLK_TCK) / dt_s
        other_cpu_pct = max(0.0, proc_sample_cpu_pct - worker_cpu_pct - tokio_cpu_pct)

        if tokio_cpu_pct <= 0.0:
            raise RuntimeError(f"{run_id}: tokio_cpu_pct={tokio_cpu_pct} <= 0 (polls={sample_polls})")

        fs_audit = audit_storage(
            lanes=lanes,
            layout=layout,
            db_path=db_path,
            repo_path=repo_path,
            lane0=lane0,
            lane1=lane1,
            ssd0_st_dev=ssd0_st_dev,
            ssd1_st_dev=ssd1_st_dev,
        )

        record = json.loads(stdout_path.read_text())
        params = record["params"]
        if params.get("v8_header_flags") != row["expected_flags"]:
            raise RuntimeError(
                f"{run_id}: v8_header_flags={params.get('v8_header_flags')} != expected {row['expected_flags']}"
            )
        if params.get("pitr_wal_lane_count") != lanes:
            raise RuntimeError(f"{run_id}: pitr_wal_lane_count={params.get('pitr_wal_lane_count')} != {lanes}")
        if params.get("v8_data_backend") != "worker":
            raise RuntimeError(f"{run_id}: v8_data_backend={params.get('v8_data_backend')} != 'worker'")

        deltas = diff_diskstats(disk_before, disk_after)
        m0 = device_metrics(deltas[ssd0_dev], dt_s)
        m1 = device_metrics(deltas[ssd1_dev], dt_s)
        agg_mib_s = round(m0["write_mib_s"] + m1["write_mib_s"], 2)
        agg_iops = round(m0["write_iops"] + m1["write_iops"], 1)

        res = record["result"]
        ops = int(res["ops"])
        ops_total_drain = int(res.get("ops_total_including_drain", ops))
        ops_in_drain = int(res.get("ops_completed_in_drain", max(0, ops_total_drain - ops)))
        tps = float(res["ops_per_sec"])
        proc_cpu_us_per_op = (res["process_cpu_user_ms"] + res["process_cpu_system_ms"]) * 1000.0 / ops if ops > 0 else None
        worker_cpu_us_per_op = (worker_cpu_pct / 100.0) * 1e6 / tps if tps > 0 else None
        tokio_cpu_us_per_op = (tokio_cpu_pct / 100.0) * 1e6 / tps if tps > 0 else None
        other_cpu_us_per_op = (other_cpu_pct / 100.0) * 1e6 / tps if tps > 0 else None
        agg_bytes_per_op = round((agg_mib_s * 1024.0 * 1024.0) / tps, 1) if tps > 0 else None
        agg_iops_per_op = round(agg_iops / tps, 4) if tps > 0 else None
        device_wa = round(agg_bytes_per_op / LOGICAL_BYTES_PER_OP, 3) if agg_bytes_per_op is not None else None
        ru_maxrss_mib = round(ru_maxrss_kib / 1024.0, 2)
        lat = record["latency"]

        barrier_retries = res.get("pitr_barrier_retry_count")
        barrier_wait_ms = res.get("pitr_barrier_retry_wait_ms")
        rot_retries = res.get("wal_rotation_retry_count")
        rot_wait_ms = res.get("wal_rotation_retry_wait_ms")

        diag_extra: dict = {}
        if row["kind"] == "diagnostic":
            wp = res.get("wal_pipeline") or {}
            sync_count = int(wp.get("sync_count", 0))
            frontier_writes = int(wp.get("frontier_writes", 0))
            ops_for_wal = ops_total_drain if res.get("wal_pipeline_includes_drain") else ops
            diag_extra.update(
                {
                    "sync_count": sync_count,
                    "frontier_writes": frontier_writes,
                    "tickets_per_fsync": round(ops_for_wal / sync_count, 3) if sync_count else None,
                    "fsync_per_1k_ops": round(1000.0 * sync_count / ops_for_wal, 3) if ops_for_wal else None,
                }
            )
            diag_extra.update(extract_stall_summary(res.get("rotation_flush_stall")))

        meta = {
            **row,
            "status": "ok",
            "rc": rc,
            "elapsed_s": round(elapsed, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_polls": sample_polls,
            "sample_start_utc": sample_start_utc,
            "sample_end_utc": sample_end_utc,
            "effective_cpus": sorted(os.sched_getaffinity(0)),
            "source_sha": build["sha"],
            "binary_sha256": build["sha256"],
            "thread_cpu": {
                "proc_sample_cpu_pct": round(proc_sample_cpu_pct, 2),
                "wal_io_worker_cpu_pct": round(worker_cpu_pct, 2),
                "tokio_worker_cpu_sum_pct": round(tokio_cpu_pct, 2),
                "other_cpu_pct": round(other_cpu_pct, 2),
                "max_workers_seen": max_workers_seen,
                "max_tokios_seen": max_tokios_seen,
            },
            "disk_ssd0": m0,
            "disk_ssd1": m1,
            "fs_audit": fs_audit,
            "ru_maxrss_kib": ru_maxrss_kib,
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "ops": ops,
            "ops_total_including_drain": ops_total_drain,
            "ops_completed_in_drain": ops_in_drain,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(proc_cpu_us_per_op, 3) if proc_cpu_us_per_op is not None else None,
            "worker_cpu_us_per_op": round(worker_cpu_us_per_op, 4) if worker_cpu_us_per_op is not None else None,
            "tokio_cpu_us_per_op": round(tokio_cpu_us_per_op, 4) if tokio_cpu_us_per_op is not None else None,
            "other_cpu_us_per_op": round(other_cpu_us_per_op, 4) if other_cpu_us_per_op is not None else None,
            "agg_write_mib_s": agg_mib_s,
            "agg_write_iops": agg_iops,
            "agg_bytes_per_op": agg_bytes_per_op,
            "agg_iops_per_op": agg_iops_per_op,
            "device_wa": device_wa,
            "pitr_barrier_retry_count": barrier_retries,
            "pitr_barrier_retry_wait_ms": barrier_wait_ms,
            "wal_rotation_retry_count": rot_retries,
            "wal_rotation_retry_wait_ms": rot_wait_ms,
            "diag_extra": diag_extra,
        }
        (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

        return {
            "run_id": run_id,
            "phase": row["phase"],
            "kind": row["kind"],
            "suite": row["suite"],
            "layout": layout,
            "round": row["round"],
            "arm": row["arm"],
            "label": row["label"],
            "build_key": row["build_key"],
            "lanes": lanes,
            "workers": row["workers"],
            "w_per_lane": row["w_per_lane"],
            "segment_bytes": row["segment_bytes"],
            "clients": row["clients"],
            "ops": ops,
            "ops_total_including_drain": ops_total_drain,
            "ops_completed_in_drain": ops_in_drain,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(proc_cpu_us_per_op, 3) if proc_cpu_us_per_op is not None else None,
            "worker_cpu_us_per_op": round(worker_cpu_us_per_op, 4) if worker_cpu_us_per_op is not None else None,
            "tokio_cpu_us_per_op": round(tokio_cpu_us_per_op, 4) if tokio_cpu_us_per_op is not None else None,
            "other_cpu_us_per_op": round(other_cpu_us_per_op, 4) if other_cpu_us_per_op is not None else None,
            "proc_sample_cpu_pct": round(proc_sample_cpu_pct, 2),
            "wal_io_worker_cpu_pct": round(worker_cpu_pct, 2),
            "tokio_worker_cpu_sum_pct": round(tokio_cpu_pct, 2),
            "other_cpu_pct": round(other_cpu_pct, 2),
            "p50_ms": lat["p50_ms"],
            "p99_ms": lat["p99_ms"],
            "p999_ms": lat["p999_ms"],
            "max_ms": lat.get("max_ms"),
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_polls": sample_polls,
            "pitr_barrier_retry_count": barrier_retries,
            "pitr_barrier_retry_wait_ms": barrier_wait_ms,
            "wal_rotation_retry_count": rot_retries,
            "wal_rotation_retry_wait_ms": rot_wait_ms,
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
            "device_wa": device_wa,
            "sst_count": fs_audit["sst_count"],
            "sst_bytes": fs_audit["sst_bytes"],
            "archived_wal_count": fs_audit["archived_wal_count"],
            "archived_wal_bytes": fs_audit["archived_wal_bytes"],
            "archived_generations": fs_audit["archived_generations"],
            "repo_total_bytes": fs_audit["repo_total_bytes"],
            "remaining_active_wal_count": fs_audit["remaining_active_wal_count"],
            "remaining_active_wal_bytes": fs_audit["remaining_active_wal_bytes"],
            **diag_extra,
        }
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
    parser.add_argument("--main-sha", required=True)
    parser.add_argument("--patch-main-cli", type=Path, required=True)
    parser.add_argument("--patch-main-cli-sha256", required=True)
    args = parser.parse_args()

    if RESULTS_DIR.exists():
        raise RuntimeError(f"Refusing to overwrite existing RESULTS_DIR: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=False)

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
        "main_sha": args.main_sha,
        "patch_main_cli_sha256": args.patch_main_cli_sha256,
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
