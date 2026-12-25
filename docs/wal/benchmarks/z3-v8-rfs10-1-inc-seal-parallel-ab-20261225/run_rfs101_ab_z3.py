#!/usr/bin/env python3
"""Run 30-run same-host Z3 single-SSD A/B/C verification for PR #868 (RFS10.1).

Two clean detached checkouts at exact merged main SHAs (zero source patches):
- Arm A (RFS10 hard_link baseline): --sha-a with TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link
- Arm B (RFS10.1 zero-env default): --sha-b
- Arm C (RFS10.1 + hard_link archive mode): --sha-b with TOYKV_PITR_ARCHIVE_TRANSFER_MODE=hard_link

Schedule (counterbalanced A/B/C):
- Suite A (18 formal 10s, --no-default-features, 3 counterbalanced reps):
    c512_1k_512m:   Rep1 (a, b, c), Rep2 (b, c, a), Rep3 (c, a, b)
    c512_256b_512m: Rep1 (a, b, c), Rep2 (b, c, a), Rep3 (c, a, b)
- Suite B (6 diag 10s, --features bench, 1 rep):
    c512_1k_512m:   a, b, c
    c512_256b_512m: b, c, a
- Suite C (4 sustained 30s diag, --features bench, Arm B & C):
    c512_1k_512m:   b, c
    c512_256b_512m: b, c
- Suite D (2 formal batch64_t16 runs, --no-default-features, Arm B only):
    batch64_t16_512m: b rep 1, b rep 2 (768,000 ops, 512 MiB WAL segment)
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import platform
import shutil
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "rfs101-ab-z3"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

SEGMENT_BYTES = 512 * 1024 * 1024  # 512 MiB
TARGET_SST_SIZE = 512 * 1024 * 1024  # 512 MiB
BATCH_SIZE = 64
BATCH_TOTAL_OPS = 768_000

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")

STALL_PHASE_NAMES = [
    "pitr_barrier_lock_wait",
    "pitr_admission_stopped",
    "pitr_stop_admission_capture",
    "pitr_reconcile_before_seal",
    "v8_seal_sync_wal",
    "v8_seal_persist_active_boundary",
    "v8_seal_wait_segments_lock",
    "v8_seal_wait_state_lock",
    "v8_seal_wait_active_memtable_lock",
    "v8_seal_prepare",
    "v8_seal_persist_started",
    "v8_seal_install_sidecar",
    "v8_seal_persist_sealed",
    "v8_seal_install_successor",
    "v8_seal_total",
    "pitr_archive_total",
    "flush_wait_state_lock",
    "flush_wait_flush_lock",
    "flush_build_sst",
    "flush_manifest_and_publish",
    "flush_total",
    "flush_hash_sst",
    "flush_drop_memtable",
    "flush_pitr_reclaim",
    "archive_read_source",
    "archive_verify_objects",
    "archive_stage_and_sync",
    "flush_encode_sst",
    "flush_sync_sst",
    "flush_build_trailer",
    "flush_backfill_cache",
]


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


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def detect_single_nvme() -> tuple[str, str]:
    cp = run_cmd(["findmnt", "-no", "SOURCE", str(MOUNT_POINT)], capture=True)
    mount_src = cp.stdout.strip()
    if not mount_src.startswith("/dev/"):
        raise RuntimeError(f"Unexpected mount source for {MOUNT_POINT}: {mount_src!r}")
    dev = Path(mount_src).name
    if "p" in dev and dev.startswith("nvme"):
        base = dev.split("p", 1)[0]
        if (Path("/sys/block") / base).exists():
            dev = base
    return mount_src, dev


def read_diskstats(dev: str) -> dict[str, int]:
    for line in Path("/proc/diskstats").read_text().splitlines():
        parts = line.split()
        if len(parts) >= 14 and parts[2] == dev:
            return {
                "reads_completed": int(parts[3]),
                "sectors_read": int(parts[5]),
                "writes_completed": int(parts[7]),
                "sectors_written": int(parts[9]),
                "io_in_progress": int(parts[11]),
                "io_ms": int(parts[12]),
                "weighted_io_ms": int(parts[13]),
            }
    raise RuntimeError(f"Device {dev} not found in /proc/diskstats")


def diff_diskstats(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    return {k: after[k] - before[k] for k in before}


def verify_device_idle(dev: str, *, quiet_s: float = 1.0, timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    prev = read_diskstats(dev)
    quiet_start = None
    while time.time() < deadline:
        time.sleep(0.25)
        cur = read_diskstats(dev)
        if cur["io_in_progress"] == 0 and cur["writes_completed"] == prev["writes_completed"] and cur["reads_completed"] == prev["reads_completed"]:
            if quiet_start is None:
                quiet_start = time.time()
            if time.time() - quiet_start >= quiet_s:
                return
        else:
            quiet_start = None
        prev = cur
    raise RuntimeError(f"Device {dev} did not become idle within {timeout_s}s")


def collect_host_metadata(mount_src: str, dev: str, sha_a: str, sha_b: str) -> dict:
    def cmd_out(cmd: list[str]) -> str:
        cp = run_cmd(cmd, capture=True, check=False)
        return cp.stdout.strip()

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpu_count": os.cpu_count(),
        "cpu_model": cmd_out(["bash", "-c", "lscpu | sed -n 's/^Model name:[[:space:]]*//p' | head -n1"]),
        "mem_total_kib": cmd_out(["bash", "-c", "awk '/MemTotal/ {print $2}' /proc/meminfo"]),
        "mount_point": str(MOUNT_POINT),
        "mount_source": mount_src,
        "block_device": dev,
        "nvme_list": cmd_out(["sudo", "nvme", "list"]),
        "mount_opts": cmd_out(["findmnt", "-no", "SOURCE,FSTYPE,OPTIONS", str(MOUNT_POINT)]),
        "source_sha_a": sha_a,
        "source_sha_b": sha_b,
        "source_patch_sha256": None,
        "arm_env": {
            "a": {"TOYKV_PITR_ARCHIVE_TRANSFER_MODE": "hard_link"},
            "b": {},
            "c": {"TOYKV_PITR_ARCHIVE_TRANSFER_MODE": "hard_link"},
        },
    }


def prepare_checkout_and_build(
    repo_dir: Path,
    sha: str,
    label: str,
    feature_args: list[str],
    target_dir: Path,
    cargo_env: dict[str, str],
) -> tuple[Path, str, float]:
    if not (repo_dir / ".git").exists():
        run_cmd(["git", "clone", "https://github.com/ben1009/toy-kv-engine.git", str(repo_dir)])
    run_cmd(["git", "-C", str(repo_dir), "checkout", "--detach", sha])
    head = run_cmd(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], capture=True).stdout.strip()
    dirty = run_cmd(["git", "-C", str(repo_dir), "status", "--porcelain"], capture=True).stdout.strip()
    if head != sha:
        raise RuntimeError(f"HEAD mismatch: got {head}, expected {sha}")
    if dirty:
        raise RuntimeError(f"Dirty checkout: {dirty}")

    bin_path = BIN_DIR / f"write-perf-{sha[:8]}-{label}"
    t0 = time.time()
    print(f"Building {bin_path.name} ({' '.join(feature_args)})...", flush=True)
    run_cmd(
        ["cargo", "build", "--locked", "--release", *feature_args, "--bin", "write-perf"],
        cwd=repo_dir,
        env={**cargo_env, "CARGO_TARGET_DIR": str(target_dir)},
    )
    shutil.copy2(target_dir / "release" / "write-perf", bin_path)
    build_s = round(time.time() - t0, 2)
    digest = sha256_file(bin_path)
    print(f"Built {bin_path.name} in {build_s}s (sha256={digest[:12]})", flush=True)
    return bin_path, digest, build_s


def proc_alive_not_zombie(pid: int) -> bool:
    try:
        info = os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        return info is None
    except ChildProcessError:
        return False


def snapshot_proc_threads(pid: int) -> tuple[float, dict[int, tuple[str, int]], int]:
    ts = time.monotonic()
    out: dict[int, tuple[str, int]] = {}
    incomplete = 0
    task_dir = Path(f"/proc/{pid}/task")
    if not task_dir.is_dir():
        return ts, out, incomplete
    for tdir in task_dir.iterdir():
        try:
            tid = int(tdir.name)
            comm = (tdir / "comm").read_text().strip()
            stat_txt = (tdir / "stat").read_text()
            r = stat_txt.rfind(")")
            fields = stat_txt[r + 2 :].split()
            utime = int(fields[11])
            stime = int(fields[12])
            out[tid] = (comm, utime + stime)
        except (OSError, ValueError, IndexError):
            incomplete += 1
            continue
    return ts, out, incomplete


def compute_thread_stats(
    s0: tuple[float, dict[int, tuple[str, int]], int],
    s1: tuple[float, dict[int, tuple[str, int]], int],
) -> dict:
    t0, d0, inc0 = s0
    t1, d1, inc1 = s1
    dt = t1 - t0
    if dt <= 0.05 or not d0 or not d1:
        return {
            "sample_dt_s": round(dt, 4),
            "sample_ok": False,
            "incomplete_s0": inc0,
            "incomplete_s1": inc1,
        }

    per_tid: list[dict] = []
    wal_worker_pct = 0.0
    inc_seal_pct = 0.0
    inc_seal_aux_pct = 0.0
    archive_pct = 0.0
    tokio_pcts: list[float] = []
    extent_pct = 0.0
    total_pct = 0.0
    by_comm: dict[str, float] = {}

    for tid, (comm, ticks1) in d1.items():
        # Include threads spawned lazily during the sample window (0 ticks at t0).
        ticks0 = d0[tid][1] if tid in d0 else 0
        dticks = ticks1 - ticks0
        if dticks < 0:
            continue
        pct = 100.0 * (dticks / (CLK_TCK * dt))
        total_pct += pct
        by_comm[comm] = by_comm.get(comm, 0.0) + pct
        if "wal-io-worker" in comm:
            wal_worker_pct += pct
        elif comm == "v8-inc-seal":
            inc_seal_pct += pct
        elif comm == "v8-inc-seal-aux":
            inc_seal_aux_pct += pct
        elif comm == "v8-pitr-archive":
            archive_pct += pct
        elif any(comm.startswith(p) for p in TOKIO_PREFIXES):
            tokio_pcts.append(pct)
        elif comm.startswith("v8-ext"):
            extent_pct += pct
        if pct >= 1.0:
            per_tid.append({"tid": tid, "comm": comm, "cpu_pct": round(pct, 2)})

    per_tid.sort(key=lambda x: x["cpu_pct"], reverse=True)
    return {
        "sample_ok": True,
        "sample_dt_s": round(dt, 4),
        "threads_sampled": len(d1),
        "incomplete_s0": inc0,
        "incomplete_s1": inc1,
        "wal_io_worker_cpu_pct": round(wal_worker_pct, 2),
        "v8_inc_seal_cpu_pct": round(inc_seal_pct, 2),
        "v8_inc_seal_aux_cpu_pct": round(inc_seal_aux_pct, 2),
        "v8_pitr_archive_cpu_pct": round(archive_pct, 2),
        "tokio_worker_cpu_sum_pct": round(sum(tokio_pcts), 2),
        "tokio_worker_cpu_max_pct": round(max(tokio_pcts), 2) if tokio_pcts else 0.0,
        "tokio_worker_count": len(tokio_pcts),
        "extent_lookahead_cpu_pct": round(extent_pct, 2),
        "all_threads_cpu_sum_pct": round(total_pct, 2),
        "by_comm": {k: round(v, 2) for k, v in sorted(by_comm.items(), key=lambda kv: -kv[1])[:12]},
        "top_threads": per_tid[:12],
    }


def pin_cpus() -> None:
    os.sched_setaffinity(0, set(range(16)))


def run_cmd_with_rusage(
    cmd: list[str],
    *,
    env: dict[str, str],
    stdout_path: Path,
    stderr_path: Path,
    sample_start_s: float = 3.0,
    sample_end_s: float = 10.5,
) -> tuple[int, int, float, dict]:
    t_start = time.monotonic()
    with stdout_path.open("w") as out_f, stderr_path.open("w") as err_f:
        proc = subprocess.Popen(
            cmd,
            env=env,
            stdout=out_f,
            stderr=err_f,
            preexec_fn=pin_cpus,
        )
        s0 = None
        s1 = None
        target_start = t_start + sample_start_s
        target_end = t_start + sample_end_s
        while proc_alive_not_zombie(proc.pid):
            now = time.monotonic()
            if s0 is None and now >= target_start:
                cand = snapshot_proc_threads(proc.pid)
                if cand[1]:
                    s0 = cand
            elif s0 is not None and now >= target_end:
                cand = snapshot_proc_threads(proc.pid)
                if cand[1]:
                    s1 = cand
                break
            time.sleep(0.1)
        if s0 is not None and s1 is not None:
            t_stats = compute_thread_stats(s0, s1)
        else:
            t_stats = {
                "sample_ok": False,
                "pid": proc.pid,
                "got_s0": s0 is not None,
                "got_s1": s1 is not None,
            }
        _, status, rusage = os.wait4(proc.pid, 0)
        rc = os.waitstatus_to_exitcode(status)
    wall_s = round(time.monotonic() - t_start, 4)
    return rc, int(rusage.ru_maxrss), wall_s, t_stats


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    if start < 0:
        raise RuntimeError(f"No JSON object found in stdout: {text[-400:]!r}")
    return json.loads(text[start:])


def counter_delta(start: dict | None, end: dict | None, key: str) -> int | None:
    if not isinstance(start, dict) or not isinstance(end, dict):
        return None
    if key not in start or key not in end:
        return None
    sv = start[key]
    ev = end[key]
    if isinstance(sv, (int, float)) and isinstance(ev, (int, float)):
        return int(ev - sv)
    return None


def summarize_run(entry: dict, raw: dict, disk_delta: dict, peak_rss_kib: int, wall_s: float, t_stats: dict) -> tuple[dict, list[dict]]:
    res = raw.get("record", {}).get("result") or raw.get("result") or raw
    wal = res.get("wal_pipeline") or {}
    io_start = wal.get("wal_io_start") or {}
    io_end = wal.get("wal_io_end") or {}
    stall = res.get("rotation_flush_stall") or {}

    elapsed_ms = res.get("measure_elapsed_ms")
    elapsed_s = round(elapsed_ms / 1000.0, 4) if isinstance(elapsed_ms, (int, float)) else None
    ops = res.get("ops")
    ops_incl_drain = res.get("ops_total_including_drain")
    tps = res.get("ops_per_sec")
    lat = raw.get("record", {}).get("latency") or raw.get("latency") or {}
    if not isinstance(lat, dict):
        lat = {}

    cpu_u = res.get("process_cpu_user_ms")
    cpu_s = res.get("process_cpu_system_ms")
    cpu_us_per_op = res.get("cpu_us_per_op")
    if cpu_us_per_op is None and isinstance(ops, (int, float)) and ops > 0 and (cpu_u is not None or cpu_s is not None):
        cpu_us_per_op = round(((cpu_u or 0.0) + (cpu_s or 0.0)) * 1000.0 / ops, 3)

    commit_bytes = wal.get("commit_bytes")
    commit_buffers = wal.get("commit_buffers")
    wal_bytes_per_op = round(commit_bytes / commit_buffers, 2) if commit_bytes and commit_buffers else None

    bytes_written = disk_delta["sectors_written"] * 512
    dev_bw_mib_s = round(bytes_written / (1024 * 1024) / wall_s, 2) if wall_s > 0 else None
    dev_avg_qd = round(disk_delta["weighted_io_ms"] / (wall_s * 1000.0), 4) if wall_s > 0 else None

    rotation_events = stall.get("rotation_events")
    rotation_event_count = len(rotation_events) if rotation_events is not None else None
    data_sqes = (
        None
        if rotation_event_count is None or rotation_event_count > 0
        else counter_delta(io_start, io_end, "worker_data_sqes_submitted")
    )
    if isinstance(data_sqes, int) and data_sqes < 0:
        data_sqes = None
    fsync_sqes = (
        None
        if rotation_event_count is None or rotation_event_count > 0
        else counter_delta(io_start, io_end, "worker_fsync_sqe_count")
    )
    if isinstance(fsync_sqes, int) and fsync_sqes < 0:
        fsync_sqes = None

    row = {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "mode": entry["mode"],
        "arm": entry["arm"],
        "cell": entry["cell"],
        "rep": entry["rep"],
        "writers": entry["writers"],
        "value_size": entry["value_size"],
        "measurement_secs": entry["measurement_secs"],
        "segment_bytes": SEGMENT_BYTES,
        "build": entry["build"],
        "transfer_mode_env": entry["toykv_env"].get("TOYKV_PITR_ARCHIVE_TRANSFER_MODE", "auto_default"),
        "elapsed_s": elapsed_s,
        "wall_s": wall_s,
        "ops": ops,
        "ops_total_including_drain": ops_incl_drain,
        "tps": round(tps, 1) if isinstance(tps, (int, float)) else tps,
        "avg_ms": lat.get("avg_ms"),
        "p50_ms": lat.get("p50_ms"),
        "p95_ms": lat.get("p95_ms"),
        "p99_ms": lat.get("p99_ms"),
        "p999_ms": lat.get("p999_ms"),
        "max_ms": lat.get("max_ms"),
        "latency_samples": lat.get("samples"),
        "process_cpu_user_ms": cpu_u,
        "process_cpu_system_ms": cpu_s,
        "cpu_us_per_op": cpu_us_per_op,
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "wal_commit_bytes_incl_drain": commit_bytes,
        "wal_commit_buffers_incl_drain": commit_buffers,
        "wal_commit_groups_incl_drain": wal.get("commit_groups"),
        "wal_bytes_per_op_incl_drain": wal_bytes_per_op,
        "wal_pipeline_includes_drain": res.get("wal_pipeline_includes_drain"),
        "worker_data_sqes_submitted": data_sqes,
        "worker_fsync_sqe_count": fsync_sqes,
        "dev_writes_completed": disk_delta["writes_completed"],
        "dev_bytes_written": bytes_written,
        "dev_bw_mib_s": dev_bw_mib_s,
        "dev_avg_qd": dev_avg_qd,
        "wal_io_worker_cpu_pct": t_stats.get("wal_io_worker_cpu_pct"),
        "v8_inc_seal_cpu_pct": t_stats.get("v8_inc_seal_cpu_pct"),
        "v8_inc_seal_aux_cpu_pct": t_stats.get("v8_inc_seal_aux_cpu_pct"),
        "v8_pitr_archive_cpu_pct": t_stats.get("v8_pitr_archive_cpu_pct"),
        "tokio_worker_cpu_sum_pct": t_stats.get("tokio_worker_cpu_sum_pct"),
        "tokio_worker_cpu_max_pct": t_stats.get("tokio_worker_cpu_max_pct"),
        "extent_lookahead_cpu_pct": t_stats.get("extent_lookahead_cpu_pct"),
        "all_threads_cpu_sum_pct": t_stats.get("all_threads_cpu_sum_pct"),
        "drain_elapsed_ms": res.get("drain_elapsed_ms"),
        "admission_stopped_in_progress_ms": stall.get("admission_stopped_in_progress_ms"),
        "rotation_event_count": rotation_event_count,
    }

    for phase in STALL_PHASE_NAMES:
        p = stall.get(phase) or {}
        row[f"{phase}_count"] = p.get("count")
        row[f"{phase}_total_ms"] = (
            round(p["total_ms"], 3)
            if isinstance(p.get("total_ms"), (int, float))
            else (round(p["total_ns"] / 1e6, 3) if isinstance(p.get("total_ns"), (int, float)) else None)
        )
        row[f"{phase}_max_ms"] = (
            round(p["max_ms"], 3)
            if isinstance(p.get("max_ms"), (int, float))
            else (round(p["max_ns"] / 1e6, 3) if isinstance(p.get("max_ns"), (int, float)) else None)
        )

    events = []
    for ev in stall.get("rotation_events") or []:
        events.append({"run_id": entry["run_id"], "arm": entry["arm"], "cell": entry["cell"], "rep": entry["rep"], **ev})

    return row, events


def build_plan(sha_a: str, sha_b: str) -> list[dict]:
    schedule = [
        # Suite A: 18 formal 10s runs (3 counterbalanced reps, --no-default-features)
        ("formal", "point", "a", "c512_1k_512m", 1, 512, 1024, "release", 10),
        ("formal", "point", "b", "c512_1k_512m", 1, 512, 1024, "release", 10),
        ("formal", "point", "c", "c512_1k_512m", 1, 512, 1024, "release", 10),
        ("formal", "point", "a", "c512_256b_512m", 1, 512, 256, "release", 10),
        ("formal", "point", "b", "c512_256b_512m", 1, 512, 256, "release", 10),
        ("formal", "point", "c", "c512_256b_512m", 1, 512, 256, "release", 10),
        ("formal", "point", "b", "c512_1k_512m", 2, 512, 1024, "release", 10),
        ("formal", "point", "c", "c512_1k_512m", 2, 512, 1024, "release", 10),
        ("formal", "point", "a", "c512_1k_512m", 2, 512, 1024, "release", 10),
        ("formal", "point", "b", "c512_256b_512m", 2, 512, 256, "release", 10),
        ("formal", "point", "c", "c512_256b_512m", 2, 512, 256, "release", 10),
        ("formal", "point", "a", "c512_256b_512m", 2, 512, 256, "release", 10),
        ("formal", "point", "c", "c512_1k_512m", 3, 512, 1024, "release", 10),
        ("formal", "point", "a", "c512_1k_512m", 3, 512, 1024, "release", 10),
        ("formal", "point", "b", "c512_1k_512m", 3, 512, 1024, "release", 10),
        ("formal", "point", "c", "c512_256b_512m", 3, 512, 256, "release", 10),
        ("formal", "point", "a", "c512_256b_512m", 3, 512, 256, "release", 10),
        ("formal", "point", "b", "c512_256b_512m", 3, 512, 256, "release", 10),
        # Suite B: 6 diagnostic 10s runs (1 counterbalanced rep, --features bench)
        ("diag", "point", "a", "c512_1k_512m", 1, 512, 1024, "bench", 10),
        ("diag", "point", "b", "c512_1k_512m", 1, 512, 1024, "bench", 10),
        ("diag", "point", "c", "c512_1k_512m", 1, 512, 1024, "bench", 10),
        ("diag", "point", "b", "c512_256b_512m", 1, 512, 256, "bench", 10),
        ("diag", "point", "c", "c512_256b_512m", 1, 512, 256, "bench", 10),
        ("diag", "point", "a", "c512_256b_512m", 1, 512, 256, "bench", 10),
        # Suite C: 4 sustained 30s diagnostic runs (Arm B & C, --features bench)
        ("sustained30", "point", "b", "c512_1k_512m", 1, 512, 1024, "bench", 30),
        ("sustained30", "point", "c", "c512_1k_512m", 1, 512, 1024, "bench", 30),
        ("sustained30", "point", "b", "c512_256b_512m", 1, 512, 256, "bench", 30),
        ("sustained30", "point", "c", "c512_256b_512m", 1, 512, 256, "bench", 30),
        # Suite D: 2 formal batch64_t16 runs on Arm B (512 MiB WAL segment, auto-rotation retry)
        ("batch", "batch", "b", "batch64_t16_512m", 1, 16, 1024, "release", 0),
        ("batch", "batch", "b", "batch64_t16_512m", 2, 16, 1024, "release", 0),
    ]
    plan = []
    for idx, (suite, mode, arm, cell, rep, writers, val_size, build_kind, measure_s) in enumerate(schedule, start=1):
        bin_arm = "a" if arm == "a" else "b"
        toykv_env = {"TOYKV_PITR_ARCHIVE_TRANSFER_MODE": "hard_link"} if arm in ("a", "c") else {}
        plan.append(
            {
                "index": idx,
                "run_id": f"{suite}_{cell}_{arm}_r{rep}",
                "suite": suite,
                "mode": mode,
                "arm": arm,
                "cell": cell,
                "rep": rep,
                "writers": writers,
                "value_size": val_size,
                "measurement_secs": measure_s,
                "build": f"{bin_arm}_{build_kind}",
                "source_sha": sha_a if arm == "a" else sha_b,
                "toykv_env": toykv_env,
            }
        )
    return plan


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sha-a", required=True)
    parser.add_argument("--sha-b", required=True)
    args = parser.parse_args()
    sha_a = args.sha_a.strip()
    sha_b = args.sha_b.strip()

    if RESULTS_DIR.exists() and any(RESULTS_DIR.iterdir()):
        raise RuntimeError(f"Refusing to reuse non-empty results directory: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    plan: list[dict] = []
    builds: dict[str, dict] = {}
    rows: list[dict] = []
    all_events: list[dict] = []
    runs_started = 0
    failed = False
    error_msg = None

    try:
        mount_src, dev = detect_single_nvme()
        host_meta = collect_host_metadata(mount_src, dev, sha_a, sha_b)
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

        plan = build_plan(sha_a, sha_b)
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

        cargo_env = dict(os.environ)
        cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"

        for arm, sha in [("a", sha_a), ("b", sha_b)]:
            repo_dir = WORK_DIR / f"repo-{arm}"
            for label, feat_args in [
                ("release", ["--no-default-features"]),
                ("bench", ["--features", "bench"]),
            ]:
                tdir = WORK_DIR / f"target-{label}"
                build_key = f"{arm}_{label}"
                bpath, bsha, bsecs = prepare_checkout_and_build(
                    repo_dir, sha, build_key, feat_args, tdir, cargo_env
                )
                builds[build_key] = {
                    "arm": arm,
                    "sha": sha,
                    "path": str(bpath),
                    "sha256": bsha,
                    "build_secs": bsecs,
                    "feature_args": feat_args,
                }
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

        base_env = {k: v for k, v in cargo_env.items() if not k.startswith("TOYKV_")}
        for entry in plan:
            run_id = entry["run_id"]
            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)
            db_dir.mkdir(parents=True, exist_ok=True)

            binfo = builds[entry["build"]]
            cmd = [
                binfo["path"],
                "--path", str(db_dir),
                "--threads", str(entry["writers"]),
                "--value-size", str(entry["value_size"]),
                "--pitr",
                "--pitr-format", "v8",
                "--wal",
                "--wal-io-mode", "parallel",
                "--compaction", "none",
                "--memtable-limit", "8",
                "--pitr-max-segment-bytes", str(SEGMENT_BYTES),
                "--target-sst-size", str(TARGET_SST_SIZE),
                "--latency-sample-every", "10",
                "--output", "json",
            ]
            if entry["mode"] == "point":
                cmd += [
                    "--bench", "wal_async_point",
                    "--tokio-threads", "8",
                    "--timed-steady",
                    "--warmup-secs", "2",
                    "--measurement-secs", str(entry["measurement_secs"]),
                ]
                sample_start_s = 5.0 if entry["measurement_secs"] >= 30 else 3.0
                sample_end_s = 28.0 if entry["measurement_secs"] >= 30 else 10.5
            else:
                cmd += [
                    "--bench", "wal_batch_concurrent",
                    "--wal-batch-size", str(BATCH_SIZE),
                    "--num", str(BATCH_TOTAL_OPS),
                ]
                sample_start_s = 0.2
                sample_end_s = 0.6

            run_env = {**base_env, **entry["toykv_env"]}
            os.sync()
            verify_device_idle(dev)
            ds_before = read_diskstats(dev)
            runs_started += 1
            print(
                f"[{entry['index']}/{len(plan)}] Starting {run_id} (sha={binfo['sha'][:8]}, mode={entry['mode']}, env={entry['toykv_env']})...",
                flush=True,
            )
            rc, peak_rss_kib, wall_s, t_stats = run_cmd_with_rusage(
                cmd,
                env=run_env,
                stdout_path=run_dir / "stdout.json",
                stderr_path=run_dir / "stderr.log",
                sample_start_s=sample_start_s,
                sample_end_s=sample_end_s,
            )
            ds_after = read_diskstats(dev)
            disk_delta = diff_diskstats(ds_before, ds_after)

            meta = {
                "run_id": run_id,
                "suite": entry["suite"],
                "mode": entry["mode"],
                "arm": entry["arm"],
                "cell": entry["cell"],
                "rep": entry["rep"],
                "cmd": cmd,
                "build": entry["build"],
                "binary_sha256": binfo["sha256"],
                "source_sha": binfo["sha"],
                "rc": rc,
                "wall_s": wall_s,
                "peak_rss_kib": peak_rss_kib,
                "diskstats_before": ds_before,
                "diskstats_after": ds_after,
                "diskstats_delta": disk_delta,
                "thread_stats": t_stats,
                "toykv_env": entry["toykv_env"],
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            if rc != 0:
                stderr_tail = (run_dir / "stderr.log").read_text()[-1500:]
                meta["status"] = "FAILED"
                meta["stderr_tail"] = stderr_tail
                (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")
                failed = True
                if error_msg is None:
                    error_msg = f"Run {run_id} failed with rc={rc}: {stderr_tail}"
                else:
                    error_msg += f" | {run_id} rc={rc}"
                print(f"  -> {run_id}: FAILED rc={rc}: {stderr_tail[-300:]}", flush=True)
                shutil.rmtree(db_dir, ignore_errors=True)
                continue

            raw = extract_json_stdout((run_dir / "stdout.json").read_text())
            (run_dir / "result.json").write_text(json.dumps(raw, indent=2) + "\n")

            row, events = summarize_run(entry, raw, disk_delta, peak_rss_kib, wall_s, t_stats)
            rows.append(row)
            all_events.extend(events)
            print(
                f"  -> {run_id}: tps={row['tps']} p99={row['p99_ms']}ms p999={row['p999_ms']}ms max={row['max_ms']}ms "
                f"rss={row['peak_rss_mib']}MiB arch_cpu={row['v8_pitr_archive_cpu_pct']}% rot_ev={row['rotation_event_count']} "
                f"bw={row['dev_bw_mib_s']}MiB/s qd={row['dev_avg_qd']}",
                flush=True,
            )
            shutil.rmtree(db_dir, ignore_errors=True)
    except Exception as exc:
        failed = True
        error_msg = str(exc)
        print(f"ERROR: {error_msg}", flush=True)

    if rows:
        with (RESULTS_DIR / "runs.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
    if all_events:
        all_keys: list[str] = []
        for ev in all_events:
            for k in ev.keys():
                if k not in all_keys:
                    all_keys.append(k)
        with (RESULTS_DIR / "rotation_events.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=all_keys, lineterminator="\n")
            w.writeheader()
            w.writerows(all_events)

    summary = {
        "complete": (not failed and len(rows) == len(plan)),
        "planned_runs": len(plan),
        "completed_runs": len(rows),
        "source_sha_a": sha_a,
        "source_sha_b": sha_b,
        "segment_bytes": SEGMENT_BYTES,
        "target_sst_size": TARGET_SST_SIZE,
        "batch_size": BATCH_SIZE,
        "batch_total_ops": BATCH_TOTAL_OPS,
        "builds": builds,
        "rotation_events_count": len(all_events),
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }
    (RESULTS_DIR / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    remote_exit = {
        "failed": failed,
        "runs_started": runs_started,
        "planned_runs": len(plan),
        "completed_runs": len(rows),
        "error": error_msg,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }
    (RESULTS_DIR / "remote-exit.json").write_text(json.dumps(remote_exit, indent=2) + "\n")

    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
