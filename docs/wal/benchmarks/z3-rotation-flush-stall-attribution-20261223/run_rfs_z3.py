#!/usr/bin/env python3
"""Run 8-run sustained-write rotation/flush/PITR stall attribution on GCP Z3 single NVMe SSD.

Clean checkout of the merged main SHA (zero source patches, zero TOYKV_* env vars):
- Suite A (6 diag, --release --features bench, 2 reps x 3 cells):
    c512_1k_512m, c512_256b_512m, c128_1k_512m
- Suite B (2 formal, --release --no-default-features, 1 rep x 2 cells):
    c512_1k_512m, c512_256b_512m

Uses preexec_fn affinity 0..16, os.wait4 for per-child peak RSS, and
os.waitid(WNOWAIT) + incomplete-TID guard for /proc/<pid>/task CPU%.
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
RESULTS_DIR = MOUNT_POINT / "results" / "rfs-z3-attrib"
REPO_DIR = WORK_DIR / "toy-kv-engine"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

SEGMENT_BYTES = 512 * 1024 * 1024  # 512 MiB
TARGET_SST_SIZE = 512 * 1024 * 1024  # 512 MiB

DIAG_CELLS = [
    ("c512_1k_512m", 512, 1024),
    ("c512_256b_512m", 512, 256),
    ("c128_1k_512m", 128, 1024),
]

FORMAL_CELLS = [
    ("c512_1k_512m", 512, 1024),
    ("c512_256b_512m", 512, 256),
]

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
    "flush_build_sst",
    "flush_manifest_and_publish",
    "flush_total",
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
        if cur["writes_completed"] == prev["writes_completed"] and cur["reads_completed"] == prev["reads_completed"]:
            if quiet_start is None:
                quiet_start = time.time()
            if time.time() - quiet_start >= quiet_s:
                return
        else:
            quiet_start = None
        prev = cur
    raise RuntimeError(f"Device {dev} did not become idle within {timeout_s}s")


def collect_host_metadata(mount_src: str, dev: str, pinned_sha: str) -> dict:
    def cmd_out(cmd: list[str]) -> str:
        cp = run_cmd(cmd, capture=True, check=False)
        return cp.stdout.strip()

    head_sha = cmd_out(["git", "-C", str(REPO_DIR), "rev-parse", "HEAD"])
    status = cmd_out(["git", "-C", str(REPO_DIR), "status", "--porcelain"])
    if head_sha != pinned_sha:
        raise RuntimeError(f"HEAD mismatch: got {head_sha}, expected {pinned_sha}")
    if status:
        raise RuntimeError(f"Repo is dirty: {status}")

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "hostname": platform.node(),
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
        "rustc_version": cmd_out(["rustc", "--version"]),
        "cargo_version": cmd_out(["cargo", "--version"]),
        "pinned_sha": pinned_sha,
        "git_head": head_sha,
        "git_dirty": bool(status),
        "source_patch_sha256": None,
        "toykv_env": {},
    }


def build_binary(
    pinned_sha: str,
    label: str,
    feature_args: list[str],
    target_dir: Path,
    cargo_env: dict[str, str],
) -> tuple[Path, str, float]:
    bin_path = BIN_DIR / f"write-perf-{pinned_sha[:8]}-rfs-{label}"
    t0 = time.time()
    print(f"Building {bin_path.name} ({' '.join(feature_args)})...", flush=True)
    run_cmd(
        ["cargo", "build", "--locked", "--release", *feature_args, "--bin", "write-perf"],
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
    tokio_pcts: list[float] = []
    extent_pct = 0.0
    total_pct = 0.0
    by_comm: dict[str, float] = {}

    for tid, (comm, ticks1) in d1.items():
        if tid not in d0:
            continue
        _, ticks0 = d0[tid]
        dticks = ticks1 - ticks0
        if dticks < 0:
            continue
        pct = 100.0 * (dticks / (CLK_TCK * dt))
        total_pct += pct
        by_comm[comm] = by_comm.get(comm, 0.0) + pct
        if "wal-io-worker" in comm:
            wal_worker_pct += pct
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
    sample_threads: bool = True,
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
        t_stats: dict = {}
        if sample_threads:
            s0 = None
            s1 = None
            # Sample during steady-state window (after 2s warmup, before 12s end)
            target_start = t_start + 3.0
            target_end = t_start + 10.5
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
    peak_rss_kib = int(rusage.ru_maxrss)
    return rc, peak_rss_kib, wall_s, t_stats


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    if start < 0:
        raise RuntimeError(f"No JSON object found in stdout: {text[-400:]!r}")
    return json.loads(text[start:])


def get_nested(d: dict | None, *keys, default=None):
    cur = d
    for k in keys:
        if not isinstance(cur, dict) or k not in cur:
            return default
        cur = cur[k]
    return cur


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


def summarize_run(entry: dict, raw: dict, disk_delta: dict, peak_rss_kib: int, wall_s: float, t_stats: dict) -> dict:
    res = raw.get("result") or raw
    wal = res.get("wal_pipeline") or {}
    io_start = wal.get("wal_io_start") or {}
    io_end = wal.get("wal_io_end") or {}
    sync_start = wal.get("wal_sync_start") or {}
    sync_end = wal.get("wal_sync_end") or {}
    stall = res.get("rotation_flush_stall") or {}

    elapsed_ms = res.get("measure_elapsed_ms")
    elapsed_s = round(elapsed_ms / 1000.0, 4) if isinstance(elapsed_ms, (int, float)) else None
    ops = res.get("ops")
    ops_incl_drain = res.get("ops_total_including_drain")
    tps = res.get("ops_per_sec")
    lat = (raw.get("latency") or {}) if isinstance(raw.get("latency"), dict) else {}
    counters = raw.get("counters") or {}

    commit_bytes = wal.get("commit_bytes")
    commit_buffers = wal.get("commit_buffers")
    wal_bytes_per_op = round(commit_bytes / commit_buffers, 2) if commit_bytes and commit_buffers else None

    bytes_written = disk_delta["sectors_written"] * 512
    dev_bw_mib_s = round(bytes_written / (1024 * 1024) / wall_s, 2) if wall_s > 0 else None
    dev_avg_qd = round(disk_delta["weighted_io_ms"] / (wall_s * 1000.0), 4) if wall_s > 0 else None

    rotation_event_count = len(stall.get("rotation_events") or [])
    data_sqes = (
        None
        if rotation_event_count > 0
        else counter_delta(io_start, io_end, "worker_data_sqes_submitted")
    )
    if isinstance(data_sqes, int) and data_sqes < 0:
        data_sqes = None
    fsync_sqes = (
        None
        if rotation_event_count > 0
        else counter_delta(sync_start, sync_end, "worker_fsync_sqe_count")
    )
    if isinstance(fsync_sqes, int) and fsync_sqes < 0:
        fsync_sqes = None

    row = {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "cell": entry["cell"],
        "rep": entry["rep"],
        "writers": entry["writers"],
        "value_size": entry["value_size"],
        "segment_bytes": SEGMENT_BYTES,
        "build": entry["build"],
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
        "process_cpu_user_ms": res.get("process_cpu_user_ms"),
        "process_cpu_system_ms": res.get("process_cpu_system_ms"),
        "cpu_us_per_op": res.get("cpu_us_per_op"),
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
        row[f"{phase}_total_ms"] = round(p["total_ms"], 3) if isinstance(p.get("total_ms"), (int, float)) else (
            round(p["total_ns"] / 1e6, 3) if isinstance(p.get("total_ns"), (int, float)) else None
        )
        row[f"{phase}_max_ms"] = round(p["max_ms"], 3) if isinstance(p.get("max_ms"), (int, float)) else (
            round(p["max_ns"] / 1e6, 3) if isinstance(p.get("max_ns"), (int, float)) else None
        )

    events = []
    for ev in stall.get("rotation_events") or []:
        events.append({"run_id": entry["run_id"], "cell": entry["cell"], "rep": entry["rep"], **ev})

    return row, events


def build_plan() -> list[dict]:
    plan: list[dict] = []
    idx = 0
    # Suite A: 6 diagnostic runs (2 reps x 3 cells)
    for rep in (1, 2):
        for cell, writers, val_size in DIAG_CELLS:
            idx += 1
            plan.append({
                "index": idx,
                "run_id": f"diag_{cell}_r{rep}",
                "suite": "diag",
                "cell": cell,
                "rep": rep,
                "writers": writers,
                "value_size": val_size,
                "build": "bench",
            })
    # Suite B: 2 formal runs (1 rep x 2 cells)
    for cell, writers, val_size in FORMAL_CELLS:
        idx += 1
        plan.append({
            "index": idx,
            "run_id": f"formal_{cell}_r1",
            "suite": "formal",
            "cell": cell,
            "rep": 1,
            "writers": writers,
            "value_size": val_size,
            "build": "release",
        })
    return plan


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pinned-sha", required=True)
    args = parser.parse_args()
    pinned_sha = args.pinned_sha.strip()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    mount_src, dev = detect_single_nvme()
    host_meta = collect_host_metadata(mount_src, dev, pinned_sha)
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

    cargo_env = dict(os.environ)
    cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"

    # Build both binaries from clean checkout
    builds: dict[str, dict] = {}
    for label, feat_args in [
        ("bench", ["--features", "bench"]),
        ("release", ["--no-default-features"]),
    ]:
        tdir = WORK_DIR / f"target-rfs-{label}"
        bpath, bsha, bsecs = build_binary(pinned_sha, label, feat_args, tdir, cargo_env)
        builds[label] = {
            "path": str(bpath),
            "sha256": bsha,
            "build_secs": bsecs,
            "feature_args": feat_args,
        }
    (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

    # Clean env for write-perf: strip any TOYKV_* variables
    run_env = {k: v for k, v in cargo_env.items() if not k.startswith("TOYKV_")}

    rows: list[dict] = []
    all_events: list[dict] = []
    runs_started = 0
    failed = False
    error_msg = None

    try:
        for entry in plan:
            run_id = entry["run_id"]
            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)
            db_dir.mkdir(parents=True, exist_ok=True)

            bpath = builds[entry["build"]]["path"]
            cmd = [
                bpath,
                "--bench", "wal_async_point",
                "--path", str(db_dir),
                "--threads", str(entry["writers"]),
                "--value-size", str(entry["value_size"]),
                "--pitr",
                "--pitr-format", "v8",
                "--wal",
                "--wal-io-mode", "parallel",
                "--compaction", "none",
                "--memtable-limit", "8",
                "--tokio-threads", "8",
                "--pitr-max-segment-bytes", str(SEGMENT_BYTES),
                "--target-sst-size", str(TARGET_SST_SIZE),
                "--timed-steady",
                "--warmup-secs", "2",
                "--measurement-secs", "10",
                "--latency-sample-every", "10",
                "--output", "json",
            ]

            verify_device_idle(dev)
            ds_before = read_diskstats(dev)
            runs_started += 1
            print(f"[{entry['index']}/{len(plan)}] Starting {run_id}...", flush=True)
            rc, peak_rss_kib, wall_s, t_stats = run_cmd_with_rusage(
                cmd,
                env=run_env,
                stdout_path=run_dir / "stdout.json",
                stderr_path=run_dir / "stderr.log",
                sample_threads=True,
            )
            ds_after = read_diskstats(dev)
            disk_delta = diff_diskstats(ds_before, ds_after)

            meta = {
                "run_id": run_id,
                "suite": entry["suite"],
                "cell": entry["cell"],
                "rep": entry["rep"],
                "cmd": cmd,
                "build": entry["build"],
                "binary_sha256": builds[entry["build"]]["sha256"],
                "pinned_sha": pinned_sha,
                "rc": rc,
                "wall_s": wall_s,
                "peak_rss_kib": peak_rss_kib,
                "diskstats_before": ds_before,
                "diskstats_after": ds_after,
                "diskstats_delta": disk_delta,
                "thread_stats": t_stats,
                "toykv_env": {},
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            if rc != 0:
                stderr_tail = (run_dir / "stderr.log").read_text()[-1500:]
                raise RuntimeError(f"Run {run_id} failed with rc={rc}: {stderr_tail}")

            raw = extract_json_stdout((run_dir / "stdout.json").read_text())
            (run_dir / "result.json").write_text(json.dumps(raw, indent=2) + "\n")

            row, events = summarize_run(entry, raw, disk_delta, peak_rss_kib, wall_s, t_stats)
            rows.append(row)
            all_events.extend(events)
            print(
                f"  -> {run_id}: tps={row['tps']} p99={row['p99_us']}us p999={row['p999_us']}us "
                f"rot_ev={row['rotation_event_count']} adm_stop={row.get('pitr_admission_stopped_total_ms')}ms "
                f"seal_prep={row.get('v8_seal_prepare_total_ms')}ms inst_succ={row.get('v8_seal_install_successor_total_ms')}ms",
                flush=True,
            )
            shutil.rmtree(db_dir, ignore_errors=True)
    except Exception as exc:
        failed = True
        error_msg = str(exc)
        print(f"ERROR: {error_msg}", flush=True)

    # Write CSVs
    if rows:
        fieldnames = list(rows[0].keys())
        with (RESULTS_DIR / "runs.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(rows)
    if all_events:
        ev_fields = list(all_events[0].keys())
        with (RESULTS_DIR / "rotation_events.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=ev_fields)
            w.writeheader()
            w.writerows(all_events)

    summary = {
        "complete": (not failed and len(rows) == len(plan)),
        "planned_runs": len(plan),
        "completed_runs": len(rows),
        "pinned_sha": pinned_sha,
        "segment_bytes": SEGMENT_BYTES,
        "target_sst_size": TARGET_SST_SIZE,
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
