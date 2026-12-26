#!/usr/bin/env python3
"""Run 10-run Z3 single-SSD writev coalescing diagnostics + Mixed/Batch64 bytes/op capture."""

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
RESULTS_DIR = MOUNT_POINT / "results" / "step3-pr876-z3"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

PURE_WAL_SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
PURE_WAL_TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
PITR_SEGMENT_BYTES = 512 * 1024 * 1024  # 512 MiB
PITR_TARGET_SST_SIZE = 512 * 1024 * 1024  # 512 MiB

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
EXPECTED_CPUS = frozenset(range(16))

WAL_IO_DELTA_KEYS = [
    "worker_data_sqes_submitted",
    "worker_fsync_sqe_count",
    "worker_deferred_placement_cpu_ns",
    "worker_deferred_stamp_cpu_ns",
    "worker_packed_encode_cpu_ns",
    "worker_packed_data_frames",
    "worker_packed_tickets",
    "worker_solo_deferred_data_frames",
    "worker_deferred_allocator_busy_retries",
    "worker_deferred_extent_pending_stalls",
    "worker_deferred_extent_pending_wait_ns",
    "worker_deferred_extent_pending_fast_skips",
    "worker_ready_frames_at_submit_sum",
    "worker_contiguous_ready_frames_sum",
    "worker_admitted_not_ready_tickets_sum",
    "worker_admitted_not_ready_nonzero_submits",
    "worker_submit_reason_max_iovecs",
    "worker_submit_reason_queue_empty",
    "worker_submit_reason_offset_gap",
    "worker_submit_reason_max_bytes",
    "worker_submit_reason_poisoned",
    "worker_submit_reason_writev_disabled",
    "worker_data_sqe_inflight_at_submit_sum",
    "worker_data_sqe_inflight_zero_submits",
]

WAL_IO_MAX_KEYS = [
    "worker_ready_frames_at_submit_max",
    "worker_contiguous_ready_frames_max",
    "worker_admitted_not_ready_tickets_max",
    "worker_data_sqe_inflight_at_submit_max",
]


def run_cmd(cmd, *, cwd=None, env=None, capture=False, check=True):
    return subprocess.run(cmd, cwd=str(cwd) if cwd else None, env=env, text=True, capture_output=capture, check=check)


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


def collect_host_metadata(mount_src: str, dev: str, sha_b: str, sha_c: str) -> dict:
    def cmd_out(cmd):
        return run_cmd(cmd, capture=True, check=False).stdout.strip()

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
        "mount_opts": cmd_out(["findmnt", "-no", "SOURCE,FSTYPE,OPTIONS", str(MOUNT_POINT)]),
        "source_sha_b": sha_b,
        "source_sha_c": sha_c,
        "source_patch_sha256": None,
    }


def prepare_checkout_and_build(repo_dir: Path, sha: str, label: str, feature_args: list[str], target_dir: Path, cargo_env: dict[str, str]):
    if not (repo_dir / ".git").exists():
        run_cmd(["git", "clone", "https://github.com/ben1009/toy-kv-engine.git", str(repo_dir)])
    run_cmd(["git", "-C", str(repo_dir), "checkout", "--detach", sha])
    head = run_cmd(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], capture=True).stdout.strip()
    if head != sha:
        raise RuntimeError(f"HEAD mismatch: got {head}, expected {sha}")
    dirty = run_cmd(
        ["git", "-C", str(repo_dir), "status", "--porcelain", "--untracked-files=all"],
        capture=True,
    ).stdout.strip()
    if dirty:
        raise RuntimeError(f"Dirty checkout: {repo_dir}")
    bin_path = BIN_DIR / f"write-perf-{sha[:8]}-{label}"
    t0 = time.time()
    print(f"Building {bin_path.name} ({' '.join(feature_args)})...", flush=True)
    run_cmd(["cargo", "build", "--locked", "--release", *feature_args, "--bin", "write-perf"], cwd=repo_dir, env={**cargo_env, "CARGO_TARGET_DIR": str(target_dir)})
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
        return {"sample_ok": False, "sample_dt_s": round(dt, 4)}
    wal_worker_pct = 0.0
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
        "tokio_worker_cpu_sum_pct": round(sum(tokio_pcts), 2),
        "tokio_worker_cpu_max_pct": round(max(tokio_pcts), 2) if tokio_pcts else 0.0,
        "tokio_worker_count": len(tokio_pcts),
        "all_threads_cpu_sum_pct": round(total_pct, 2),
        "exited_thread_count": len(exited),
        "exited_wal_io_worker_count": exited_wal_worker_count,
        "cpu_sample_incomplete": len(exited) > 0,
        "top_threads": per_tid[:10],
    }


def pin_cpus() -> list[int]:
    os.sched_setaffinity(0, EXPECTED_CPUS)
    actual = os.sched_getaffinity(0)
    if actual != EXPECTED_CPUS:
        raise RuntimeError(
            f"Unexpected CPU affinity: expected {sorted(EXPECTED_CPUS)}, got {sorted(actual)}"
        )
    return sorted(actual)


def run_cmd_with_rusage(cmd, *, env, stdout_path: Path, stderr_path: Path, sample_start_s: float, sample_end_s: float):
    t_start = time.monotonic()
    with stdout_path.open("w") as out_f, stderr_path.open("w") as err_f:
        proc = subprocess.Popen(cmd, env=env, stdout=out_f, stderr=err_f, preexec_fn=pin_cpus)
        s0 = s1 = None
        while proc_alive_not_zombie(proc.pid):
            now = time.monotonic()
            if s0 is None and now >= t_start + sample_start_s:
                cand = snapshot_proc_threads(proc.pid)
                if cand[1]:
                    s0 = cand
            elif s0 is not None and now >= t_start + sample_end_s:
                cand = snapshot_proc_threads(proc.pid)
                if cand[1]:
                    s1 = cand
                break
            time.sleep(0.05)
        t_stats = compute_thread_stats(s0, s1) if (s0 is not None and s1 is not None) else {"sample_ok": False}
        _, status, rusage = os.wait4(proc.pid, 0)
        rc = os.waitstatus_to_exitcode(status)
    return rc, int(rusage.ru_maxrss), round(time.monotonic() - t_start, 4), t_stats


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    if start < 0:
        raise RuntimeError(f"No JSON object found in stdout: {text[-400:]!r}")
    return json.loads(text[start:])


def counter_delta(start, end, key: str):
    if not isinstance(start, dict) or not isinstance(end, dict):
        return None
    if key in start and key in end and isinstance(start[key], (int, float)) and isinstance(end[key], (int, float)):
        return int(end[key] - start[key])
    return None


def summarize_run(entry, raw, disk_delta, peak_rss_kib, wall_s, t_stats):
    params = raw.get("params") or {}
    res = raw.get("record", {}).get("result") or raw.get("result") or raw
    wal = res.get("wal_pipeline") or {}
    io_start = wal.get("wal_io_start") or {}
    io_end = wal.get("wal_io_end") or {}
    lat = raw.get("record", {}).get("latency") or raw.get("latency") or {}
    tps = res.get("ops_per_sec")
    ops = res.get("ops")
    cpu_u = res.get("process_cpu_user_ms")
    cpu_s = res.get("process_cpu_system_ms")
    cpu_us_per_op = res.get("cpu_us_per_op")
    if cpu_us_per_op is None and isinstance(ops, (int, float)) and ops > 0:
        cpu_us_per_op = round(((cpu_u or 0.0) + (cpu_s or 0.0)) * 1000.0 / ops, 3)

    bytes_written = disk_delta["sectors_written"] * 512
    warmup_secs = entry.get("warmup_secs") or 0
    bytes_per_op = (
        round(bytes_written / ops, 2)
        if warmup_secs == 0 and isinstance(ops, (int, float)) and ops > 0
        else None
    )
    occ_sum = wal.get("v8_inflight_tickets_event_sampled_occupancy_sum") or 0
    occ_n = wal.get("v8_inflight_tickets_event_sampled_occupancy_samples") or 0

    row = {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "bench": entry["bench"],
        "arm": entry["arm"],
        "cell": entry["cell"],
        "writers": entry["writers"],
        "tokio_threads": entry["tokio_threads"],
        "inflight_window": entry["inflight_window"],
        "value_size": entry["value_size"],
        "measurement_secs": entry["measurement_secs"],
        "build": entry["build"],
        "v8_header_flags": params.get("v8_header_flags"),
        "v8_native_prep_permits": params.get("v8_native_prep_permits"),
        "wall_s": wall_s,
        "ops": ops,
        "tps": round(tps, 1) if isinstance(tps, (int, float)) else tps,
        "p50_ms": lat.get("p50_ms"),
        "p99_ms": lat.get("p99_ms"),
        "p999_ms": lat.get("p999_ms"),
        "max_ms": lat.get("max_ms"),
        "cpu_us_per_op": cpu_us_per_op,
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "bytes_written": bytes_written,
        "bytes_per_op": bytes_per_op,
        "dev_bw_mib_s": round(bytes_written / (1024 * 1024) / wall_s, 2) if wall_s > 0 else None,
        "dev_avg_qd": round(disk_delta["weighted_io_ms"] / (wall_s * 1000.0), 4) if wall_s > 0 else None,
        "wal_io_worker_cpu_pct": t_stats.get("wal_io_worker_cpu_pct"),
        "tokio_worker_cpu_sum_pct": t_stats.get("tokio_worker_cpu_sum_pct"),
        "cpu_sample_incomplete": t_stats.get("cpu_sample_incomplete"),
        "commit_groups": wal.get("commit_groups"),
        "commit_buffers": wal.get("commit_buffers"),
        "cqe_count": wal.get("cqe_count"),
        "native_preparation_wait_ns": wal.get("native_preparation_wait_ns"),
        "avg_inflight_tickets": round(occ_sum / occ_n, 2) if occ_n else None,
    }
    has_wal_io = isinstance(io_end, dict) and "worker_data_sqes_submitted" in io_end
    wal_io_stable = wal.get("wal_io_stable")
    if not has_wal_io:
        row["wal_io_counter_scope"] = "not_captured"
        for k in WAL_IO_DELTA_KEYS:
            row[k] = None
        for k in WAL_IO_MAX_KEYS:
            row[k] = None
        for b in range(1, 17):
            row[f"writev_len_{b}"] = None
        return row

    if wal_io_stable is True:
        row["wal_io_counter_scope"] = "window_delta"
        for k in WAL_IO_DELTA_KEYS:
            d = counter_delta(io_start, io_end, k)
            row[k] = d if (d is not None and d >= 0) else None
        h_start = io_start.get("worker_writev_len_hist") if isinstance(io_start, dict) else None
        h_end = io_end.get("worker_writev_len_hist")
        for b in range(1, 17):
            if isinstance(h_start, list) and isinstance(h_end, list) and len(h_start) > b and len(h_end) > b:
                d = int(h_end[b] - h_start[b])
                row[f"writev_len_{b}"] = d if d >= 0 else None
            else:
                row[f"writev_len_{b}"] = None
    else:
        # Segment rotated between wal_io_start and wal_io_end; cross-segment
        # subtraction is invalid, so record the authoritative final-segment
        # wal_io_end snapshot explicitly under wal_io_counter_scope.
        row["wal_io_counter_scope"] = "final_segment_snapshot"
        for k in WAL_IO_DELTA_KEYS:
            v = io_end.get(k)
            row[k] = int(v) if isinstance(v, (int, float)) else None
        h_end = io_end.get("worker_writev_len_hist")
        for b in range(1, 17):
            if isinstance(h_end, list) and len(h_end) > b:
                row[f"writev_len_{b}"] = int(h_end[b])
            else:
                row[f"writev_len_{b}"] = None

    for k in WAL_IO_MAX_KEYS:
        v = io_end.get(k)
        row[k] = int(v) if isinstance(v, (int, float)) else None
    return row


def build_plan(sha_b: str, sha_c: str) -> list[dict]:
    plan = []
    sha_map = {"b": sha_b, "c": sha_c}

    def add(suite, bench, arm, cell, w, tt, win, val_size, build_kind, warmup_s, measure_s, seg_b, sst_b, *, num=None, wal_batch_size=None, mixed_batch_threads=None, extra_env=None):
        env = {}
        if arm == "b":
            env["TOYKV_WAL_V8_NATIVE_PREP_PERMITS"] = "4"
        if win != 512:
            env["TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS"] = str(win)
        if extra_env:
            env.update(extra_env)
        plan.append({
            "index": len(plan) + 1,
            "run_id": f"{suite}_{cell}_{arm}_t{tt}_w{win}",
            "suite": suite,
            "bench": bench,
            "arm": arm,
            "cell": cell,
            "writers": w,
            "tokio_threads": tt,
            "inflight_window": win,
            "value_size": val_size,
            "warmup_secs": warmup_s,
            "measurement_secs": measure_s,
            "num": num,
            "wal_batch_size": wal_batch_size,
            "mixed_batch_threads": mixed_batch_threads,
            "segment_bytes": seg_b,
            "target_sst_size": sst_b,
            "build": f"{arm}_{build_kind}",
            "source_sha": sha_map[arm],
            "toykv_env": env,
        })

    hl = {"TOYKV_PITR_ARCHIVE_TRANSFER_MODE": "hard_link"}
    # Suite 1: --features bench writev coalescing diagnostics (Arm C, 6 runs)
    add("diag", "wal_async_point", "c", "c16_1k", 16, 8, 512, 1024, "bench", 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE)
    add("diag", "wal_async_point", "c", "c512_1k", 512, 8, 512, 1024, "bench", 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE)
    add("diag", "wal_async_point", "c", "c512_1k", 512, 12, 512, 1024, "bench", 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE)
    add("diag", "wal_async_point", "c", "c1024_1k", 1024, 12, 1024, 1024, "bench", 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE)
    add("diag", "wal_async_point", "c", "c512_256b", 512, 12, 512, 256, "bench", 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE)
    add("diag_pitr", "wal_async_point", "c", "c512_1k_512m", 512, 8, 512, 1024, "bench", 2, 10, PITR_SEGMENT_BYTES, PITR_TARGET_SST_SIZE, extra_env=hl)

    # Suite 2: --no-default-features Mixed + Batch64 bytes/op A/B (Arm B@P=4 vs Arm C, 4 runs)
    for arm in ("b", "c"):
        add("mixed", "wal_mixed_point_batch", arm, "t16_b4_1k", 16, 8, 512, 1024, "release", 0, 0, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE, num=65536, wal_batch_size=64, mixed_batch_threads=4)
    for arm in ("b", "c"):
        add("batch64", "wal_batch_concurrent", arm, "c16_1k", 16, 8, 512, 1024, "release", 0, 0, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE, num=256000, wal_batch_size=64)
    return plan


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sha-b", required=True)
    parser.add_argument("--sha-c", required=True)
    args = parser.parse_args()
    sha_b, sha_c = args.sha_b.strip(), args.sha_c.strip()

    if RESULTS_DIR.exists() and any(RESULTS_DIR.iterdir()):
        raise RuntimeError(f"Refusing to reuse non-empty results directory: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    plan, builds, rows = [], {}, []
    runs_started = 0
    failed = False
    error_msg = None

    try:
        mount_src, dev = detect_single_nvme()
        effective_cpus = pin_cpus()
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(collect_host_metadata(mount_src, dev, sha_b, sha_c), indent=2) + "\n")
        plan = build_plan(sha_b, sha_c)
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

        cargo_env = dict(os.environ)
        cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"

        for arm, sha, label, feat_args in [
            ("b", sha_b, "release", ["--no-default-features"]),
            ("c", sha_c, "release", ["--no-default-features"]),
            ("c", sha_c, "bench", ["--features", "bench"]),
        ]:
            key = f"{arm}_{label}"
            bpath, bsha, bsecs = prepare_checkout_and_build(WORK_DIR / f"repo-{arm}", sha, key, feat_args, WORK_DIR / f"target-{label}", cargo_env)
            builds[key] = {"arm": arm, "sha": sha, "path": str(bpath), "sha256": bsha, "build_secs": bsecs, "feature_args": feat_args}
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
                "--pitr-max-segment-bytes", str(entry["segment_bytes"]),
                "--target-sst-size", str(entry["target_sst_size"]),
                "--latency-sample-every", "10",
                "--output", "json",
                "--bench", entry["bench"],
                "--tokio-threads", str(entry["tokio_threads"]),
            ]
            if entry["bench"] == "wal_async_point":
                cmd.extend([
                    "--timed-steady",
                    "--warmup-secs", str(entry["warmup_secs"]),
                    "--measurement-secs", str(entry["measurement_secs"]),
                ])
                s_start, s_end = (0.25, 1.85) if entry["measurement_secs"] <= 2 else (3.0, 10.5)
            elif entry["bench"] == "wal_mixed_point_batch":
                cmd.extend([
                    "--num", str(entry["num"]),
                    "--wal-batch-size", str(entry["wal_batch_size"]),
                    "--mixed-batch-threads", str(entry["mixed_batch_threads"]),
                ])
                s_start, s_end = (0.25, 1.5)
            else:
                cmd.extend([
                    "--num", str(entry["num"]),
                    "--wal-batch-size", str(entry["wal_batch_size"]),
                ])
                s_start, s_end = (0.25, 1.5)
            os.sync()
            verify_device_idle(dev)
            ds_before = read_diskstats(dev)
            runs_started += 1
            print(f"[{entry['index']}/{len(plan)}] Starting {run_id} (env={entry['toykv_env']})...", flush=True)
            rc, peak_rss_kib, wall_s, t_stats = run_cmd_with_rusage(cmd, env={**base_env, **entry["toykv_env"]}, stdout_path=run_dir / "stdout.json", stderr_path=run_dir / "stderr.log", sample_start_s=s_start, sample_end_s=s_end)
            ds_after = read_diskstats(dev)
            disk_delta = diff_diskstats(ds_before, ds_after)

            meta = {"run_id": run_id, "suite": entry["suite"], "bench": entry["bench"], "arm": entry["arm"], "cell": entry["cell"], "cmd": cmd, "build": entry["build"], "binary_sha256": binfo["sha256"], "source_sha": binfo["sha"], "rc": rc, "wall_s": wall_s, "peak_rss_kib": peak_rss_kib, "effective_cpus": effective_cpus, "diskstats_before": ds_before, "diskstats_after": ds_after, "diskstats_delta": disk_delta, "thread_stats": t_stats, "toykv_env": entry["toykv_env"]}
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")
            if rc != 0:
                stderr_tail = (run_dir / "stderr.log").read_text()[-1500:]
                failed = True
                error_msg = f"Run {run_id} rc={rc}: {stderr_tail}" if error_msg is None else f"{error_msg} | {run_id} rc={rc}"
                print(f"  -> {run_id}: FAILED rc={rc}", flush=True)
                shutil.rmtree(db_dir, ignore_errors=True)
                continue
            raw = extract_json_stdout((run_dir / "stdout.json").read_text())
            (run_dir / "result.json").write_text(json.dumps(raw, indent=2) + "\n")
            row = summarize_run(entry, raw, disk_delta, peak_rss_kib, wall_s, t_stats)
            rows.append(row)
            print(f"  -> {run_id}: tps={row['tps']} bytes/op={row['bytes_per_op']} sqe={row['worker_data_sqes_submitted']} p_eff={row['v8_native_prep_permits']}", flush=True)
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

    (RESULTS_DIR / "summary.json").write_text(json.dumps({"complete": (not failed and len(rows) == len(plan)), "planned_runs": len(plan), "completed_runs": len(rows), "source_sha_b": sha_b, "source_sha_c": sha_c, "builds": builds, "timestamp_utc": datetime.now(timezone.utc).isoformat()}, indent=2) + "\n")
    (RESULTS_DIR / "remote-exit.json").write_text(json.dumps({"failed": failed, "runs_started": runs_started, "planned_runs": len(plan), "completed_runs": len(rows), "error": error_msg, "timestamp_utc": datetime.now(timezone.utc).isoformat()}, indent=2) + "\n")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
