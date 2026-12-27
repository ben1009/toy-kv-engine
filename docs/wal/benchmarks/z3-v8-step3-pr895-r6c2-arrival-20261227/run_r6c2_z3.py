#!/usr/bin/env python3
"""Run 17-run R6c-2 Z3 single-SSD frame-arrival and deadline-overshoot diagnostic."""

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
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "step3-r6c2-diag-z3"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
EXPECTED_CPUS = frozenset(range(16))
SAMPLE_ENV = "TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY"
ARRIVAL_STATES = ("idle", "ready", "inflight")
ARRIVAL_SCALAR_FIELDS = (
    "sqes",
    "frames",
    "queue_empty",
    "empty_samples",
    "unpublished_estimate_sum",
    "unplaced_sum",
    "incoming_sum",
    "buffered_sum",
    "pending_extent_sum",
    "head_buffered",
    "tail_held",
    "no_unplaced",
    "offset_gap",
)
COALESCE_KEYS = (
    "worker_writev_coalesce_decision_eligible_polls",
    "worker_writev_coalesce_defer_starts",
    "worker_writev_coalesce_release_target_met",
    "worker_writev_coalesce_release_deadline_expired",
    "worker_writev_coalesce_release_inflight_zero",
    "worker_writev_coalesce_release_no_admitted",
    "worker_writev_coalesce_release_flush_or_stop",
    "worker_writev_coalesce_wait_ns",
)
WAL_DELTA_KEYS = (
    "worker_deferred_placement_cpu_ns",
    "worker_packed_encode_cpu_ns",
    "worker_deferred_stamp_cpu_ns",
    "worker_packed_tickets",
    "worker_packed_data_frames",
    "worker_solo_deferred_data_frames",
    "worker_data_sqes_submitted",
    "worker_data_writev_sqe_count",
    "worker_data_writev_buffers_coalesced",
    "worker_fsync_sqe_count",
    "worker_submit_reason_queue_empty",
    "worker_deferred_allocator_busy_retries",
    "worker_deferred_extent_pending_stalls",
    "worker_deferred_extent_pending_wait_ns",
    "worker_deferred_hol_blocked_polls",
    "worker_deferred_hol_blocked_wall_ns",
    "worker_ready_frames_at_submit_sum",
    "worker_contiguous_ready_frames_sum",
    *COALESCE_KEYS,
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


def detect_single_nvme() -> tuple[str, str]:
    cp = run_cmd(["findmnt", "-no", "SOURCE", str(MOUNT_POINT)], capture=True)
    mount_src = cp.stdout.strip()
    if not mount_src.startswith("/dev/"):
        raise RuntimeError(f"Unexpected mount source for {MOUNT_POINT}: {mount_src!r}")
    resolved = Path(mount_src).resolve(strict=True)
    dev = resolved.name
    if dev.startswith("md") or dev.startswith("dm-"):
        raise RuntimeError(f"Refusing RAID/DM device {resolved} for single-NVMe benchmark")
    match = re.fullmatch(r"(nvme[0-9]+n[0-9]+)(?:p[0-9]+)?", dev)
    if not match or not (Path("/sys/block") / match[1]).is_dir():
        raise RuntimeError(f"Expected a single NVMe namespace, found {dev!r}")
    fs, opts = run_cmd(["findmnt", "-no", "FSTYPE,OPTIONS", str(MOUNT_POINT)], capture=True).stdout.split()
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
        if (
            cur["io_in_progress"] == 0
            and cur["writes_completed"] == prev["writes_completed"]
            and cur["reads_completed"] == prev["reads_completed"]
        ):
            if quiet_start is None:
                quiet_start = time.time()
            if time.time() - quiet_start >= quiet_s:
                return
        else:
            quiet_start = None
        prev = cur
    raise RuntimeError(f"Device {dev} did not become idle within {timeout_s}s")


def collect_host_metadata(mount_src: str, dev: str, source_sha: str) -> dict:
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
        "source_sha": source_sha,
        "source_patch_sha256": None,
    }


def prepare_checkout_and_build(
    repo_dir: Path,
    sha: str,
    target_dir: Path,
    cargo_env: dict[str, str],
):
    if not (repo_dir / ".git").exists():
        run_cmd(["git", "clone", "https://github.com/ben1009/toy-kv-engine.git", str(repo_dir)])
    run_cmd(["git", "-C", str(repo_dir), "fetch", "origin", sha], check=False)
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
    bin_path = BIN_DIR / f"write-perf-{sha[:8]}-bench"
    t0 = time.time()
    print(f"Building {bin_path.name} (--features bench)...", flush=True)
    run_cmd(
        ["cargo", "build", "--locked", "--release", "--features", "bench", "--bin", "write-perf"],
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
        return {"sample_ok": False, "sample_dt_s": round(dt, 4), "cpu_sample_incomplete": True}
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
        "cpu_sample_incomplete": len(exited) > 0 or not any("wal-io-worker" in v[0] for v in d1.values()),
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
        t_stats = (
            compute_thread_stats(s0, s1)
            if (s0 is not None and s1 is not None)
            else {"sample_ok": False, "cpu_sample_incomplete": True}
        )
        _, status, rusage = os.wait4(proc.pid, 0)
        rc = os.waitstatus_to_exitcode(status)
    return rc, int(rusage.ru_maxrss), round(time.monotonic() - t_start, 4), t_stats


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    if start < 0:
        raise RuntimeError(f"No JSON object found in stdout: {text[-400:]!r}")
    return json.loads(text[start:])


def extract_mutex_stats(raw: dict) -> dict:
    res = raw.get("record", {}).get("result") or raw.get("result") or raw
    md = (
        res.get("mutex_lock_diagnostics")
        or raw.get("record", {}).get("mutex_lock_diagnostics")
        or raw.get("mutex_lock_diagnostics")
        or {}
    )
    locks = md.get("locks") if isinstance(md, dict) else None
    out = {}
    if isinstance(locks, list):
        for entry in locks:
            if not isinstance(entry, dict):
                continue
            name = entry.get("name")
            if name in ("reservation_owner_retire", "resource_ledger_retire"):
                out[name] = entry
    return out


def diff_arrival(start: dict, end: dict) -> dict:
    out = {}
    for st in ARRIVAL_STATES:
        sr, er = start[st], end[st]
        row = {}
        for k in ARRIVAL_SCALAR_FIELDS:
            d = int(er[k]) - int(sr[k])
            if d < 0:
                raise RuntimeError(f"Arrival counter reset: {st}.{k} {sr[k]} -> {er[k]}")
            row[k] = d
        hist = [int(er["contiguous_ns_hist"][i]) - int(sr["contiguous_ns_hist"][i]) for i in range(9)]
        if any(v < 0 for v in hist):
            raise RuntimeError(f"Arrival histogram reset: {st}.contiguous_ns_hist")
        row["contiguous_ns_hist"] = hist
        out[st] = row
    dl_ns = int(end["deadline_overshoot_ns"]) - int(start["deadline_overshoot_ns"])
    dl_hist = [int(end["deadline_overshoot_hist"][i]) - int(start["deadline_overshoot_hist"][i]) for i in range(9)]
    if dl_ns < 0 or any(v < 0 for v in dl_hist):
        raise RuntimeError("Arrival deadline overshoot counter reset")
    out["deadline_overshoot_ns"] = dl_ns
    out["deadline_overshoot_hist"] = dl_hist
    return out


def validate_invariants(run_id: str, raw: dict) -> tuple[dict, dict, dict]:
    params = raw.get("params") or {}
    if params.get("v8_header_flags") != 1:
        raise RuntimeError(f"{run_id}: expected v8_header_flags == 1, got {params.get('v8_header_flags')!r}")
    res = raw.get("record", {}).get("result") or raw.get("result") or raw
    wal = res.get("wal_pipeline") or {}
    if not wal.get("wal_io_stable"):
        raise RuntimeError(f"{run_id}: wal_io_stable is not true")
    s, e = wal.get("wal_io_start"), wal.get("wal_io_end")
    if not isinstance(s, dict) or not isinstance(e, dict):
        raise RuntimeError(f"{run_id}: missing wal_io_start / wal_io_end")
    sw, ew = s.get("worker_cpu"), e.get("worker_cpu")
    if not isinstance(sw, dict) or not isinstance(ew, dict):
        raise RuntimeError(f"{run_id}: missing worker_cpu snapshots")
    clock_errors = int(ew["clock_errors"]) - int(sw["clock_errors"])
    if clock_errors != 0:
        raise RuntimeError(f"{run_id}: worker_cpu clock_errors={clock_errors}")
    total_cpu = int(ew["cpu_ns"]) - int(sw["cpu_ns"])
    stage_sum = sum(int(ew["stages"][k]["cpu_ns"]) - int(sw["stages"][k]["cpu_ns"]) for k in ew["stages"])
    if total_cpu <= 0 or stage_sum != total_cpu:
        raise RuntimeError(f"{run_id}: stage_sum ({stage_sum}) != total_cpu ({total_cpu})")
    arrival = diff_arrival(s["worker_arrival"], e["worker_arrival"])
    total_sqes = sum(arrival[st]["sqes"] for st in ARRIVAL_STATES)
    if total_sqes <= 0:
        raise RuntimeError(f"{run_id}: worker_arrival total sqes == 0")
    wal_deltas = {}
    for k in WAL_DELTA_KEYS:
        if k in s and k in e:
            d = int(e[k]) - int(s[k])
            if d < 0:
                raise RuntimeError(f"{run_id}: counter reset for {k}: {s[k]} -> {e[k]}")
            wal_deltas[k] = d
    wc_delta = {
        "clock_read_ns_calibrated": ew.get("clock_read_ns_calibrated"),
        "sample_every": ew.get("sample_every"),
        "loop_iterations": int(ew["loop_iterations"]) - int(sw["loop_iterations"]),
        "clock_errors": clock_errors,
        "cpu_ns": total_cpu,
        "wall_ns": int(ew["wall_ns"]) - int(sw["wall_ns"]),
        "work": {k: int(ew["work"][k]) - int(sw["work"][k]) for k in ew["work"] if k in sw["work"]},
        "stages": {
            k: {
                "cpu_ns": int(ew["stages"][k]["cpu_ns"]) - int(sw["stages"][k]["cpu_ns"]),
                "calls": int(ew["stages"][k]["calls"]) - int(sw["stages"][k]["calls"]),
            }
            for k in ew["stages"]
        },
    }
    return arrival, wal_deltas, wc_delta


def summarize_run(entry, raw, arrival, wal_deltas, wc_delta, disk_delta, peak_rss_kib, wall_s, t_stats) -> dict:
    params = raw.get("params") or {}
    res = raw.get("record", {}).get("result") or raw.get("result") or raw
    wal = res.get("wal_pipeline") or {}
    lat = raw.get("record", {}).get("latency") or raw.get("latency") or {}
    tps = res.get("ops_per_sec")
    ops = res.get("ops")
    wal_worker_pct = t_stats.get("wal_io_worker_cpu_pct")
    cpu_incomplete = t_stats.get("cpu_sample_incomplete")
    w_ns_op = (
        round((wal_worker_pct / 100.0) * 1e9 / tps, 2)
        if isinstance(wal_worker_pct, (int, float)) and not cpu_incomplete and isinstance(tps, (int, float)) and tps > 0
        else None
    )
    data_sqes = wal_deltas.get("worker_data_sqes_submitted")
    packed_frames = wal_deltas.get("worker_packed_data_frames")
    solo_frames = wal_deltas.get("worker_solo_deferred_data_frames")
    packed_tickets = wal_deltas.get("worker_packed_tickets")
    fsync_sqes = wal_deltas.get("worker_fsync_sqe_count")
    frames_per_sqe = (
        round((packed_frames + solo_frames) / data_sqes, 4)
        if data_sqes and packed_frames is not None and solo_frames is not None
        else None
    )
    # All runs here are single-frame wal_async_point writes; ops / fsync also avoids omitting solo tickets.
    tickets_per_group = (
        round((packed_tickets + solo_frames) / fsync_sqes, 4)
        if fsync_sqes and packed_tickets is not None and solo_frames is not None
        else None
    )
    defers = wal_deltas.get("worker_writev_coalesce_defer_starts", 0)
    wait_ns = wal_deltas.get("worker_writev_coalesce_wait_ns", 0)
    dl_expired = wal_deltas.get("worker_writev_coalesce_release_deadline_expired", 0)
    dl_cnt = sum(arrival["deadline_overshoot_hist"])
    overshoot_mean_us = round(arrival["deadline_overshoot_ns"] / dl_cnt / 1000.0, 3) if dl_cnt > 0 else None

    row = {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "cell": entry["cell"],
        "arm": entry["arm"],
        "rep": entry["rep"],
        "target": entry["coalesce_target"],
        "max_wait_us": entry["coalesce_max_wait_us"],
        "v8_header_flags": params.get("v8_header_flags"),
        "v8_native_prep_permits": params.get("v8_native_prep_permits"),
        "wall_s": wall_s,
        "ops": ops,
        "tps": round(tps, 1) if isinstance(tps, (int, float)) else tps,
        "p50_ms": lat.get("p50_ms"),
        "p99_ms": lat.get("p99_ms"),
        "p999_ms": lat.get("p999_ms"),
        "max_ms": lat.get("max_ms"),
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "dev_bw_mib_s": round(disk_delta["sectors_written"] * 512 / (1024 * 1024) / wall_s, 2) if wall_s > 0 else None,
        "dev_avg_qd": round(disk_delta["weighted_io_ms"] / (wall_s * 1000.0), 4) if wall_s > 0 else None,
        "wal_io_worker_cpu_pct": wal_worker_pct,
        "worker_cpu_ns_per_op": w_ns_op,
        "cpu_sample_incomplete": cpu_incomplete,
        "data_sqes_submitted": data_sqes,
        "frames_per_sqe": frames_per_sqe,
        "fsync_sqe_count": fsync_sqes,
        "tickets_per_group": tickets_per_group,
        "inflight_groups_max": wal.get("inflight_groups_max"),
        "defer_starts": defers,
        "mean_wait_us": round(wait_ns / defers / 1000.0, 3) if defers > 0 else None,
        "deadline_expired": dl_expired,
        "overshoot_count": dl_cnt,
        "overshoot_mean_us": overshoot_mean_us,
        "sampled_loops": wc_delta["work"].get("sampled_loops"),
        "loop_wall_ns_mean": (
            round(wc_delta["wall_ns"] / wc_delta["work"]["sampled_loops"], 1)
            if wc_delta["work"].get("sampled_loops")
            else None
        ),
    }
    for st in ARRIVAL_STATES:
        ar = arrival[st]
        es = ar["empty_samples"]
        succ = sum(ar["contiguous_ns_hist"]) + ar["offset_gap"]
        row[f"{st}_sqes"] = ar["sqes"]
        row[f"{st}_frames_per_sqe"] = round(ar["frames"] / ar["sqes"], 4) if ar["sqes"] > 0 else None
        row[f"{st}_queue_empty"] = ar["queue_empty"]
        row[f"{st}_empty_samples"] = es
        row[f"{st}_offset_gap"] = ar["offset_gap"]
        for idx, label in ((1, "2us"), (2, "5us"), (3, "10us"), (4, "20us")):
            cnt = sum(ar["contiguous_ns_hist"][: idx + 1])
            row[f"{st}_contig_le_{label}_pct"] = round(100.0 * cnt / succ, 2) if succ > 0 else None
        row[f"{st}_unplaced_mean"] = round(ar["unplaced_sum"] / es, 2) if es > 0 else None
        row[f"{st}_incoming_mean"] = round(ar["incoming_sum"] / es, 2) if es > 0 else None
        row[f"{st}_buffered_mean"] = round(ar["buffered_sum"] / es, 2) if es > 0 else None
        row[f"{st}_pending_extent_mean"] = round(ar["pending_extent_sum"] / es, 2) if es > 0 else None
        row[f"{st}_unpublished_est_mean"] = round(ar["unpublished_estimate_sum"] / es, 2) if es > 0 else None
    return row


def build_plan(source_sha: str) -> list[dict]:
    plan = []

    def add(suite, cell, arm, rep, w, tt, vs, target, max_wait_us):
        env = {SAMPLE_ENV: "64"}
        if target > 0 or max_wait_us > 0:
            env["TOYKV_WAL_V8_DATA_WRITEV_COALESCE_TARGET"] = str(target)
            env["TOYKV_WAL_V8_DATA_WRITEV_COALESCE_MAX_WAIT_US"] = str(max_wait_us)
        plan.append({
            "index": len(plan) + 1,
            "run_id": f"{suite}_{cell}_{arm}_r{rep}",
            "suite": suite,
            "cell": cell,
            "arm": arm,
            "rep": rep,
            "writers": w,
            "tokio_threads": tt,
            "value_size": vs,
            "coalesce_target": target,
            "coalesce_max_wait_us": max_wait_us,
            "segment_bytes": SEGMENT_BYTES,
            "target_sst_size": TARGET_SST_SIZE,
            "warmup_secs": 0,
            "measurement_secs": 2,
            "source_sha": source_sha,
            "toykv_env": env,
        })

    # Suite 1: 9 arrival baseline runs (coalescing disabled 0/0)
    for rep in (1, 2, 3):
        add("arrival", "c512_1k_t12", "a_0_0", rep, 512, 12, 1024, 0, 0)
        add("arrival", "c512_256b_t12", "a_0_0", rep, 512, 12, 256, 0, 0)
        add("arrival", "c16_1k_t8", "a_0_0", rep, 16, 8, 1024, 0, 0)

    # Suite 2: 8 coalescing deadline overshoot runs (4/2 and 4/5)
    for rep in (1, 2):
        add("coalesce", "c512_1k_t12", "b_4_2", rep, 512, 12, 1024, 4, 2)
        add("coalesce", "c512_1k_t12", "c_4_5", rep, 512, 12, 1024, 4, 5)
        add("coalesce", "c512_256b_t12", "b_4_2", rep, 512, 12, 256, 4, 2)
        add("coalesce", "c512_256b_t12", "c_4_5", rep, 512, 12, 256, 4, 5)

    return plan


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-sha", required=True)
    args = parser.parse_args()
    source_sha = args.source_sha.strip()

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
        host_meta = collect_host_metadata(mount_src, dev, source_sha)
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

        plan = build_plan(source_sha)
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

        cargo_env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
        cargo_env["CARGO_PROFILE_RELEASE_DEBUG"] = "1"
        cargo_env["CARGO_PROFILE_RELEASE_STRIP"] = "none"
        cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"

        bpath, bsha, bsecs = prepare_checkout_and_build(
            WORK_DIR / "repo",
            source_sha,
            WORK_DIR / "target-bench",
            cargo_env,
        )
        builds["bench"] = {
            "sha": source_sha,
            "path": str(bpath),
            "sha256": bsha,
            "build_secs": bsecs,
            "feature_args": ["--features", "bench"],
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

            cmd = [
                str(bpath),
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
                "--bench", "wal_async_point",
                "--tokio-threads", str(entry["tokio_threads"]),
                "--timed-steady",
                "--warmup-secs", str(entry["warmup_secs"]),
                "--measurement-secs", str(entry["measurement_secs"]),
                "--profile",
                "--mutex-lock-sample-every", "64",
            ]
            os.sync()
            verify_device_idle(dev)
            ds_before = read_diskstats(dev)
            runs_started += 1
            print(f"[{entry['index']}/{len(plan)}] Starting {run_id} (env={entry['toykv_env']})...", flush=True)
            rc, peak_rss_kib, wall_s, t_stats = run_cmd_with_rusage(
                cmd,
                env={**base_env, **entry["toykv_env"]},
                stdout_path=run_dir / "stdout.json",
                stderr_path=run_dir / "stderr.log",
                sample_start_s=0.25,
                sample_end_s=1.85,
            )
            ds_after = read_diskstats(dev)
            disk_delta = diff_diskstats(ds_before, ds_after)
            meta = {
                "run_id": run_id,
                "suite": entry["suite"],
                "cell": entry["cell"],
                "arm": entry["arm"],
                "rep": entry["rep"],
                "cmd": cmd,
                "binary_sha256": bsha,
                "source_sha": source_sha,
                "rc": rc,
                "wall_s": wall_s,
                "peak_rss_kib": peak_rss_kib,
                "effective_cpus": effective_cpus,
                "diskstats_before": ds_before,
                "diskstats_after": ds_after,
                "diskstats_delta": disk_delta,
                "thread_stats": t_stats,
                "toykv_env": entry["toykv_env"],
            }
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
            arrival, wal_deltas, wc_delta = validate_invariants(run_id, raw)
            mstats = extract_mutex_stats(raw)
            (run_dir / "mutex-retire.json").write_text(json.dumps(mstats, indent=2) + "\n")
            row = summarize_run(entry, raw, arrival, wal_deltas, wc_delta, disk_delta, peak_rss_kib, wall_s, t_stats)
            rows.append(row)
            print(
                f"  -> {run_id}: tps={row['tps']} f_sqe={row['frames_per_sqe']} "
                f"inf_10us={row['inflight_contig_le_10us_pct']}% "
                f"wait={row['mean_wait_us']}us ovs={row['overshoot_mean_us']}us",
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

    (RESULTS_DIR / "summary.json").write_text(
        json.dumps(
            {
                "complete": (not failed and len(rows) == len(plan)),
                "planned_runs": len(plan),
                "completed_runs": len(rows),
                "source_sha": source_sha,
                "builds": builds,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        )
        + "\n"
    )
    (RESULTS_DIR / "remote-exit.json").write_text(
        json.dumps(
            {
                "failed": failed,
                "runs_started": runs_started,
                "planned_runs": len(plan),
                "completed_runs": len(rows),
                "error": error_msg,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        )
        + "\n"
    )
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
