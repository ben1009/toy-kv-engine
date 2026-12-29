#!/usr/bin/env python3
"""RFC 041 Z3 Independent Dual-SSD Shared WAL Worker Busy-Spin Fix A/B (30 runs + 2 fio)."""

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

SSD0_MOUNT = Path("/mnt/ssd0")
SSD1_MOUNT = Path("/mnt/ssd1")

BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_DIR = BOOT_WORK_DIR / "repo"
RESULTS_DIR = Path.home() / "bench-results" / "waitfix"

SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
VALUE_SIZE = 1024
P_TOTAL = 4
EXPECTED_FLAGS = 3
MEASUREMENT_SECS = 2
WARMUP_SECS = 0
LATENCY_SAMPLE_EVERY = 10
WORKER_CPU_SAMPLE_EVERY = 64

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
EXPECTED_CPUS = frozenset(range(16))

STAGE_NAMES = (
    "command_drain",
    "incoming_reorder",
    "placement",
    "encode",
    "stamp",
    "extent",
    "group_build",
    "group_enqueue",
    "sqe_stage",
    "ring_submit",
    "cq_reap",
    "completion",
    "digest",
    "durability",
    "retirement",
    "buffer_recycle",
    "wakeup",
    "poll",
    "deferred_poll_glue",
    "loop_glue",
    "other",
)

ARMS = {
    "A": {
        "label": "2L_2W",
        "lanes": 2,
        "workers": 2,
        "w_per_lane": 512,
        "w_total": 1024,
        "clients": 1024,
        "tokio_threads": 10,
        "extra_env": {},
    },
    "C_OLD": {
        "label": "4L_2W_OLD",
        "lanes": 4,
        "workers": 2,
        "w_per_lane": 256,
        "w_total": 1024,
        "clients": 1024,
        "tokio_threads": 10,
        "extra_env": {
            "TOYKV_WAL_V8_SHARED_WAIT_CHECK_DEFERRED": "1",
        },
    },
    "C_FIX": {
        "label": "4L_2W_FIX",
        "lanes": 4,
        "workers": 2,
        "w_per_lane": 256,
        "w_total": 1024,
        "clients": 1024,
        "tokio_threads": 10,
        "extra_env": {
            "TOYKV_WAL_V8_SHARED_WAIT_CHECK_DEFERRED": "0",
        },
    },
    "D_OLD": {
        "label": "4L_2W_H4_OLD",
        "lanes": 4,
        "workers": 2,
        "w_per_lane": 256,
        "w_total": 1024,
        "clients": 1024,
        "tokio_threads": 10,
        "extra_env": {
            "TOYKV_WAL_V8_PLACEMENT_BATCH_MIN_TICKETS": "6",
            "TOYKV_WAL_V8_PLACEMENT_BATCH_MAX_WAIT_US": "100",
            "TOYKV_WAL_V8_COALESCING": "point-target20",
            "TOYKV_WAL_V8_WORKER_COALESCE_US": "200",
            "TOYKV_WAL_V8_SHARED_WAIT_CHECK_DEFERRED": "1",
        },
    },
    "D_FIX": {
        "label": "4L_2W_H4_FIX",
        "lanes": 4,
        "workers": 2,
        "w_per_lane": 256,
        "w_total": 1024,
        "clients": 1024,
        "tokio_threads": 10,
        "extra_env": {
            "TOYKV_WAL_V8_PLACEMENT_BATCH_MIN_TICKETS": "6",
            "TOYKV_WAL_V8_PLACEMENT_BATCH_MAX_WAIT_US": "100",
            "TOYKV_WAL_V8_COALESCING": "point-target20",
            "TOYKV_WAL_V8_WORKER_COALESCE_US": "200",
            "TOYKV_WAL_V8_SHARED_WAIT_CHECK_DEFERRED": "0",
        },
    },
}

SUITE_ROUND_ORDERS = (
    ("release", "release", 1, ("A", "C_OLD", "C_FIX", "D_OLD", "D_FIX")),
    ("release", "release", 2, ("C_FIX", "D_FIX", "A", "C_OLD", "D_OLD")),
    ("release", "release", 3, ("D_OLD", "A", "D_FIX", "C_FIX", "C_OLD")),
    ("release", "release", 4, ("D_FIX", "C_OLD", "D_OLD", "A", "C_FIX")),
    ("bench_nosamp", "bench", 1, ("A", "C_OLD", "C_FIX", "D_OLD", "D_FIX")),
    ("bench_cpu64", "bench", 1, ("D_FIX", "D_OLD", "C_FIX", "C_OLD", "A")),
)

LANE_COUNTER_FIELDS = (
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
    "worker_deferred_hol_blocked_polls",
    "worker_deferred_hol_blocked_wall_ns",
    "worker_deferred_extent_pending_stalls",
    "worker_deferred_extent_pending_wait_ns",
    "worker_deferred_extent_pending_fast_skips",
    "worker_deferred_allocator_busy_retries",
    "worker_submit_reason_max_iovecs",
    "worker_submit_reason_queue_empty",
    "worker_submit_reason_offset_gap",
    "worker_submit_reason_max_bytes",
    "worker_submit_reason_poisoned",
    "worker_submit_reason_writev_disabled",
    "worker_ready_frames_at_submit_sum",
    "worker_contiguous_ready_frames_sum",
    "worker_admitted_not_ready_tickets_sum",
    "worker_admitted_not_ready_nonzero_submits",
    "worker_data_sqe_inflight_at_submit_sum",
    "worker_data_sqe_inflight_zero_submits",
    "worker_writev_coalesce_decision_eligible_polls",
    "worker_writev_coalesce_defer_starts",
    "worker_writev_coalesce_release_target_met",
    "worker_writev_coalesce_release_deadline_expired",
    "worker_writev_coalesce_release_inflight_zero",
    "worker_writev_coalesce_release_no_admitted",
    "worker_writev_coalesce_release_flush_or_stop",
    "worker_writev_coalesce_wait_ns",
    "worker_deferred_placement_cpu_ns",
    "worker_deferred_stamp_cpu_ns",
    "worker_packed_encode_cpu_ns",
    "worker_wait_ring_cqe",
    "worker_wait_command",
    "worker_wait_both",
    "worker_wait_timeout",
    "worker_wait_immediate_command",
    "worker_wait_immediate_deadline",
)

WORK_FIELDS = (
    "sampled_loops",
    "incoming_tickets",
    "placed_tickets",
    "placed_frames",
    "groups_built",
    "groups_enqueued",
    "data_sqes",
    "cqes",
    "durability_groups",
    "retired_tickets",
    "buffer_recycles",
    "wakeups",
    "empty_cq_polls",
    "empty_work_loops",
    "sampler_clock_reads",
    "auxiliary_clock_reads",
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


def stop_and_reap(proc: subprocess.Popen | None, timeout_s: float = 5.0) -> None:
    if proc is None or proc.poll() is not None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=timeout_s)
    except OSError:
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


def build_plan() -> list[dict]:
    plan = []
    for suite, profile, rnd, order in SUITE_ROUND_ORDERS:
        for arm in order:
            spec = ARMS[arm]
            plan.append(
                {
                    "run_id": f"{suite}_{spec['label'].lower()}_r{rnd}_{arm}",
                    "suite": suite,
                    "profile": profile,
                    "round": rnd,
                    "arm": arm,
                    "label": spec["label"],
                    "lanes": spec["lanes"],
                    "workers": spec["workers"],
                    "w_per_lane": spec["w_per_lane"],
                    "w_total": spec["w_total"],
                    "clients": spec["clients"],
                    "tokio_threads": spec["tokio_threads"],
                    "p_total": P_TOTAL,
                    "extra_env": spec["extra_env"],
                }
            )
    return plan


def build_binaries(base_sha: str, patch_path: Path, expected_patch_sha: str) -> dict:
    patch_path = patch_path.resolve(strict=True)
    actual_patch_sha = sha256_file(patch_path)
    if actual_patch_sha != expected_patch_sha:
        raise RuntimeError(f"Patch SHA mismatch: {actual_patch_sha} != {expected_patch_sha}")

    if (BIN_DIR / "builds.json").exists():
        cached = json.loads((BIN_DIR / "builds.json").read_text())
        if all(
            cached[p]["sha"] == base_sha
            and cached[p]["source_patch_sha256"] == expected_patch_sha
            and Path(cached[p]["path"]).exists()
            and sha256_file(Path(cached[p]["path"])) == cached[p]["sha256"]
            for p in ("release", "bench")
        ):
            return cached

    if REPO_DIR.exists():
        shutil.rmtree(REPO_DIR)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    run_cmd(["git", "clone", "--no-checkout", "https://github.com/ben1009/toy-kv-engine.git", str(REPO_DIR)])
    run_cmd(["git", "checkout", "--detach", base_sha], cwd=REPO_DIR)
    run_cmd(["git", "apply", "--check", str(patch_path)], cwd=REPO_DIR)
    run_cmd(["git", "apply", str(patch_path)], cwd=REPO_DIR)

    builds = {}
    for profile, feat_args in (("release", ["--no-default-features"]), ("bench", ["--features", "bench"])):
        t0 = time.monotonic()
        run_cmd(
            ["cargo", "build", "--locked", "--release", *feat_args, "--bin", "write-perf"],
            cwd=REPO_DIR,
        )
        secs = round(time.monotonic() - t0, 2)
        src = REPO_DIR / "target" / "release" / "write-perf"
        dst = BIN_DIR / f"write-perf-{profile}-{base_sha[:8]}"
        shutil.copy2(src, dst)
        builds[profile] = {
            "sha": base_sha,
            "profile": profile,
            "path": str(dst),
            "sha256": sha256_file(dst),
            "build_secs": secs,
            "feature_args": feat_args,
            "source_patch_sha256": expected_patch_sha,
        }
    (BIN_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")
    return builds


def aggregate_lanes(
    starts: list[dict],
    ends: list[dict],
    expected_lanes: int,
    expected_workers: int,
    expect_cpu: bool,
) -> dict:
    if len(starts) != expected_lanes or len(ends) != expected_lanes:
        raise RuntimeError(f"Expected {expected_lanes} lane diagnostics, got start={len(starts)} end={len(ends)}")

    totals = {field: 0 for field in LANE_COUNTER_FIELDS}
    writev_hist = [0] * 17
    arrival_rows = {
        state: {
            "sqes": 0,
            "frames": 0,
            "queue_empty": 0,
            "empty_samples": 0,
            "unpublished_estimate_sum": 0,
            "unplaced_sum": 0,
            "incoming_sum": 0,
            "buffered_sum": 0,
            "pending_extent_sum": 0,
            "head_buffered": 0,
            "tail_held": 0,
            "no_unplaced": 0,
            "offset_gap": 0,
        }
        for state in ("idle", "ready", "inflight")
    }
    per_lane = []
    cpu_totals = {
        "lane_count": expected_lanes,
        "worker_count": expected_workers,
        "active_cpu_samplers": 0,
        "loop_iterations": 0,
        "clock_errors": 0,
        "clock_read_ns_calibrated_max": 0,
        "cpu_ns": 0,
        "wall_ns": 0,
        "work": {field: 0 for field in WORK_FIELDS},
        "stages": {name: {"cpu_ns": 0, "calls": 0} for name in STAGE_NAMES},
    }

    for idx, (s, e) in enumerate(zip(starts, ends)):
        lane_d = {"lane": idx}
        for field in LANE_COUNTER_FIELDS:
            delta = int(e.get(field, 0)) - int(s.get(field, 0))
            if delta < 0:
                raise RuntimeError(f"Negative lane {idx} delta for {field}: {delta}")
            totals[field] += delta
            lane_d[field] = delta
        sh = s.get("worker_writev_len_hist", [0] * 17)
        eh = e.get("worker_writev_len_hist", [0] * 17)
        lh = [int(eh[b]) - int(sh[b]) for b in range(17)]
        for b in range(17):
            writev_hist[b] += lh[b]
        lane_d["writev_len_hist"] = lh

        sa = s.get("worker_arrival") or {}
        ea = e.get("worker_arrival") or {}
        for state in ("idle", "ready", "inflight"):
            sr = sa.get(state) or {}
            er = ea.get(state) or {}
            for k in arrival_rows[state]:
                arrival_rows[state][k] += int(er.get(k, 0)) - int(sr.get(k, 0))

        if expect_cpu:
            sc = s.get("worker_cpu")
            ec = e.get("worker_cpu")
            if bool(sc) != bool(ec):
                raise RuntimeError(f"Lane {idx} worker_cpu presence mismatch between start and end")
            if sc and ec:
                if sc["worker_id"] != ec["worker_id"] or sc["sample_every"] != ec["sample_every"]:
                    raise RuntimeError(f"Lane {idx} worker_cpu identity mismatch")
                cerr = int(ec["clock_errors"]) - int(sc["clock_errors"])
                if cerr != 0:
                    raise RuntimeError(f"Lane {idx} worker_cpu clock_errors delta={cerr}")
                dloops = int(ec["loop_iterations"]) - int(sc["loop_iterations"])
                dcpu = int(ec["cpu_ns"]) - int(sc["cpu_ns"])
                dwall = int(ec["wall_ns"]) - int(sc["wall_ns"])
                cpu_totals["active_cpu_samplers"] += 1
                cpu_totals["loop_iterations"] += dloops
                cpu_totals["clock_errors"] += cerr
                cpu_totals["clock_read_ns_calibrated_max"] = max(
                    cpu_totals["clock_read_ns_calibrated_max"], int(ec["clock_read_ns_calibrated"])
                )
                cpu_totals["cpu_ns"] += dcpu
                cpu_totals["wall_ns"] += dwall
                lane_work = {}
                for wf in WORK_FIELDS:
                    dw = int(ec["work"][wf]) - int(sc["work"][wf])
                    if dw < 0:
                        raise RuntimeError(f"Lane {idx} negative work delta {wf}={dw}")
                    cpu_totals["work"][wf] += dw
                    lane_work[wf] = dw
                if lane_work["sampled_loops"] <= 0:
                    raise RuntimeError(f"Lane {idx} recorded 0 sampled_loops")
                lane_d["worker_cpu"] = {
                    "loop_iterations": dloops,
                    "sampled_loops": lane_work["sampled_loops"],
                    "cpu_ns": dcpu,
                    "empty_cq_polls": lane_work["empty_cq_polls"],
                    "empty_work_loops": lane_work["empty_work_loops"],
                    "retired_tickets": lane_work["retired_tickets"],
                }
                for sn in STAGE_NAMES:
                    dc = int(ec["stages"][sn]["cpu_ns"]) - int(sc["stages"][sn]["cpu_ns"])
                    dl = int(ec["stages"][sn]["calls"]) - int(sc["stages"][sn]["calls"])
                    if dc < 0 or dl < 0:
                        raise RuntimeError(f"Lane {idx} negative stage delta {sn}: {dc} {dl}")
                    cpu_totals["stages"][sn]["cpu_ns"] += dc
                    cpu_totals["stages"][sn]["calls"] += dl
        per_lane.append(lane_d)

    if expect_cpu and cpu_totals["active_cpu_samplers"] != expected_workers:
        raise RuntimeError(
            f"Expected {expected_workers} active CPU samplers, got {cpu_totals['active_cpu_samplers']}"
        )

    return {
        "totals": totals,
        "writev_len_hist": writev_hist,
        "arrival": arrival_rows,
        "per_lane": per_lane,
        "worker_cpu": cpu_totals if expect_cpu else None,
    }


def execute_run(row: dict, build: dict, ssd0_dev: str, ssd1_dev: str, ssd0_st_dev: int, ssd1_st_dev: int) -> tuple[dict, dict | None, list[dict]]:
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
    lane_dirs_arg = f"{d0},{d1}"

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
        "--wal-v8-lane-dirs", lane_dirs_arg,
        "--latency-sample-every", str(LATENCY_SAMPLE_EVERY),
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
    if row["suite"] == "bench_cpu64":
        env["TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY"] = str(WORKER_CPU_SAMPLE_EVERY)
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
        wait_idle(devs, quiet_s=0.75, timeout_s=60.0)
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
                if now >= t_start + 1.4:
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
            rc = proc.wait()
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
        if params["v8_header_flags"] != EXPECTED_FLAGS or params["pitr_wal_lane_count"] != row["lanes"]:
            raise RuntimeError(f"{run_id}: unexpected params {params}")

        deltas = diff_diskstats(disk_before, disk_after)
        m0 = device_metrics(deltas[ssd0_dev], dt_s)
        m1 = device_metrics(deltas[ssd1_dev], dt_s)
        agg_mib_s = round(m0["write_mib_s"] + m1["write_mib_s"], 2)
        agg_iops = round(m0["write_iops"] + m1["write_iops"], 1)

        res = record["result"]
        ops = int(res["ops"])
        ops_for_wal = (
            int(res["ops_total_including_drain"])
            if res.get("wal_pipeline_includes_drain") and res.get("ops_total_including_drain")
            else ops
        )
        tps = float(res["ops_per_sec"])
        cpu_us_per_op = (res["process_cpu_user_ms"] + res["process_cpu_system_ms"]) * 1000.0 / ops
        worker_cpu_us_per_op = (tcpu["wal_io_worker_cpu_pct"] / 100.0) * 1e6 / tps if tps > 0 else None
        agg_bytes_per_op = round((agg_mib_s * 1024.0 * 1024.0) / tps, 1) if tps > 0 else None
        lat = record["latency"]

        lane_agg = None
        stage_rows: list[dict] = []
        csv_extra: dict = {}
        if row["suite"] in ("bench_nosamp", "bench_cpu64"):
            wp = res["wal_pipeline"]
            expect_cpu = row["suite"] == "bench_cpu64"
            lane_agg = aggregate_lanes(
                wp["wal_lane_io_start"],
                wp["wal_lane_io_end"],
                row["lanes"],
                row["workers"],
                expect_cpu,
            )
            t = lane_agg["totals"]
            packed_frames = t["worker_packed_data_frames"]
            packed_tickets = t["worker_packed_tickets"]
            solo_frames = t["worker_solo_deferred_data_frames"]
            total_frames = packed_frames + solo_frames
            lane_tickets = packed_tickets + solo_frames
            data_sqes = t["worker_data_sqes_submitted"]
            data_cqes = t["worker_data_cqes_completed"]
            writev_sqes = t["worker_data_writev_sqe_count"]
            writev_bufs = t["worker_data_writev_buffers_coalesced"]
            fsync_sqes = t["worker_fsync_sqe_count"]
            sync_count = int(wp["sync_count"])
            frontier_writes = int(wp["frontier_writes"])
            total_cqes = int(wp["cqe_count"])
            total_sqes = data_sqes + frontier_writes + fsync_sqes
            csv_extra.update(
                {
                    "ops_total_including_drain": ops_for_wal,
                    "lane_tickets": lane_tickets,
                    "sync_count": sync_count,
                    "frontier_writes": frontier_writes,
                    "fsync_sqes": fsync_sqes,
                    "ops_per_sync": round(ops_for_wal / sync_count, 3) if sync_count else None,
                    "fsync_per_1k_ops": round(1000.0 * sync_count / ops_for_wal, 3) if ops_for_wal else None,
                    "packed_frames": packed_frames,
                    "packed_tickets": packed_tickets,
                    "solo_frames": solo_frames,
                    "total_data_frames": total_frames,
                    "frames_per_ticket": round(total_frames / lane_tickets, 4) if lane_tickets else None,
                    "records_per_packed_page": round(packed_tickets / packed_frames, 3) if packed_frames else None,
                    "records_per_data_page": round(lane_tickets / total_frames, 3) if total_frames else None,
                    "solo_frame_pct": round(100.0 * solo_frames / total_frames, 3) if total_frames else None,
                    "solo_ticket_pct": round(100.0 * solo_frames / lane_tickets, 3) if lane_tickets else None,
                    "data_sqes": data_sqes,
                    "data_cqes": data_cqes,
                    "writev_sqes": writev_sqes,
                    "writev_buffers_coalesced": writev_bufs,
                    "frames_per_data_sqe": round(total_frames / data_sqes, 3) if data_sqes else None,
                    "frames_per_writev": round(writev_bufs / writev_sqes, 3) if writev_sqes else None,
                    "data_sqe_per_ticket": round(data_sqes / lane_tickets, 4) if lane_tickets else None,
                    "total_sqe_per_ticket": round(total_sqes / lane_tickets, 4) if lane_tickets else None,
                    "cqe_per_ticket": round(total_cqes / lane_tickets, 4) if lane_tickets else None,
                    "hol_blocked_polls": t["worker_deferred_hol_blocked_polls"],
                    "extent_pending_stalls": t["worker_deferred_extent_pending_stalls"],
                    "allocator_busy_retries": t["worker_deferred_allocator_busy_retries"],
                    "submit_max_iovecs": t["worker_submit_reason_max_iovecs"],
                    "submit_queue_empty": t["worker_submit_reason_queue_empty"],
                    "submit_offset_gap": t["worker_submit_reason_offset_gap"],
                    "submit_max_bytes": t["worker_submit_reason_max_bytes"],
                    "ready_frames_at_submit_mean": round(t["worker_ready_frames_at_submit_sum"] / data_sqes, 3) if data_sqes else None,
                    "admitted_not_ready_mean": round(t["worker_admitted_not_ready_tickets_sum"] / data_sqes, 3) if data_sqes else None,
                    "inflight_at_submit_mean": round(t["worker_data_sqe_inflight_at_submit_sum"] / data_sqes, 3) if data_sqes else None,
                    "inflight_zero_submits_pct": round(100.0 * t["worker_data_sqe_inflight_zero_submits"] / data_sqes, 3) if data_sqes else None,
                    "unsamp_placement_cpu_ns_per_op": round(t["worker_deferred_placement_cpu_ns"] / lane_tickets, 2) if lane_tickets else None,
                    "unsamp_stamp_cpu_ns_per_op": round(t["worker_deferred_stamp_cpu_ns"] / lane_tickets, 2) if lane_tickets else None,
                    "unsamp_packed_encode_cpu_ns_per_op": round(t["worker_packed_encode_cpu_ns"] / lane_tickets, 2) if lane_tickets else None,
                    "wait_ring_cqe": t["worker_wait_ring_cqe"],
                    "wait_command": t["worker_wait_command"],
                    "wait_both": t["worker_wait_both"],
                    "wait_timeout": t["worker_wait_timeout"],
                    "wait_immediate_command": t["worker_wait_immediate_command"],
                    "wait_immediate_deadline": t["worker_wait_immediate_deadline"],
                }
            )
            if expect_cpu:
                wc = lane_agg["worker_cpu"]
                w = wc["work"]
                sl = w["sampled_loops"]
                rt = w["retired_tickets"]
                total_stage_cpu = sum(wc["stages"][sn]["cpu_ns"] for sn in STAGE_NAMES)
                csv_extra.update(
                    {
                        "active_cpu_samplers": wc["active_cpu_samplers"],
                        "loop_iterations": wc["loop_iterations"],
                        "sampled_loops": sl,
                        "sampled_retired_tickets": rt,
                        "sampled_cpu_ns": wc["cpu_ns"],
                        "sampled_stage_cpu_ns": total_stage_cpu,
                        "full_loops_per_ticket": round(wc["loop_iterations"] / lane_tickets, 4) if lane_tickets else None,
                        "sampled_loops_per_ticket": round(sl / rt, 4) if rt else None,
                        "tickets_placed_per_loop": round(w["placed_tickets"] / sl, 3) if sl else None,
                        "tickets_retired_per_loop": round(rt / sl, 3) if sl else None,
                        "empty_cq_poll_pct": round(100.0 * w["empty_cq_polls"] / sl, 3) if sl else None,
                        "empty_work_loop_pct": round(100.0 * w["empty_work_loops"] / sl, 3) if sl else None,
                        "clock_read_ns_calibrated_max": wc["clock_read_ns_calibrated_max"],
                        "sampler_clock_reads_per_loop": round(w["sampler_clock_reads"] / sl, 3) if sl else None,
                        "aux_clock_reads_per_loop": round(w["auxiliary_clock_reads"] / sl, 3) if sl else None,
                    }
                )
                for sn in STAGE_NAMES:
                    sc_ns = wc["stages"][sn]["cpu_ns"]
                    sc_calls = wc["stages"][sn]["calls"]
                    stage_rows.append(
                        {
                            "run_id": run_id,
                            "round": row["round"],
                            "arm": row["arm"],
                            "label": row["label"],
                            "lanes": row["lanes"],
                            "workers": row["workers"],
                            "stage": sn,
                            "cpu_ns": sc_ns,
                            "calls": sc_calls,
                            "share_pct": round(100.0 * sc_ns / total_stage_cpu, 4) if total_stage_cpu else 0.0,
                            "ns_per_retired_ticket": round(sc_ns / rt, 2) if rt else None,
                            "calls_per_retired_ticket": round(sc_calls / rt, 4) if rt else None,
                            "calls_per_loop": round(sc_calls / sl, 4) if sl else None,
                        }
                    )

        meta = {
            **row,
            "rc": rc,
            "elapsed_s": round(elapsed, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_start_offset_s": round(sample_t0 - t_start, 4),
            "sample_end_offset_s": round(sample_t1 - t_start, 4),
            "sample_start_utc": sample_start_utc,
            "sample_end_utc": sample_end_utc,
            "effective_cpus": sorted(os.sched_getaffinity(0)),
            "source_sha": build["sha"],
            "source_patch_sha256": build["source_patch_sha256"],
            "binary_sha256": build["sha256"],
            "lane_wal_st_dev": placed_wals,
            "thread_cpu": tcpu,
            "disk_ssd0": m0,
            "disk_ssd1": m1,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "ops": ops,
            "ops_total_including_drain": ops_for_wal,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(cpu_us_per_op, 3),
            "worker_cpu_us_per_op": round(worker_cpu_us_per_op, 4) if worker_cpu_us_per_op is not None else None,
            "agg_write_mib_s": agg_mib_s,
            "agg_write_iops": agg_iops,
            "agg_bytes_per_op": agg_bytes_per_op,
        }
        (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

        base_row = {
            "run_id": run_id,
            "suite": row["suite"],
            "round": row["round"],
            "arm": row["arm"],
            "label": row["label"],
            "lanes": row["lanes"],
            "workers": row["workers"],
            "w_total": row["w_total"],
            "clients": row["clients"],
            "tokio_threads": row["tokio_threads"],
            "ops": ops,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(cpu_us_per_op, 3),
            "worker_cpu_us_per_op": round(worker_cpu_us_per_op, 4) if worker_cpu_us_per_op is not None else None,
            "p50_ms": lat["p50_ms"],
            "p99_ms": lat["p99_ms"],
            "p999_ms": lat["p999_ms"],
            "peak_rss_mib": round(peak_rss_mib, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_start_offset_s": round(sample_t0 - t_start, 4),
            "sample_end_offset_s": round(sample_t1 - t_start, 4),
            "wal_io_worker_cpu_pct": tcpu["wal_io_worker_cpu_pct"],
            "tokio_worker_cpu_sum_pct": tcpu["tokio_worker_cpu_sum_pct"],
            "ssd0_write_mib_s": m0["write_mib_s"],
            "ssd0_util_pct": m0["util_pct"],
            "ssd0_qd": m0["avg_qd"],
            "ssd0_await_ms": m0["write_await_ms"],
            "ssd1_write_mib_s": m1["write_mib_s"],
            "ssd1_util_pct": m1["util_pct"],
            "ssd1_qd": m1["avg_qd"],
            "ssd1_await_ms": m1["write_await_ms"],
            "agg_write_mib_s": agg_mib_s,
            "agg_write_iops": agg_iops,
            "agg_bytes_per_op": agg_bytes_per_op,
            **csv_extra,
        }
        return base_row, ({"run_id": run_id, "arm": row["arm"], "suite": row["suite"], "round": row["round"], **lane_agg} if lane_agg else None), stage_rows
    finally:
        stop_and_reap(proc)
        shutil.rmtree(run_dir0, ignore_errors=True)
        shutil.rmtree(run_dir1, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-sha", required=True)
    parser.add_argument("--patch", type=Path, required=True)
    parser.add_argument("--patch-sha256", required=True)
    args = parser.parse_args()

    ssd0_src, ssd0_dev, ssd0_st_dev = verify_mount(SSD0_MOUNT)
    ssd1_src, ssd1_dev, ssd1_st_dev = verify_mount(SSD1_MOUNT)
    if ssd0_dev == ssd1_dev or ssd0_st_dev == ssd1_st_dev:
        raise RuntimeError(f"Expected two distinct NVMe devices, got {ssd0_dev} / {ssd1_dev}")

    aff = set(os.sched_getaffinity(0))
    if aff != EXPECTED_CPUS:
        raise RuntimeError(f"Unexpected CPU affinity: {sorted(aff)}")

    if RESULTS_DIR.exists():
        shutil.rmtree(RESULTS_DIR)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    host_meta = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpu_count": os.cpu_count(),
        "ssd0": {"source": ssd0_src, "dev": ssd0_dev, "st_dev": ssd0_st_dev},
        "ssd1": {"source": ssd1_src, "dev": ssd1_dev, "st_dev": ssd1_st_dev},
        "base_sha": args.base_sha,
        "source_patch_sha256": args.patch_sha256,
        "rustc_version": run_cmd(["rustc", "--version"], capture=True).stdout.strip(),
    }
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

    started = 0
    completed = 0
    export_complete = False
    err_msg = None
    rows_out: list[dict] = []
    lane_summaries: list[dict] = []
    all_stage_rows: list[dict] = []
    try:
        builds = build_binaries(args.base_sha, args.patch, args.patch_sha256)
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

        fio_results = {
            "ssd0": run_fio("fio-ssd0", SSD0_MOUNT / "work" / "fio"),
            "ssd1": run_fio("fio-ssd1", SSD1_MOUNT / "work" / "fio"),
        }
        (RESULTS_DIR / "fio_summary.json").write_text(json.dumps(fio_results, indent=2) + "\n")

        for idx, row in enumerate(plan, 1):
            started += 1
            print(f"[{idx}/{len(plan)}] {row['run_id']}", flush=True)
            base_row, lane_sum, s_rows = execute_run(
                row, builds[row["profile"]], ssd0_dev, ssd1_dev, ssd0_st_dev, ssd1_st_dev
            )
            rows_out.append(base_row)
            if lane_sum is not None:
                lane_summaries.append(lane_sum)
            all_stage_rows.extend(s_rows)
            completed += 1

        fieldnames: list[str] = []
        for r in rows_out:
            for k in r:
                if k not in fieldnames:
                    fieldnames.append(k)
        with (RESULTS_DIR / "runs.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows_out)

        if all_stage_rows:
            with (RESULTS_DIR / "stages.csv").open("w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=list(all_stage_rows[0].keys()), lineterminator="\n")
                writer.writeheader()
                writer.writerows(all_stage_rows)

        (RESULTS_DIR / "lane_summary.json").write_text(json.dumps(lane_summaries, indent=2) + "\n")
        export_complete = True
    except BaseException as exc:
        err_msg = repr(exc)
        raise
    finally:
        ok = completed == len(plan) and export_complete and err_msg is None
        (RESULTS_DIR / "summary.json").write_text(
            json.dumps(
                {
                    "complete": ok,
                    "export_complete": export_complete,
                    "planned_runs": len(plan),
                    "completed_runs": completed,
                    "base_sha": args.base_sha,
                    "source_patch_sha256": args.patch_sha256,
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
                    "error": err_msg,
                },
                indent=2,
            )
            + "\n"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
