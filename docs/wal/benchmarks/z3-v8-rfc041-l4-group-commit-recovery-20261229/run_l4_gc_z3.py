#!/usr/bin/env python3
"""RFC 041 Z3 L4 Group-Commit Recovery experiment on 2 independent NVMe SSDs (24 Release + 6 Diag + 2 fio)."""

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
import time
from datetime import datetime, timezone
from pathlib import Path

SSD0_MOUNT = Path("/mnt/ssd0")
SSD1_MOUNT = Path("/mnt/ssd1")

BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_DIR = BOOT_WORK_DIR / "repo"
RESULTS_DIR = Path.home() / "bench-results" / "l4gc"

SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
VALUE_SIZE = 1024
WRITERS = 1024
W_TOTAL = 1024
P_TOTAL = 4
TOKIO_THREADS = 10
EXPECTED_FLAGS = 3
MEASUREMENT_SECS = 2
WARMUP_SECS = 0
LATENCY_SAMPLE_EVERY = 10
MUTEX_SAMPLE_EVERY = 64
CPU_SAMPLE_EVERY = 256

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
EXPECTED_CPUS = frozenset(range(16))

ARMS = {
    "A": {"label": "L2_2SSD_base", "lanes": 2, "w_per_lane": 512, "extra_env": {}},
    "B": {"label": "L4_2SSD_base", "lanes": 4, "w_per_lane": 256, "extra_env": {}},
    "C": {
        "label": "L4_T16_W100",
        "lanes": 4,
        "w_per_lane": 256,
        "extra_env": {
            "TOYKV_WAL_V8_COALESCING": "point-target16",
            "TOYKV_WAL_V8_WORKER_COALESCE_US": "100",
        },
    },
    "D": {
        "label": "L4_T20_W200",
        "lanes": 4,
        "w_per_lane": 256,
        "extra_env": {
            "TOYKV_WAL_V8_COALESCING": "point-target20",
            "TOYKV_WAL_V8_WORKER_COALESCE_US": "200",
        },
    },
    "E": {
        "label": "L4_T24_W300",
        "lanes": 4,
        "w_per_lane": 256,
        "extra_env": {
            "TOYKV_WAL_V8_COALESCING": "point-target24",
            "TOYKV_WAL_V8_WORKER_COALESCE_US": "300",
        },
    },
    "F": {
        "label": "L4_T20_W200_unc",
        "lanes": 4,
        "w_per_lane": 256,
        "extra_env": {
            "TOYKV_WAL_V8_COALESCING": "point-target20",
            "TOYKV_WAL_V8_WORKER_COALESCE_US": "200",
            "TOYKV_WAL_V8_WORKER_COALESCE_UNCONDITIONAL": "1",
        },
    },
}

RELEASE_ROUND_ORDERS = (
    (1, ("A", "B", "C", "D", "E", "F")),
    (2, ("C", "E", "A", "F", "B", "D")),
    (3, ("F", "D", "B", "E", "C", "A")),
    (4, ("B", "F", "D", "A", "E", "C")),
)
DIAG_ORDER = ("A", "B", "C", "D", "E", "F")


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
        elif any(comm.startswith(p) for p in TOKIO_PREFIXES):
            tokio_ticks += delta
            tokio_tids += 1
            tokio_max = max(tokio_max, pct)
    return {
        "wal_io_worker_cpu_pct": round(100.0 * (worker_ticks / CLK_TCK) / dt_s, 2),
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
    for rnd, order in RELEASE_ROUND_ORDERS:
        for arm in order:
            spec = ARMS[arm]
            plan.append(
                {
                    "run_id": f"rel_{spec['label'].lower()}_r{rnd}_{arm}",
                    "suite": "release",
                    "profile": "release",
                    "tokio_threads": TOKIO_THREADS,
                    "round": rnd,
                    "arm": arm,
                    "label": spec["label"],
                    "lanes": spec["lanes"],
                    "w_per_lane": spec["w_per_lane"],
                    "w_total": W_TOTAL,
                    "p_total": P_TOTAL,
                    "extra_env": spec["extra_env"],
                }
            )
    for arm in DIAG_ORDER:
        spec = ARMS[arm]
        plan.append(
            {
                "run_id": f"diag_{spec['label'].lower()}_{arm}",
                "suite": "diag",
                "profile": "bench",
                "tokio_threads": TOKIO_THREADS,
                "round": 1,
                "arm": arm,
                "label": spec["label"],
                "lanes": spec["lanes"],
                "w_per_lane": spec["w_per_lane"],
                "w_total": W_TOTAL,
                "p_total": P_TOTAL,
                "extra_env": spec["extra_env"],
            }
        )
    return plan


def build_binaries(base_sha: str, patch_path: Path, expected_patch_sha: str) -> dict:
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
    lane_dirs_arg = f"{d0},{d1}"

    cmd = [
        build["path"],
        "--path", str(db_path),
        "--threads", str(WRITERS),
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
    if row["suite"] == "diag":
        cmd += [
            "--profile",
            "--mutex-lock-sample-every", str(MUTEX_SAMPLE_EVERY),
            "--wal-cpu-attribution-sample-every", str(CPU_SAMPLE_EVERY),
        ]

    env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
    env.update(
        TOYKV_WAL_V8_LANES=str(row["lanes"]),
        TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=str(row["w_per_lane"]),
        TOYKV_WAL_V8_NATIVE_PREP_PERMITS=str(P_TOTAL),
    )
    env.update(row["extra_env"])

    devs = [ssd0_dev, ssd1_dev]
    out_dir = RESULTS_DIR / "runs" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = out_dir / "result.json"
    stderr_path = out_dir / "stderr.log"
    peak_rss_mib = 0.0
    placed_wals: dict[str, int] = {}

    try:
        wait_idle(devs, quiet_s=0.75, timeout_s=60.0)
        with stdout_path.open("w") as stdout_f, stderr_path.open("w") as stderr_f:
            t_start = time.monotonic()
            proc = subprocess.Popen(cmd, stdout=stdout_f, stderr=stderr_f, env=env, text=True)

            # Fixed steady-window telemetry: wait until Tokio and WAL workers are active,
            # then capture a clean 1.00s window strictly inside the 2.00s measurement window.
            thread_before = None
            disk_before = None
            sample_t0 = None
            while proc.poll() is None:
                now = time.monotonic()
                if now >= t_start + 0.65:
                    cand = read_thread_ticks(proc.pid)
                    wc, tc = count_threads(cand)
                    if wc == row["lanes"] and tc >= row["tokio_threads"]:
                        thread_before = cand
                        disk_before = read_all_diskstats(devs)
                        sample_t0 = time.monotonic()
                        break
                if now >= t_start + 1.4:
                    raise RuntimeError(f"{run_id}: workers did not spawn before steady window")
                time.sleep(0.02)

            thread_after = None
            disk_after = None
            sample_t1 = None
            while proc.poll() is None and sample_t0 is not None:
                now = time.monotonic()
                if now >= sample_t0 + 1.00:
                    thread_after = read_thread_ticks(proc.pid)
                    disk_after = read_all_diskstats(devs)
                    sample_t1 = time.monotonic()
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
        if tcpu["wal_io_worker_count"] != row["lanes"]:
            raise RuntimeError(f"{run_id}: expected {row['lanes']} wal-io-workers, got {tcpu}")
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
        ops = res["ops"]
        tps = res["ops_per_sec"]
        cpu_us_per_op = (res["process_cpu_user_ms"] + res["process_cpu_system_ms"]) * 1000.0 / ops
        # Rate-over-rate calculation avoids window-duration mismatch.
        agg_bytes_per_op = round((agg_mib_s * 1024.0 * 1024.0) / tps, 1) if tps > 0 else None
        lat = record["latency"]
        wal_pipe = res.get("wal_pipeline") or {}
        sync_count = wal_pipe.get("sync_count")
        frontier_writes = wal_pipe.get("frontier_writes")
        ops_per_sync = round(ops / sync_count, 2) if sync_count else None
        fsync_per_1k = round(1000.0 * sync_count / ops, 3) if sync_count else None

        lane_wall_mean = lane_wall_p99 = seq_wall_mean = seq_wall_p99 = comb_wall_mean = comb_wall_p99 = None
        if row["suite"] == "diag":
            attr = wal_pipe["wal_cpu_attribution"]
            samples = [s for s in attr["producer_samples"] if s["completed"]]
            if not samples:
                raise RuntimeError(f"{run_id}: no completed CPU attribution samples")
            lw = sorted(s["lane_admission_wait_wall_ns"] for s in samples)
            sw = sorted(s["sequencer_wait_wall_ns"] for s in samples)
            cw = sorted(s["lane_admission_wait_wall_ns"] + s["sequencer_wait_wall_ns"] for s in samples)
            idx99 = math.ceil(0.99 * len(samples)) - 1
            lane_wall_mean, lane_wall_p99 = round(statistics.mean(lw), 2), lw[idx99]
            seq_wall_mean, seq_wall_p99 = round(statistics.mean(sw), 2), sw[idx99]
            comb_wall_mean, comb_wall_p99 = round(statistics.mean(cw), 2), cw[idx99]

        meta = {
            **row,
            "rc": rc,
            "elapsed_s": round(elapsed, 2),
            "sample_dt_s": round(dt_s, 4),
            "effective_cpus": sorted(os.sched_getaffinity(0)),
            "source_sha": build["sha"],
            "source_patch_sha256": build["source_patch_sha256"],
            "binary_sha256": build["sha256"],
            "placed_wal_st_devs": placed_wals,
            "ssd0_dev": ssd0_dev,
            "ssd1_dev": ssd1_dev,
            "disk_delta": deltas,
            "ssd0_metrics": m0,
            "ssd1_metrics": m1,
            "thread_cpu": tcpu,
        }
        (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

        return {
            "run_id": run_id,
            "suite": row["suite"],
            "round": row["round"],
            "arm": row["arm"],
            "label": row["label"],
            "lanes": row["lanes"],
            "ops": ops,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(cpu_us_per_op, 3),
            "p50_ms": lat["p50_ms"],
            "p99_ms": lat["p99_ms"],
            "p999_ms": lat["p999_ms"],
            "peak_rss_mib": round(peak_rss_mib, 2),
            "sample_dt_s": round(dt_s, 4),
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
            "sync_count": sync_count,
            "frontier_writes": frontier_writes,
            "ops_per_sync": ops_per_sync,
            "fsync_per_1k_ops": fsync_per_1k,
            "lane_wall_mean_ns": lane_wall_mean,
            "lane_wall_p99_ns": lane_wall_p99,
            "seq_wall_mean_ns": seq_wall_mean,
            "seq_wall_p99_ns": seq_wall_p99,
            "comb_wall_mean_ns": comb_wall_mean,
            "comb_wall_p99_ns": comb_wall_p99,
        }
    finally:
        shutil.rmtree(run_dir0, ignore_errors=True)
        shutil.rmtree(run_dir1, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-sha", required=True)
    parser.add_argument("--patch", type=Path, required=True)
    parser.add_argument("--patch-sha256", required=True)
    args = parser.parse_args()

    if RESULTS_DIR.exists():
        shutil.rmtree(RESULTS_DIR)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    ssd0_src, ssd0_dev, ssd0_st_dev = verify_mount(SSD0_MOUNT)
    ssd1_src, ssd1_dev, ssd1_st_dev = verify_mount(SSD1_MOUNT)
    if ssd0_dev == ssd1_dev or ssd0_st_dev == ssd1_st_dev:
        raise RuntimeError(f"Expected two distinct NVMe devices, got {ssd0_dev} / {ssd1_dev}")

    aff = set(os.sched_getaffinity(0))
    if aff != EXPECTED_CPUS:
        raise RuntimeError(f"Unexpected CPU affinity: {sorted(aff)}")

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
    err_msg = None
    rows_out: list[dict] = []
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
            rows_out.append(
                execute_run(row, builds[row["profile"]], ssd0_dev, ssd1_dev, ssd0_st_dev, ssd1_st_dev)
            )
            completed += 1

        with (RESULTS_DIR / "runs.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows_out[0].keys()), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows_out)
    except Exception as exc:
        err_msg = repr(exc)
        raise
    finally:
        (RESULTS_DIR / "summary.json").write_text(
            json.dumps(
                {
                    "complete": completed == len(plan) and err_msg is None,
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
                    "failed": err_msg is not None or completed != len(plan),
                    "runs_started": started,
                    "runs_completed": completed,
                    "error": err_msg,
                },
                indent=2,
            )
            + "\n"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
