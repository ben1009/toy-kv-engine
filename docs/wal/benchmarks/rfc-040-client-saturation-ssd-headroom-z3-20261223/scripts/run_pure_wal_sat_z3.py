#!/usr/bin/env python3
"""Run Suite 4: Pure-WAL Client Saturation (C128..C2048 x {256B, 1KiB}) on GCP Z3 single NVMe SSD.

Single 1 GiB PITR V8 segment with zero rotations/flushes during a 1s steady window
(--warmup-secs 0 --measurement-secs 1 --target-sst-size 2147483648 --memtable-limit 8 --compaction none).
Uses preexec_fn=os.sched_setaffinity(0, set(range(16))) so proc.pid IS write-perf for accurate /proc/<pid>/task CPU%.
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
import platform
import shutil
import statistics
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

PINNED_SHA = "92e7c9232e29d7c89ce4a85c23ee0aa9e46c8805"
MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "rfc040-sat-pure-wal-z3"
REPO_DIR = WORK_DIR / "toy-kv-engine"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

FORMAL_CELLS = [
    ("c128_256b", 128, 256),
    ("c256_256b", 256, 256),
    ("c512_256b", 512, 256),
    ("c1024_256b", 1024, 256),
    ("c2048_256b", 2048, 256),
    ("c128_1k", 128, 1024),
    ("c256_1k", 256, 1024),
    ("c512_1k", 512, 1024),
    ("c1024_1k", 1024, 1024),
    ("c2048_1k", 2048, 1024),
]

DIAG_CELLS = [
    ("c128_1k", 128, 1024),
    ("c512_1k", 512, 1024),
    ("c1024_1k", 1024, 1024),
    ("c2048_1k", 2048, 1024),
    ("c512_256b", 512, 256),
    ("c2048_256b", 2048, 256),
]

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))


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


def patch_max_segment_bytes() -> str:
    head = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR, capture=True).stdout.strip()
    if head != PINNED_SHA:
        raise RuntimeError(f"Checkout HEAD mismatch: {head} != {PINNED_SHA}")
    wp_path = REPO_DIR / "kv-engine" / "src" / "bin" / "write-perf.rs"
    dirty = run_cmd(["git", "status", "--porcelain"], cwd=REPO_DIR, capture=True).stdout.splitlines()
    for line in dirty:
        if not line.strip().endswith("kv-engine/src/bin/write-perf.rs"):
            raise RuntimeError(f"Unexpected dirty file in checkout: {line}")
    text = wp_path.read_text()
    old = "512 * 1024 * 1024_u64"
    new = "1024 * 1024 * 1024_u64"
    if new in text and old not in text:
        print("max_segment_bytes already patched to 1024 MiB", flush=True)
    else:
        count = text.count(old)
        if count == 0:
            raise RuntimeError(f"Could not find {old!r} in {wp_path}")
        wp_path.write_text(text.replace(old, new))
        print(f"Patched {count} occurrence(s) of {old} -> {new} in write-perf.rs", flush=True)
    diff = run_cmd(
        ["git", "diff", "--no-ext-diff", "--no-textconv", "--full-index", "--binary"],
        cwd=REPO_DIR,
        capture=True,
    ).stdout
    return hashlib.sha256(diff.encode()).hexdigest()


def build_binary(label: str, feature_args: list[str], target_dir: Path, cargo_env: dict[str, str]) -> tuple[Path, str, float]:
    bin_path = BIN_DIR / f"write-perf-{PINNED_SHA[:8]}-purewal-{label}"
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


def snapshot_proc_threads(pid: int) -> tuple[float, dict[int, tuple[str, int]]]:
    ts = time.monotonic()
    out: dict[int, tuple[str, int]] = {}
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
            utime = int(fields[11])
            stime = int(fields[12])
            out[tid] = (comm, utime + stime)
        except (OSError, ValueError, IndexError):
            continue
    return ts, out


def compute_thread_stats(
    s0: tuple[float, dict[int, tuple[str, int]]],
    s1: tuple[float, dict[int, tuple[str, int]]],
) -> dict:
    t0, d0 = s0
    t1, d1 = s1
    dt = t1 - t0
    if dt <= 0.05 or not d0 or not d1:
        return {"sample_dt_s": round(dt, 4), "sample_ok": False}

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
        elif comm.startswith(("tokio-rt-worker", "tokio-runtime-w")):
            tokio_pcts.append(pct)
        elif ("v8-ext" + "en") in comm:
            extent_pct += pct
        if pct >= 1.0:
            per_tid.append({"tid": tid, "comm": comm, "cpu_pct": round(pct, 2)})

    per_tid.sort(key=lambda x: x["cpu_pct"], reverse=True)
    return {
        "sample_ok": True,
        "sample_dt_s": round(dt, 4),
        "threads_sampled": len(d1),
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
    sample_threads: bool = False,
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
            target_start = t_start + 0.25
            target_end = t_start + 0.85
            sample_deadline = t_start + 1.5
            while time.monotonic() < sample_deadline and os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None:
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
                elif s0 is not None and now >= target_start + 0.15:
                    cand = snapshot_proc_threads(proc.pid)
                    if cand[1]:
                        s1 = cand
                time.sleep(0.03)
            if s0 is not None and s1 is not None:
                t_stats = compute_thread_stats(s0, s1)
            else:
                t_stats = {"sample_ok": False, "pid": proc.pid, "got_s0": s0 is not None, "got_s1": s1 is not None}
        _, status, ru = os.wait4(proc.pid, 0)
        rc = os.waitstatus_to_exitcode(status)
        proc.returncode = rc
    wall_s = round(time.monotonic() - t_start, 4)
    peak_rss_kib = int(ru.ru_maxrss)
    return rc, peak_rss_kib, wall_s, t_stats


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    if start < 0:
        raise RuntimeError(f"No JSON object found in stdout: {text[-400:]!r}")
    return json.loads(text[start:])


def build_plan() -> dict:
    formal = []
    idx = 1
    for rep in (1, 2, 3):
        cells = FORMAL_CELLS if rep % 2 == 1 else list(reversed(FORMAL_CELLS))
        for cell, threads, value_size in cells:
            formal.append(
                {
                    "run_id": f"{idx:03d}-purewal-formal-{cell}-r{rep}",
                    "suite": "formal",
                    "cell": cell,
                    "threads": threads,
                    "value_size": value_size,
                    "rep": rep,
                    "warmup_secs": 0,
                    "measurement_secs": 1,
                }
            )
            idx += 1

    diag = []
    for i, (cell, threads, value_size) in enumerate(DIAG_CELLS, start=1):
        diag.append(
            {
                "run_id": f"{i:02d}-purewal-diag-{cell}",
                "suite": "diag",
                "cell": cell,
                "threads": threads,
                "value_size": value_size,
                "warmup_secs": 0,
                "measurement_secs": 1,
            }
        )
    return {"formal": formal, "diag": diag}


def summarize_run(entry: dict, payload: dict, disk_delta: dict[str, int], wall_s: float, peak_rss_kib: int, thread_stats: dict | None = None) -> dict:
    res = payload["result"]
    params = payload.get("params") or {}
    lat = payload.get("latency") or res.get("latency_us") or {}
    ops = int(res["ops"])
    elapsed_ms = float(res.get("measure_elapsed_ms") or 0.0)
    tps = float(res["ops_per_sec"])

    cpu_user = res.get("process_cpu_user_ms")
    cpu_sys = res.get("process_cpu_system_ms")
    cpu_us_per_put = (
        ((float(cpu_user) + float(cpu_sys)) * 1000.0) / ops
        if isinstance(cpu_user, (int, float)) and isinstance(cpu_sys, (int, float)) and ops > 0
        else None
    )
    total_vcpus_used = (
        ((float(cpu_user) + float(cpu_sys)) / elapsed_ms)
        if isinstance(cpu_user, (int, float)) and isinstance(cpu_sys, (int, float)) and elapsed_ms > 0
        else None
    )

    bytes_written = int(disk_delta["sectors_written"]) * 512
    writes_completed = int(disk_delta["writes_completed"])
    device_nvme_mib_per_s = (bytes_written / (1024 * 1024)) / wall_s if wall_s > 0 else None
    device_iops = writes_completed / wall_s if wall_s > 0 else None
    device_avg_qd = (int(disk_delta["weighted_io_ms"]) / (wall_s * 1000.0)) if wall_s > 0 else None
    bytes_per_op = bytes_written / ops if ops > 0 else None

    def lat_us(ms_key: str, us_key: str) -> float | None:
        if isinstance(lat.get(ms_key), (int, float)):
            return round(float(lat[ms_key]) * 1000.0, 2)
        if isinstance(lat.get(us_key), (int, float)):
            return round(float(lat[us_key]), 2)
        return None

    row = {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "cell": entry["cell"],
        "threads": entry["threads"],
        "value_size": entry["value_size"],
        "rep": entry.get("rep", 1),
        "ops": ops,
        "tps": round(tps, 2),
        "measure_elapsed_ms": round(elapsed_ms, 2),
        "wall_s": round(wall_s, 3),
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "cpu_us_per_put": round(cpu_us_per_put, 3) if cpu_us_per_put is not None else None,
        "total_vcpus_used": round(total_vcpus_used, 2) if total_vcpus_used is not None else None,
        "p50_us": lat_us("p50_ms", "p50"),
        "p99_us": lat_us("p99_ms", "p99"),
        "p999_us": lat_us("p999_ms", "p999"),
        "device_nvme_mib_per_s": round(device_nvme_mib_per_s, 2) if device_nvme_mib_per_s is not None else None,
        "device_iops": round(device_iops, 1) if device_iops is not None else None,
        "device_avg_qd": round(device_avg_qd, 2) if device_avg_qd is not None else None,
        "bytes_per_op": round(bytes_per_op, 1) if bytes_per_op is not None else None,
        "v8_header_flags": params.get("v8_header_flags"),
    }

    if entry["suite"] == "diag":
        wp = res.get("wal_pipeline") or {}
        ts = thread_stats or {}
        occ_samples = wp.get("v8_inflight_tickets_event_sampled_occupancy_samples") or 0
        occ_sum = wp.get("v8_inflight_tickets_event_sampled_occupancy_sum") or 0
        credit_cnt = wp.get("native_async_credit_wait_count") or 0
        credit_ns = wp.get("native_async_credit_wait_ns") or 0
        prep_cnt = wp.get("native_preparation_wait_count") or 0
        prep_ns = wp.get("native_preparation_wait_ns") or 0
        sync_cnt = wp.get("sync_count") or 0
        fdatasync_ns = wp.get("fdatasync_ns") or 0
        commit_groups = wp.get("commit_groups") or 0
        commit_buffers = wp.get("commit_buffers") or 0
        commit_bytes = wp.get("commit_bytes") or 0
        wal_io_stable = wp.get("wal_io_stable") is True
        wal_io_s = wp.get("wal_io_start") or {}
        wal_io_e = wp.get("wal_io_end") or {}

        def io_delta(k: str):
            if not wal_io_stable:
                return None
            a = wal_io_s.get(k)
            b = wal_io_e.get(k)
            if isinstance(a, (int, float)) and isinstance(b, (int, float)):
                return b - a
            return None

        row.update(
            {
                "thread_sample_ok": ts.get("sample_ok"),
                "thread_sample_dt_s": ts.get("sample_dt_s"),
                "wal_io_worker_cpu_pct": ts.get("wal_io_worker_cpu_pct"),
                "tokio_worker_cpu_sum_pct": ts.get("tokio_worker_cpu_sum_pct"),
                "tokio_worker_cpu_max_pct": ts.get("tokio_worker_cpu_max_pct"),
                "extent_lookahead_cpu_pct": ts.get("extent_lookahead_cpu_pct"),
                "all_threads_cpu_sum_pct": ts.get("all_threads_cpu_sum_pct"),
                "wal_io_stable": wp.get("wal_io_stable"),
                "commit_groups": commit_groups,
                "commit_solo_groups": wp.get("commit_solo_groups"),
                "commit_buffers": commit_buffers,
                "avg_group_size": round(commit_buffers / commit_groups, 2) if commit_groups > 0 else None,
                "commit_bytes": commit_bytes,
                "wal_bytes_per_op": round(commit_bytes / ops, 1) if ops > 0 else None,
                "v8_inflight_tickets_max": wp.get("v8_inflight_tickets_max"),
                "v8_inflight_occupancy_mean": round(occ_sum / occ_samples, 2) if occ_samples > 0 else None,
                "native_credit_wait_us_mean": round(credit_ns / credit_cnt / 1000.0, 2) if credit_cnt > 0 else None,
                "native_prep_wait_us_mean": round(prep_ns / prep_cnt / 1000.0, 2) if prep_cnt > 0 else None,
                "v8_ticket_window_full_wait_count": wp.get("v8_ticket_window_full_wait_count"),
                "outstanding_write_sqes_max": wp.get("outstanding_write_sqes_max"),
                "inflight_groups_max": wp.get("inflight_groups_max"),
                "sync_count": sync_cnt,
                "fdatasync_us_mean": round(fdatasync_ns / sync_cnt / 1000.0, 2) if sync_cnt > 0 else None,
                "frontier_writes": wp.get("frontier_writes"),
                "worker_data_sqes_submitted": io_delta("worker_data_sqes_submitted"),
                "worker_fsync_sqe_count": io_delta("worker_fsync_sqe_count"),
                "worker_packed_data_frames": io_delta("worker_packed_data_frames"),
                "worker_packed_tickets": io_delta("worker_packed_tickets"),
                "worker_solo_deferred_data_frames": io_delta("worker_solo_deferred_data_frames"),
                "worker_deferred_placement_cpu_ms": (
                    round(io_delta("worker_deferred_placement_cpu_ns") / 1e6, 2)
                    if io_delta("worker_deferred_placement_cpu_ns") is not None
                    else None
                ),
                "worker_deferred_stamp_cpu_ms": (
                    round(io_delta("worker_deferred_stamp_cpu_ns") / 1e6, 2)
                    if io_delta("worker_deferred_stamp_cpu_ns") is not None
                    else None
                ),
                "worker_packed_encode_cpu_ms": (
                    round(io_delta("worker_packed_encode_cpu_ns") / 1e6, 2)
                    if io_delta("worker_packed_encode_cpu_ns") is not None
                    else None
                ),
            }
        )
    return row


def write_csv(path: Path, rows: list[dict]) -> None:
    if rows:
        with path.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)


def write_outputs(out_dir: Path, plan: dict, formal_rows: list[dict], diag_rows: list[dict], patch_sha: str, *, failed: bool) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    write_csv(out_dir / "formal_runs.csv", formal_rows)
    write_csv(out_dir / "diag_runs.csv", diag_rows)

    formal_agg: dict = {}
    for cell, threads, value_size in FORMAL_CELLS:
        subset = [r for r in formal_rows if r["cell"] == cell]
        if not subset:
            continue

        def mean_of(key: str, ndigits: int = 2) -> float | None:
            vals = [r[key] for r in subset if r[key] is not None]
            return round(statistics.mean(vals), ndigits) if vals else None

        formal_agg[cell] = {
            "threads": threads,
            "value_size": value_size,
            "n": len(subset),
            "tps_mean": mean_of("tps", 2),
            "tps_median": round(statistics.median([r["tps"] for r in subset]), 2),
            "p50_us_mean": mean_of("p50_us", 2),
            "p99_us_mean": mean_of("p99_us", 2),
            "p999_us_mean": mean_of("p999_us", 2),
            "cpu_us_per_put_mean": mean_of("cpu_us_per_put", 3),
            "total_vcpus_used_mean": mean_of("total_vcpus_used", 2),
            "peak_rss_mib_mean": mean_of("peak_rss_mib", 2),
            "device_nvme_mib_per_s_mean": mean_of("device_nvme_mib_per_s", 2),
            "device_iops_mean": mean_of("device_iops", 1),
            "device_avg_qd_mean": mean_of("device_avg_qd", 2),
            "bytes_per_op_mean": mean_of("bytes_per_op", 1),
            "v8_header_flags_values": sorted({r["v8_header_flags"] for r in subset}),
        }

    summary = {
        "complete": (
            not failed
            and len(formal_rows) == len(plan["formal"])
            and len(diag_rows) == len(plan["diag"])
        ),
        "pinned_sha": PINNED_SHA,
        "patch_sha256": patch_sha,
        "planned_formal": len(plan["formal"]),
        "completed_formal": len(formal_rows),
        "planned_diag": len(plan["diag"]),
        "completed_diag": len(diag_rows),
        "formal_aggregates": formal_agg,
        "diag_runs": diag_rows,
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def run_suite() -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    for name in ("summary.json", "formal_runs.csv", "diag_runs.csv"):
        (RESULTS_DIR / name).unlink(missing_ok=True)
    (RESULTS_DIR / "remote-exit.json").write_text(
        json.dumps({"failed": True, "runs_started": 0, "error": "in_progress"}, indent=2) + "\n"
    )

    plan = build_plan()
    formal_rows: list[dict] = []
    diag_rows: list[dict] = []
    runs_started = 0
    failed = False
    error_msg: str | None = None
    patch_sha = ""

    try:
        BIN_DIR.mkdir(parents=True, exist_ok=True)
        DB_ROOT.mkdir(parents=True, exist_ok=True)
        mount_src, nvme_dev = detect_single_nvme()
        patch_sha = patch_max_segment_bytes()

        cargo_env = os.environ.copy()
        cargo_env["CARGO_HOME"] = str(Path.home() / ".cargo")
        cargo_env["RUSTUP_HOME"] = str(Path.home() / ".rustup")
        cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"

        formal_bin, formal_sha, formal_build_s = build_binary(
            "formal", ["--no-default-features"], WORK_DIR / "target-formal", cargo_env
        )
        diag_bin, diag_sha, diag_build_s = build_binary(
            "diag", ["--features", "bench"], WORK_DIR / "target-diag", cargo_env
        )

        run_cmd(["sync"])
        verify_device_idle(nvme_dev)

        (RESULTS_DIR / "builds.json").write_text(
            json.dumps(
                {
                    "pinned_sha": PINNED_SHA,
                    "patch_sha256": patch_sha,
                    "max_segment_bytes": 1073741824,
                    "formal_bin": formal_bin.name,
                    "formal_sha256": formal_sha,
                    "formal_build_s": formal_build_s,
                    "diag_bin": diag_bin.name,
                    "diag_sha256": diag_sha,
                    "diag_build_s": diag_build_s,
                },
                indent=2,
            )
            + "\n"
        )
        (RESULTS_DIR / "host-metadata.json").write_text(
            json.dumps(
                {
                    "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                    "kernel": platform.release(),
                    "machine": platform.machine(),
                    "mount_source": mount_src,
                    "nvme_device": nvme_dev,
                    "cpu_count": os.cpu_count(),
                    "pinned_sha": PINNED_SHA,
                    "patch_sha256": patch_sha,
                },
                indent=2,
            )
            + "\n"
        )
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

        # Suite 4a: 30 formal pure-WAL runs
        for entry in plan["formal"]:
            run_id = entry["run_id"]
            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
            cmd = [
                str(formal_bin),
                "--bench", "wal_async_point",
                "--path", str(db_dir),
                "--pitr-format", "v8",
                "--wal", "--pitr",
                "--wal-io-mode", "parallel",
                "--value-size", str(entry["value_size"]),
                "--compaction", "none",
                "--target-sst-size", "2147483648",
                "--memtable-limit", "8",
                "--threads", str(entry["threads"]),
                "--tokio-threads", "8",
                "--warmup-secs", "0",
                "--measurement-secs", "1",
                "--latency-sample-every", "10",
                "--output", "json",
            ]
            verify_device_idle(nvme_dev)
            disk_before = read_diskstats(nvme_dev)
            runs_started += 1
            rc, peak_rss_kib, wall_s, _ = run_cmd_with_rusage(
                cmd, env=env, stdout_path=run_dir / "stdout.log", stderr_path=run_dir / "stderr.log"
            )
            disk_after = read_diskstats(nvme_dev)
            delta = diff_diskstats(disk_before, disk_after)
            if rc != 0:
                err_txt = (run_dir / "stderr.log").read_text()[-500:]
                raise RuntimeError(f"{run_id} failed rc={rc}: {err_txt}")

            payload = extract_json_stdout((run_dir / "stdout.log").read_text())
            result_path = run_dir / "result.json"
            result_path.write_text(json.dumps(payload, indent=2) + "\n")
            meta = {
                "run_id": run_id, "suite": "formal", "binary_sha256": formal_sha,
                "result_sha256": sha256_file(result_path), "exit_code": rc,
                "wall_s": wall_s, "peak_rss_kib": peak_rss_kib, "disk_delta": delta,
                "toykv_env": {}, "command": cmd,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")
            row = summarize_run(entry, payload, delta, wall_s, peak_rss_kib)
            if row["v8_header_flags"] != 1:
                raise RuntimeError(f"{run_id}: unexpected v8_header_flags={row['v8_header_flags']} expected=1")
            formal_rows.append(row)
            print(
                f"[purewal-formal {len(formal_rows)}/30] {run_id}: tps={row['tps']:.1f} bpo={row['bytes_per_op']} vcpus={row['total_vcpus_used']} qd={row['device_avg_qd']} p999={row['p999_us']} wall={wall_s}s",
                flush=True,
            )
            if db_dir.exists():
                shutil.rmtree(db_dir)
            run_cmd(["sync"])

        # Suite 4b: 6 diag pure-WAL runs with accurate /proc/<pid>/task CPU% sampling
        for entry in plan["diag"]:
            run_id = entry["run_id"]
            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
            cmd = [
                str(diag_bin),
                "--bench", "wal_async_point",
                "--path", str(db_dir),
                "--pitr-format", "v8",
                "--wal", "--pitr",
                "--wal-io-mode", "parallel",
                "--wal-sync-diagnostics",
                "--value-size", str(entry["value_size"]),
                "--compaction", "none",
                "--target-sst-size", "2147483648",
                "--memtable-limit", "8",
                "--threads", str(entry["threads"]),
                "--tokio-threads", "8",
                "--warmup-secs", "0",
                "--measurement-secs", "1",
                "--latency-sample-every", "10",
                "--output", "json",
            ]
            verify_device_idle(nvme_dev)
            disk_before = read_diskstats(nvme_dev)
            runs_started += 1
            rc, peak_rss_kib, wall_s, thread_stats = run_cmd_with_rusage(
                cmd,
                env=env,
                stdout_path=run_dir / "stdout.log",
                stderr_path=run_dir / "stderr.log",
                sample_threads=True,
            )
            disk_after = read_diskstats(nvme_dev)
            delta = diff_diskstats(disk_before, disk_after)
            if rc != 0:
                err_txt = (run_dir / "stderr.log").read_text()[-500:]
                raise RuntimeError(f"{run_id} failed rc={rc}: {err_txt}")

            payload = extract_json_stdout((run_dir / "stdout.log").read_text())
            result_path = run_dir / "result.json"
            result_path.write_text(json.dumps(payload, indent=2) + "\n")
            meta = {
                "run_id": run_id, "suite": "diag", "binary_sha256": diag_sha,
                "result_sha256": sha256_file(result_path), "exit_code": rc,
                "wall_s": wall_s, "peak_rss_kib": peak_rss_kib, "disk_delta": delta,
                "thread_stats": thread_stats, "toykv_env": {}, "command": cmd,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")
            row = summarize_run(entry, payload, delta, wall_s, peak_rss_kib, thread_stats)
            diag_rows.append(row)
            print(
                f"[purewal-diag {len(diag_rows)}/6] {run_id}: tps={row['tps']:.1f} wal_worker={row['wal_io_worker_cpu_pct']}% tokio_sum={row['tokio_worker_cpu_sum_pct']}% grp={row['avg_group_size']} stable={row['wal_io_stable']} occ={row['v8_inflight_occupancy_mean']} fdatasync_us={row['fdatasync_us_mean']}",
                flush=True,
            )
            if db_dir.exists():
                shutil.rmtree(db_dir)
            run_cmd(["sync"])

    except Exception as exc:
        failed = True
        error_msg = str(exc)
        print(f"ERROR: {error_msg}", flush=True)
    finally:
        write_outputs(RESULTS_DIR, plan, formal_rows, diag_rows, patch_sha, failed=failed)
        (RESULTS_DIR / "remote-exit.json").write_text(
            json.dumps(
                {
                    "failed": failed,
                    "runs_started": runs_started,
                    "error": error_msg,
                },
                indent=2,
            )
            + "\n"
        )

    if failed:
        raise SystemExit(1)

    archive = MOUNT_POINT / "results" / "rfc040-sat-pure-wal-z3-results.tar.gz"
    if archive.exists():
        archive.unlink()
    run_cmd(["tar", "-czf", str(archive), "-C", str(RESULTS_DIR.parent), RESULTS_DIR.name])
    digest = sha256_file(archive)
    Path(f"{archive}.sha256").write_text(f"{digest}  {archive.name}\n")
    print(f"DONE! Archive: {archive} sha256={digest}", flush=True)


if __name__ == "__main__":
    run_suite()
