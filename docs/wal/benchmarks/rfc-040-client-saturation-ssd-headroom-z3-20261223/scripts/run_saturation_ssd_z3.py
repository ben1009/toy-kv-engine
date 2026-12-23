#!/usr/bin/env python3
"""Run Client Saturation & SSD Headroom experiment on GCP Z3 single NVMe SSD.

Suite 1 (formal, --no-default-features): 10 cells (C128..C2048 x {256B, 1KiB}) x 3 reps = 30 runs (2s warmup + 10s steady).
Suite 2 (diag, --features bench): 6 representative cells with /proc/<pid>/task CPU% sampling + wal_pipeline JSON.
Suite 3 (fio): {4k, 16k, 64k} x QD {1, 4, 16, 64, 128} x {async, fdatasync} = 30 runs on the same single SSD.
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
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PINNED_SHA = "92e7c9232e29d7c89ce4a85c23ee0aa9e46c8805"
PATCH_PATH = Path("/mnt/test-ssd/work/write-perf-steady-duration.patch")
PATCH_SHA256 = "34b9d6c8979879942e9f2256fb13c06030560c296b7d02c4afde4a0021f1cffe"
REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"
MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "rfc040-sat-ssd-z3"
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

FIO_BS = ["4k", "16k", "64k"]
FIO_QD = [1, 4, 16, 64, 128]
FIO_MODES = [("async", 0), ("fdatasync", 1)]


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


def verify_device_idle(dev: str, *, quiet_s: float = 2.0, timeout_s: float = 120.0) -> None:
    deadline = time.monotonic() + timeout_s
    last = read_diskstats(dev)
    quiet_since = time.monotonic()
    while time.monotonic() < deadline:
        time.sleep(0.5)
        cur = read_diskstats(dev)
        if cur["writes_completed"] == last["writes_completed"] and cur["sectors_written"] == last["sectors_written"]:
            if time.monotonic() - quiet_since >= quiet_s:
                return
        else:
            last = cur
            quiet_since = time.monotonic()
    raise RuntimeError(f"Device {dev} did not become idle within {timeout_s}s")


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise RuntimeError(f"No JSON object found in stdout:\n{text[:1000]}")
    return json.loads(text[start : end + 1])


def sample_proc_threads(pid: int) -> dict[int, tuple[str, int]]:
    """Return {tid: (comm, utime+stime ticks)} for pid."""
    out: dict[int, tuple[str, int]] = {}
    task_dir = Path(f"/proc/{pid}/task")
    if not task_dir.is_dir():
        return out
    for tid_dir in task_dir.iterdir():
        try:
            tid = int(tid_dir.name)
            comm = (tid_dir / "comm").read_text().strip()
            stat_txt = (tid_dir / "stat").read_text()
            rparen = stat_txt.rfind(")")
            fields = stat_txt[rparen + 2 :].split()
            # fields[11] = utime, fields[12] = stime (0-indexed after comm + state? Wait: state is fields[0])
            utime = int(fields[11])
            stime = int(fields[12])
            out[tid] = (comm, utime + stime)
        except (OSError, ValueError, IndexError):
            continue
    return out


def compute_thread_cpu_pct(
    before: dict[int, tuple[str, int]],
    after: dict[int, tuple[str, int]],
    dt_s: float,
) -> dict[str, float | None]:
    if dt_s <= 0:
        return {}
    clk_tck = os.sysconf(os.sysconf_names["SC_CLK_TCK"])
    by_comm: dict[str, list[float]] = {}
    for tid, (comm, ticks_after) in after.items():
        if tid in before:
            ticks_before = before[tid][1]
            pct = ((ticks_after - ticks_before) / clk_tck) / dt_s * 100.0
            by_comm.setdefault(comm, []).append(pct)

    def sum_prefix(prefix: str | tuple[str, ...]) -> float | None:
        vals = [v for k, vs in by_comm.items() if k.startswith(prefix) for v in vs]
        return round(sum(vals), 2) if vals else None

    def max_prefix(prefix: str | tuple[str, ...]) -> float | None:
        vals = [v for k, vs in by_comm.items() if k.startswith(prefix) for v in vs]
        return round(max(vals), 2) if vals else None

    return {
        "wal_io_worker_cpu_pct": max_prefix("wal-io-worker"),
        "tokio_worker_cpu_sum_pct": sum_prefix(("tokio-rt-worker", "tokio-runtime-w")),
        "tokio_worker_cpu_max_pct": max_prefix(("tokio-rt-worker", "tokio-runtime-w")),
        "extent_lookahead_cpu_pct": sum_prefix("toy-kv-v8-ext" + "en"),
        "all_threads_cpu_sum_pct": round(sum(v for vs in by_comm.values() for v in vs), 2),
        "raw_by_comm": {k: [round(x, 1) for x in sorted(vs, reverse=True)] for k, vs in sorted(by_comm.items())},
    }


def run_cmd_with_rusage(
    cmd: list[str],
    *,
    env: dict[str, str],
    stdout_path: Path,
    stderr_path: Path,
    sample_threads: bool = False,
) -> tuple[int, int, float, dict]:
    t0 = time.monotonic()
    with stdout_path.open("w") as out_f, stderr_path.open("w") as err_f:
        proc = subprocess.Popen(cmd, env=env, stdout=out_f, stderr=err_f)
        thread_stats: dict = {}
        if sample_threads:
            time.sleep(3.5)
            before = sample_proc_threads(proc.pid)
            ts0 = time.monotonic()
            time.sleep(7.0)
            after = sample_proc_threads(proc.pid)
            dt_s = time.monotonic() - ts0
            thread_stats = compute_thread_cpu_pct(before, after, dt_s)
        _, status, rusage = os.wait4(proc.pid, 0)
    wall_s = round(time.monotonic() - t0, 4)
    if os.WIFEXITED(status):
        rc = os.WEXITSTATUS(status)
    elif os.WIFSIGNALED(status):
        rc = -os.WTERMSIG(status)
    else:
        rc = status
    return rc, int(rusage.ru_maxrss), wall_s, thread_stats


def prepare_patched_repo() -> None:
    if not PATCH_PATH.is_file():
        raise RuntimeError(f"Missing patch file: {PATCH_PATH}")
    actual_patch_sha = sha256_file(PATCH_PATH)
    if actual_patch_sha != PATCH_SHA256:
        raise RuntimeError(f"Patch SHA mismatch: {actual_patch_sha} != {PATCH_SHA256}")

    if not (REPO_DIR / ".git").is_dir():
        run_cmd(["git", "clone", "--depth", "1", REPO_URL, str(REPO_DIR)])
    run_cmd(["git", "fetch", "--depth", "1", "origin", PINNED_SHA], cwd=REPO_DIR)
    run_cmd(["git", "checkout", "--detach", PINNED_SHA], cwd=REPO_DIR)
    head = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR, capture=True).stdout.strip()
    if head != PINNED_SHA:
        raise RuntimeError(f"HEAD mismatch: {head} != {PINNED_SHA}")
    dirty = run_cmd(["git", "status", "--porcelain"], cwd=REPO_DIR, capture=True).stdout.strip()
    if dirty:
        # Allow re-running if the exact patch is already applied.
        cur_diff = run_cmd(
            ["git", "diff", "--no-ext-diff", "--no-textconv", "--full-index", "--binary"],
            cwd=REPO_DIR,
            capture=True,
        ).stdout
        cur_sha = hashlib.sha256(cur_diff.encode()).hexdigest()
        if cur_sha != PATCH_SHA256:
            raise RuntimeError(f"Build checkout is dirty with unexpected diff (sha={cur_sha})")
        print(f"Verified repo already has patch {PATCH_SHA256[:12]} applied", flush=True)
        return
    run_cmd(["git", "apply", str(PATCH_PATH)], cwd=REPO_DIR)
    print(f"Applied patch {PATCH_SHA256[:12]} onto {PINNED_SHA[:8]}", flush=True)


def build_binary(label: str, feature_args: list[str], target_dir: Path, cargo_env: dict[str, str]) -> tuple[Path, str, float]:
    bin_path = BIN_DIR / f"write-perf-{PINNED_SHA[:8]}-{label}"
    sidecar = Path(f"{bin_path}.sha256")
    if bin_path.is_file() and sidecar.is_file():
        expected = sidecar.read_text().strip().split()[0]
        actual = sha256_file(bin_path)
        if actual == expected:
            print(f"Reusing verified binary {bin_path.name} ({actual[:12]})", flush=True)
            return bin_path, actual, 0.0
    print(f"Building {bin_path.name} ({' '.join(feature_args)})...", flush=True)
    t0 = time.time()
    run_cmd(
        ["cargo", "build", "--locked", "--release", *feature_args, "--bin", "write-perf"],
        cwd=REPO_DIR,
        env={**cargo_env, "CARGO_TARGET_DIR": str(target_dir)},
    )
    shutil.copy2(target_dir / "release" / "write-perf", bin_path)
    build_s = round(time.time() - t0, 2)
    digest = sha256_file(bin_path)
    sidecar.write_text(f"{digest}  {bin_path.name}\n")
    print(f"Built {bin_path.name} in {build_s}s (sha256={digest[:12]})", flush=True)
    return bin_path, digest, build_s


def build_plan() -> dict:
    formal = []
    idx = 1
    for rep in (1, 2, 3):
        cells = FORMAL_CELLS if rep % 2 == 1 else list(reversed(FORMAL_CELLS))
        for cell, threads, value_size in cells:
            formal.append(
                {
                    "run_id": f"{idx:03d}-formal-{cell}-r{rep}",
                    "suite": "formal",
                    "cell": cell,
                    "threads": threads,
                    "value_size": value_size,
                    "rep": rep,
                    "warmup_secs": 2,
                    "measurement_secs": 10,
                }
            )
            idx += 1

    diag = []
    for i, (cell, threads, value_size) in enumerate(DIAG_CELLS, start=1):
        diag.append(
            {
                "run_id": f"{i:02d}-diag-{cell}",
                "suite": "diag",
                "cell": cell,
                "threads": threads,
                "value_size": value_size,
                "warmup_secs": 2,
                "measurement_secs": 10,
            }
        )

    fio = []
    fidx = 1
    for bs in FIO_BS:
        for mode, fdatasync in FIO_MODES:
            for qd in FIO_QD:
                fio.append(
                    {
                        "run_id": f"{fidx:02d}-fio-{bs}-{mode}-qd{qd}",
                        "bs": bs,
                        "mode": mode,
                        "fdatasync": fdatasync,
                        "iodepth": qd,
                    }
                )
                fidx += 1

    return {"formal": formal, "diag": diag, "fio": fio}


def summarize_wal_run(entry: dict, payload: dict, disk_delta: dict[str, int], wall_s: float, peak_rss_kib: int, thread_stats: dict | None = None) -> dict:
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
                "wal_bytes_per_op": round(commit_bytes / commit_buffers, 1) if commit_buffers > 0 else None,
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
    else:
        path.unlink(missing_ok=True)


def write_outputs(out_dir: Path, plan: dict, formal_rows: list[dict], diag_rows: list[dict], fio_rows: list[dict], *, failed: bool) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    write_csv(out_dir / "formal_runs.csv", formal_rows)
    write_csv(out_dir / "diag_runs.csv", diag_rows)
    write_csv(out_dir / "fio_runs.csv", fio_rows)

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
            and len(fio_rows) == len(plan["fio"])
        ),
        "pinned_sha": PINNED_SHA,
        "patch_sha256": PATCH_SHA256,
        "planned_formal": len(plan["formal"]),
        "completed_formal": len(formal_rows),
        "planned_diag": len(plan["diag"]),
        "completed_diag": len(diag_rows),
        "planned_fio": len(plan["fio"]),
        "completed_fio": len(fio_rows),
        "formal_aggregates": formal_agg,
        "diag_runs": diag_rows,
        "fio_runs": fio_rows,
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def run_suite() -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    for name in ("summary.json", "formal_runs.csv", "diag_runs.csv", "fio_runs.csv"):
        (RESULTS_DIR / name).unlink(missing_ok=True)
    (RESULTS_DIR / "remote-exit.json").write_text(
        json.dumps({"failed": True, "runs_started": 0, "error": "in_progress"}, indent=2) + "\n"
    )

    plan = build_plan()
    formal_rows: list[dict] = []
    diag_rows: list[dict] = []
    fio_rows: list[dict] = []
    runs_started = 0
    failed = False
    error_msg: str | None = None

    try:
        BIN_DIR.mkdir(parents=True, exist_ok=True)
        DB_ROOT.mkdir(parents=True, exist_ok=True)
        mount_src, nvme_dev = detect_single_nvme()

        prepare_patched_repo()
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
                    "patch_sha256": PATCH_SHA256,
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
                    "patch_sha256": PATCH_SHA256,
                },
                indent=2,
            )
            + "\n"
        )
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

        # Suite 1: 30 formal steady-state runs
        for entry in plan["formal"]:
            run_id = entry["run_id"]
            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
            cmd = [
                "taskset", "-c", "0-15", str(formal_bin),
                "--bench", "wal_async_point",
                "--path", str(db_dir),
                "--pitr-format", "v8",
                "--wal", "--pitr",
                "--wal-io-mode", "parallel",
                "--value-size", str(entry["value_size"]),
                "--compaction", "none",
                "--target-sst-size", "536870912",
                "--memtable-limit", "8",
                "--threads", str(entry["threads"]),
                "--tokio-threads", "8",
                "--warmup-secs", str(entry["warmup_secs"]),
                "--measurement-secs", str(entry["measurement_secs"]),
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
            row = summarize_wal_run(entry, payload, delta, wall_s, peak_rss_kib)
            if row["v8_header_flags"] != 1:
                raise RuntimeError(f"{run_id}: unexpected v8_header_flags={row['v8_header_flags']} expected=1")
            formal_rows.append(row)
            print(
                f"[formal {len(formal_rows)}/30] {run_id}: tps={row['tps']:.1f} bpo={row['bytes_per_op']} vcpus={row['total_vcpus_used']} qd={row['device_avg_qd']} p999={row['p999_us']} wall={wall_s}s",
                flush=True,
            )
            if db_dir.exists():
                shutil.rmtree(db_dir)
            run_cmd(["sync"])

        # Suite 2: 6 diagnostic attribution runs with per-thread CPU% sampling
        for entry in plan["diag"]:
            run_id = entry["run_id"]
            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
            cmd = [
                "taskset", "-c", "0-15", str(diag_bin),
                "--bench", "wal_async_point",
                "--path", str(db_dir),
                "--pitr-format", "v8",
                "--wal", "--pitr",
                "--wal-io-mode", "parallel",
                "--wal-sync-diagnostics",
                "--value-size", str(entry["value_size"]),
                "--compaction", "none",
                "--target-sst-size", "536870912",
                "--memtable-limit", "8",
                "--threads", str(entry["threads"]),
                "--tokio-threads", "8",
                "--warmup-secs", str(entry["warmup_secs"]),
                "--measurement-secs", str(entry["measurement_secs"]),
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
            row = summarize_wal_run(entry, payload, delta, wall_s, peak_rss_kib, thread_stats)
            diag_rows.append(row)
            print(
                f"[diag {len(diag_rows)}/6] {run_id}: tps={row['tps']:.1f} wal_worker={row['wal_io_worker_cpu_pct']}% tokio_sum={row['tokio_worker_cpu_sum_pct']}% tokio_max={row['tokio_worker_cpu_max_pct']}% grp={row['avg_group_size']} fsync_us={row['fdatasync_us_mean']}",
                flush=True,
            )
            if db_dir.exists():
                shutil.rmtree(db_dir)
            run_cmd(["sync"])

        # Suite 3: 30 fio single-SSD headroom runs
        fio_file = WORK_DIR / "fio-test.bin"
        if fio_file.exists():
            fio_file.unlink()
        for entry in plan["fio"]:
            run_id = entry["run_id"]
            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            cmd = [
                "fio",
                f"--name={run_id}",
                f"--filename={fio_file}",
                "--size=2G",
                "--ioengine=io_uring",
                "--direct=1",
                "--rw=write",
                f"--bs={entry['bs']}",
                f"--iodepth={entry['iodepth']}",
                f"--fdatasync={entry['fdatasync']}",
                "--time_based=1",
                "--runtime=5",
                "--ramp_time=1",
                "--output-format=json",
            ]
            verify_device_idle(nvme_dev)
            runs_started += 1
            cp = run_cmd(cmd, capture=True)
            fio_json = json.loads(cp.stdout)
            (run_dir / "fio.json").write_text(json.dumps(fio_json, indent=2) + "\n")
            job = fio_json["jobs"][0]
            wr = job["write"]
            sync_info = job.get("sync") or {}
            frow = {
                "run_id": run_id,
                "bs": entry["bs"],
                "mode": entry["mode"],
                "fdatasync": entry["fdatasync"],
                "iodepth": entry["iodepth"],
                "iops": round(float(wr["iops"]), 1),
                "bw_mib_s": round(float(wr["bw_bytes"]) / (1024 * 1024), 2),
                "clat_mean_us": round(float(wr["clat_ns"]["mean"]) / 1000.0, 2),
                "clat_p99_us": round(float(wr["clat_ns"]["percentile"]["99.000000"]) / 1000.0, 2)
                if wr["clat_ns"].get("percentile", {}).get("99.000000") is not None
                else None,
                "clat_p999_us": round(float(wr["clat_ns"]["percentile"]["99.900000"]) / 1000.0, 2)
                if wr["clat_ns"].get("percentile", {}).get("99.900000") is not None
                else None,
                "sync_lat_mean_us": round(float(sync_info["lat_ns"]["mean"]) / 1000.0, 2)
                if isinstance(sync_info.get("lat_ns", {}).get("mean"), (int, float))
                and entry["fdatasync"] == 1
                else None,
            }
            fio_rows.append(frow)
            print(
                f"[fio {len(fio_rows)}/30] {run_id}: iops={frow['iops']} bw={frow['bw_mib_s']} MiB/s clat_mean={frow['clat_mean_us']}us sync={frow['sync_lat_mean_us']}us",
                flush=True,
            )
        if fio_file.exists():
            fio_file.unlink()
        run_cmd(["sync"])
    except BaseException as exc:
        failed = True
        error_msg = str(exc) or type(exc).__name__
        print(f"ERROR: {error_msg}", file=sys.stderr, flush=True)
        if not isinstance(exc, Exception):
            raise
    finally:
        write_outputs(RESULTS_DIR, plan, formal_rows, diag_rows, fio_rows, failed=failed)
        (RESULTS_DIR / "remote-exit.json").write_text(
            json.dumps({"failed": failed, "runs_started": runs_started, "error": error_msg}, indent=2) + "\n"
        )

    if failed:
        sys.exit(1)
    print(f"ALL {len(formal_rows)}/{len(plan['formal'])} FORMAL + {len(diag_rows)}/{len(plan['diag'])} DIAG + {len(fio_rows)}/{len(plan['fio'])} FIO COMPLETED", flush=True)


def recompute(results_dir: Path, out_dir: Path) -> None:
    if out_dir.resolve() == results_dir.resolve():
        raise RuntimeError("out_dir must differ from results_dir")
    plan = json.loads((results_dir / "plan.json").read_text())
    if plan != build_plan():
        raise RuntimeError("plan.json does not match build_plan()")
    remote_exit = json.loads((results_dir / "remote-exit.json").read_text())
    total_expected = len(plan["formal"]) + len(plan["diag"]) + len(plan["fio"])
    if remote_exit.get("failed") is not False or remote_exit.get("runs_started") != total_expected:
        raise RuntimeError(f"remote-exit.json mismatch: {remote_exit}")

    formal_rows = []
    for entry in plan["formal"]:
        run_dir = results_dir / "runs" / entry["run_id"]
        meta = json.loads((run_dir / "run-metadata.json").read_text())
        rp = run_dir / "result.json"
        if sha256_file(rp) != meta["result_sha256"]:
            raise RuntimeError(f"{entry['run_id']}: result_sha256 mismatch")
        row = summarize_wal_run(entry, json.loads(rp.read_text()), meta["disk_delta"], float(meta["wall_s"]), int(meta["peak_rss_kib"]))
        if row["v8_header_flags"] != 1:
            raise RuntimeError(f"{entry['run_id']}: expected v8_header_flags=1")
        formal_rows.append(row)

    diag_rows = []
    for entry in plan["diag"]:
        run_dir = results_dir / "runs" / entry["run_id"]
        meta = json.loads((run_dir / "run-metadata.json").read_text())
        rp = run_dir / "result.json"
        if sha256_file(rp) != meta["result_sha256"]:
            raise RuntimeError(f"{entry['run_id']}: result_sha256 mismatch")
        diag_rows.append(
            summarize_wal_run(entry, json.loads(rp.read_text()), meta["disk_delta"], float(meta["wall_s"]), int(meta["peak_rss_kib"]), meta.get("thread_stats"))
        )

    fio_rows = []
    for entry in plan["fio"]:
        run_dir = results_dir / "runs" / entry["run_id"]
        fio_json = json.loads((run_dir / "fio.json").read_text())
        job = fio_json["jobs"][0]
        wr = job["write"]
        sync_info = job.get("sync") or {}
        fio_rows.append(
            {
                "run_id": entry["run_id"],
                "bs": entry["bs"],
                "mode": entry["mode"],
                "fdatasync": entry["fdatasync"],
                "iodepth": entry["iodepth"],
                "iops": round(float(wr["iops"]), 1),
                "bw_mib_s": round(float(wr["bw_bytes"]) / (1024 * 1024), 2),
                "clat_mean_us": round(float(wr["clat_ns"]["mean"]) / 1000.0, 2),
                "clat_p99_us": round(float(wr["clat_ns"]["percentile"]["99.000000"]) / 1000.0, 2)
                if wr["clat_ns"].get("percentile", {}).get("99.000000") is not None
                else None,
                "clat_p999_us": round(float(wr["clat_ns"]["percentile"]["99.900000"]) / 1000.0, 2)
                if wr["clat_ns"].get("percentile", {}).get("99.900000") is not None
                else None,
                "sync_lat_mean_us": round(float(sync_info["lat_ns"]["mean"]) / 1000.0, 2)
                if isinstance(sync_info.get("lat_ns", {}).get("mean"), (int, float))
                and entry["fdatasync"] == 1
                else None,
            }
        )

    write_outputs(out_dir, plan, formal_rows, diag_rows, fio_rows, failed=False)
    print(f"Recomputed {len(formal_rows)} formal + {len(diag_rows)} diag + {len(fio_rows)} fio -> {out_dir}")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        run_suite()
    elif len(sys.argv) == 4 and sys.argv[1] == "--recompute":
        recompute(Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        print(f"usage: {sys.argv[0]} [--recompute <results_dir> <out_dir>]", file=sys.stderr)
        sys.exit(2)
