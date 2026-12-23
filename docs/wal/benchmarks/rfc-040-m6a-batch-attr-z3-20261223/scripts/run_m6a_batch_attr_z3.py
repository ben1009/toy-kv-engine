#!/usr/bin/env python3
"""Run 36-run diagnostic attribution experiment (A/B/C x 4 cells x 3 reps) on Z3 1 SSD."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PINNED_SHA = "1ac543d934f53ef13a4d217051e43b4d3bed4b97"
REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"
MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "rfc040-m6a-batch-attr-z3"
REPO_DIR = WORK_DIR / "toy-kv-engine"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

ARM_ENVS = {
    "arm_a": {},
    "arm_b": {"TOYKV_WAL_V8_DEFERRED_PLACEMENT": "1"},
    "arm_c": {
        "TOYKV_WAL_V8_DEFERRED_PLACEMENT": "1",
        "TOYKV_WAL_V8_PAGE_PACKING": "1",
    },
}

ARM_LABELS = {
    "arm_a": "Zero-env production default (NativeAsync, W=512, P=4, PointOnlyLookahead, writev=16, drain_cap=0)",
    "arm_b": "Deferred Placement (1 ticket/page)",
    "arm_c": "Deferred Placement + 4 KiB Worker Page Packing",
}

LATIN_3 = [
    ["arm_a", "arm_b", "arm_c"],
    ["arm_b", "arm_c", "arm_a"],
    ["arm_c", "arm_a", "arm_b"],
]

CELL_ORDER = [
    "batch16",
    "batch64",
    "mixed",
    "c512_point_1k",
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


def run_cmd_with_rusage(
    cmd: list[str],
    *,
    env: dict[str, str],
    stdout_path: Path,
    stderr_path: Path,
) -> tuple[int, int, float]:
    t0 = time.monotonic()
    with stdout_path.open("w") as out_f, stderr_path.open("w") as err_f:
        proc = subprocess.Popen(cmd, env=env, stdout=out_f, stderr=err_f)
        _, status, rusage = os.wait4(proc.pid, 0)
    wall_s = round(time.monotonic() - t0, 4)
    if os.WIFEXITED(status):
        returncode = os.WEXITSTATUS(status)
    elif os.WIFSIGNALED(status):
        returncode = -os.WTERMSIG(status)
    else:
        returncode = status
    return returncode, int(rusage.ru_maxrss), wall_s


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def ensure_binary(
    label: str, sha: str, feature_args: list[str], target_dir: Path, cargo_env: dict[str, str]
) -> tuple[Path, str, float]:
    bin_path = BIN_DIR / f"write-perf-{sha}-{label}"
    sidecar = Path(f"{bin_path}.sha256")
    if bin_path.is_file() and sidecar.is_file():
        expected = sidecar.read_text().strip().split()[0]
        actual = sha256_file(bin_path)
        if actual == expected:
            return bin_path, actual, 0.0
    print(f"Building write-perf-{label} at {sha[:8]}...", flush=True)
    t0 = time.time()
    run_cmd(
        ["cargo", "build", "--locked", "--release", *feature_args, "--bin", "write-perf"],
        cwd=REPO_DIR,
        env=cargo_env,
    )
    shutil.copy2(target_dir / "release" / "write-perf", bin_path)
    build_s = round(time.time() - t0, 2)
    digest = sha256_file(bin_path)
    sidecar.write_text(f"{digest}  {bin_path.name}\n")
    return bin_path, digest, build_s


def detect_single_nvme() -> tuple[str, str]:
    mount_src = run_cmd(
        ["findmnt", "-n", "-o", "SOURCE", str(MOUNT_POINT)], capture=True
    ).stdout.strip()
    base = Path(mount_src).name
    if not re.match(r"^nvme\d+n\d+$", base):
        raise RuntimeError(f"Expected single NVMe device mounted at {MOUNT_POINT}, got {mount_src}")
    return mount_src, base


def read_diskstats(dev: str) -> dict[str, int]:
    for line in Path("/proc/diskstats").read_text().splitlines():
        parts = line.split()
        if len(parts) >= 14 and parts[2] == dev:
            return {
                "writes_completed": int(parts[7]),
                "sectors_written": int(parts[9]),
                "write_ms": int(parts[10]),
                "io_ms": int(parts[12]),
            }
    raise RuntimeError(f"Device {dev} not found in /proc/diskstats")


def verify_device_idle(dev: str, wait_s: float = 2.0, timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        before = read_diskstats(dev)
        time.sleep(wait_s)
        after = read_diskstats(dev)
        if (
            after["sectors_written"] == before["sectors_written"]
            and after["writes_completed"] == before["writes_completed"]
            and after["io_ms"] == before["io_ms"]
        ):
            return
    raise RuntimeError(f"Device {dev} did not become idle within {timeout_s}s")


def diff_diskstats(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    return {k: after[k] - before[k] for k in before}


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise RuntimeError(f"No JSON object found in stdout:\n{text[:1000]}")
    return json.loads(text[start : end + 1])


def build_plan() -> list[dict]:
    cells = [
        {
            "cell": "batch16",
            "bench": "wal_batch_concurrent",
            "threads": 16,
            "num": 256000,
            "value_size": 1024,
            "batch_size": 16,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 1,
        },
        {
            "cell": "batch64",
            "bench": "wal_batch_concurrent",
            "threads": 16,
            "num": 640000,
            "value_size": 1024,
            "batch_size": 64,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 1,
        },
        {
            "cell": "mixed",
            "bench": "wal_mixed_point_batch",
            "threads": 16,
            "num": 128000,
            "value_size": 1024,
            "batch_size": 16,
            "mixed_batch_threads": 2,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
        },
        {
            "cell": "c512_point_1k",
            "bench": "wal_async_point",
            "threads": 512,
            "num": 128000,
            "value_size": 1024,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
        },
    ]

    plan: list[dict] = []
    idx = 1
    for rep_idx, order in enumerate(LATIN_3, start=1):
        for c in cells:
            for arm in order:
                plan.append(
                    {
                        "run_id": f"{idx:03d}-diag-{c['cell']}-r{rep_idx}-{arm}",
                        "suite": "diagnostic",
                        "cell": c["cell"],
                        "bench": c["bench"],
                        "threads": c["threads"],
                        "num": c["num"],
                        "value_size": c["value_size"],
                        "batch_size": c["batch_size"],
                        "mixed_batch_threads": c["mixed_batch_threads"],
                        "target_sst_size": c["target_sst_size"],
                        "memtable_limit": c["memtable_limit"],
                        "sample_every": c["sample_every"],
                        "rep": rep_idx,
                        "arm": arm,
                        "diagnostic": True,
                    }
                )
                idx += 1
    return plan


def summarize_metrics(
    entry: dict,
    payload: dict,
    disk_delta: dict[str, int],
    wall_s: float,
    peak_rss_kib: int,
) -> dict:
    res = payload["result"]
    params = payload.get("params") or {}
    lat = payload.get("latency") or res.get("latency_us") or {}
    end = (res.get("wal_pipeline") or {}).get("wal_io_end") or {}
    ops = int(res["ops"])
    elapsed_ms = float(res.get("measure_elapsed_ms") or res.get("elapsed_ms") or 0.0)
    tps = float(res["ops_per_sec"])

    cpu_user = res.get("process_cpu_user_ms")
    cpu_sys = res.get("process_cpu_system_ms")
    cpu_us_per_put = (
        ((float(cpu_user) + float(cpu_sys)) * 1000.0) / ops
        if isinstance(cpu_user, (int, float)) and isinstance(cpu_sys, (int, float)) and ops > 0
        else None
    )

    bytes_written = int(disk_delta["sectors_written"]) * 512
    nvme_process_mib_per_s = (bytes_written / (1024 * 1024)) / wall_s if wall_s > 0 else None
    bytes_per_op = bytes_written / ops if ops > 0 else None

    def lat_us(ms_key: str, us_key: str) -> float | None:
        if isinstance(lat.get(ms_key), (int, float)):
            return round(float(lat[ms_key]) * 1000.0, 2)
        if isinstance(lat.get(us_key), (int, float)):
            return round(float(lat[us_key]), 2)
        return None

    data_bufs = end.get("worker_data_buffers_completed")
    data_sqes = end.get("worker_data_sqes_submitted")
    fsync_sqes = end.get("worker_fsync_sqe_count")
    packed_frames = end.get("worker_packed_data_frames")
    packed_tickets = end.get("worker_packed_tickets")

    return {
        "run_id": entry["run_id"],
        "cell": entry["cell"],
        "bench": entry["bench"],
        "threads": entry["threads"],
        "rep": entry["rep"],
        "arm": entry["arm"],
        "ops": ops,
        "tps": round(tps, 2),
        "measure_elapsed_ms": round(elapsed_ms, 2),
        "wall_s": round(wall_s, 3),
        "peak_rss_kib": peak_rss_kib,
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "cpu_us_per_put": round(cpu_us_per_put, 3) if cpu_us_per_put is not None else None,
        "p50_us": lat_us("p50_ms", "p50"),
        "p99_us": lat_us("p99_ms", "p99"),
        "p999_us": lat_us("p999_ms", "p999"),
        "bytes_written": bytes_written,
        "nvme_process_mib_per_s": (
            round(nvme_process_mib_per_s, 2) if nvme_process_mib_per_s is not None else None
        ),
        "bytes_per_op": round(bytes_per_op, 1) if bytes_per_op is not None else None,
        "v8_header_flags_start": params.get("v8_header_flags"),
        "v8_header_flags_end": end.get("worker_v8_header_flags"),
        "worker_data_buffers_completed": data_bufs,
        "worker_data_sqes_submitted": data_sqes,
        "data_sqe_per_op": (
            round(float(data_sqes) / ops, 5)
            if isinstance(data_sqes, (int, float)) and ops > 0
            else None
        ),
        "worker_data_writev_sqe_count": end.get("worker_data_writev_sqe_count"),
        "worker_data_writev_buffers_coalesced": end.get("worker_data_writev_buffers_coalesced"),
        "worker_fsync_sqe_count": fsync_sqes,
        "avg_group_size": (
            round(ops / float(fsync_sqes), 2)
            if isinstance(fsync_sqes, (int, float)) and fsync_sqes > 0
            else None
        ),
        "worker_packed_data_frames": packed_frames,
        "worker_packed_tickets": packed_tickets,
        "worker_solo_deferred_data_frames": end.get("worker_solo_deferred_data_frames"),
        "tickets_per_packed_page": (
            round(float(packed_tickets) / float(packed_frames), 3)
            if isinstance(packed_tickets, (int, float))
            and isinstance(packed_frames, (int, float))
            and packed_frames > 0
            else None
        ),
        "tickets_per_data_page": (
            round(ops / float(data_bufs), 3)
            if entry["bench"] == "wal_async_point"
            and isinstance(data_bufs, (int, float))
            and data_bufs > 0
            else None
        ),
        "worker_deferred_placement_cpu_ns": end.get("worker_deferred_placement_cpu_ns"),
        "worker_deferred_stamp_cpu_ns": end.get("worker_deferred_stamp_cpu_ns"),
        "worker_packed_encode_cpu_ns": end.get("worker_packed_encode_cpu_ns"),
        "worker_deferred_hol_blocked_polls": end.get("worker_deferred_hol_blocked_polls"),
        "worker_deferred_hol_blocked_wall_ns": end.get("worker_deferred_hol_blocked_wall_ns"),
        "worker_deferred_extent_pending_stalls": end.get("worker_deferred_extent_pending_stalls"),
        "worker_deferred_allocator_busy_retries": end.get("worker_deferred_allocator_busy_retries"),
    }


def write_outputs(
    out_dir: Path,
    plan: list[dict],
    rows: list[dict],
    sha: str,
    *,
    failed: bool,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    if rows:
        with (out_dir / "runs.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
    else:
        (out_dir / "runs.csv").unlink(missing_ok=True)

    summary: dict = {
        "complete": (not failed and len(rows) == len(plan)),
        "planned_runs": len(plan),
        "completed_runs": len(rows),
        "sha": sha,
        "suite": "diagnostic-attribution",
        "arm_labels": ARM_LABELS,
        "aggregates": {},
    }

    mean_keys = [
        ("tps_mean", "tps", 2),
        ("peak_rss_mib_mean", "peak_rss_mib", 2),
        ("cpu_us_per_put_mean", "cpu_us_per_put", 3),
        ("p50_us_mean", "p50_us", 2),
        ("p99_us_mean", "p99_us", 2),
        ("p999_us_mean", "p999_us", 2),
        ("nvme_process_mib_per_s_mean", "nvme_process_mib_per_s", 2),
        ("bytes_per_op_mean", "bytes_per_op", 1),
        ("data_buffers_completed_mean", "worker_data_buffers_completed", 1),
        ("data_sqes_mean", "worker_data_sqes_submitted", 1),
        ("data_sqe_per_op_mean", "data_sqe_per_op", 5),
        ("writev_sqes_mean", "worker_data_writev_sqe_count", 1),
        ("writev_coalesced_mean", "worker_data_writev_buffers_coalesced", 1),
        ("fsync_sqes_mean", "worker_fsync_sqe_count", 1),
        ("avg_group_size_mean", "avg_group_size", 2),
        ("packed_data_frames_mean", "worker_packed_data_frames", 1),
        ("packed_tickets_mean", "worker_packed_tickets", 1),
        ("solo_deferred_data_frames_mean", "worker_solo_deferred_data_frames", 1),
        ("tickets_per_packed_page_mean", "tickets_per_packed_page", 3),
        ("tickets_per_data_page_mean", "tickets_per_data_page", 3),
        ("placement_cpu_ms_mean", "worker_deferred_placement_cpu_ns", 3),
        ("stamp_cpu_ms_mean", "worker_deferred_stamp_cpu_ns", 3),
        ("packed_encode_cpu_ms_mean", "worker_packed_encode_cpu_ns", 3),
        ("hol_blocked_polls_mean", "worker_deferred_hol_blocked_polls", 1),
        ("hol_blocked_wall_ms_mean", "worker_deferred_hol_blocked_wall_ns", 3),
        ("extent_pending_stalls_mean", "worker_deferred_extent_pending_stalls", 1),
        ("allocator_busy_retries_mean", "worker_deferred_allocator_busy_retries", 1),
    ]

    for cell in CELL_ORDER:
        cell_out: dict = {}
        for arm in ("arm_a", "arm_b", "arm_c"):
            subset = [r for r in rows if r["cell"] == cell and r["arm"] == arm]
            if not subset:
                continue
            arm_agg: dict = {"n": len(subset)}
            for out_key, src_key, ndigits in mean_keys:
                vals = [r[src_key] for r in subset if r[src_key] is not None]
                if vals:
                    m = statistics.mean(vals)
                    if out_key.endswith("_ms_mean"):
                        m = m / 1_000_000.0
                    arm_agg[out_key] = round(m, ndigits)
                else:
                    arm_agg[out_key] = None
            arm_agg["v8_header_flags_start_values"] = sorted(
                {r["v8_header_flags_start"] for r in subset}
            )
            arm_agg["v8_header_flags_end_values"] = sorted(
                {r["v8_header_flags_end"] for r in subset}
            )
            cell_out[arm] = arm_agg
        if "arm_a" in cell_out and "arm_b" in cell_out and cell_out["arm_a"]["tps_mean"]:
            cell_out["b_vs_a_tps_pct"] = round(
                ((cell_out["arm_b"]["tps_mean"] / cell_out["arm_a"]["tps_mean"]) - 1.0) * 100.0, 2
            )
        if "arm_a" in cell_out and "arm_c" in cell_out and cell_out["arm_a"]["tps_mean"]:
            cell_out["c_vs_a_tps_pct"] = round(
                ((cell_out["arm_c"]["tps_mean"] / cell_out["arm_a"]["tps_mean"]) - 1.0) * 100.0, 2
            )
        if "arm_b" in cell_out and "arm_c" in cell_out and cell_out["arm_b"]["tps_mean"]:
            cell_out["c_vs_b_tps_pct"] = round(
                ((cell_out["arm_c"]["tps_mean"] / cell_out["arm_b"]["tps_mean"]) - 1.0) * 100.0, 2
            )
        if cell_out:
            summary["aggregates"][cell] = cell_out

    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def run_suite() -> None:
    mount_src, nvme_dev = detect_single_nvme()
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    if not (REPO_DIR / ".git").is_dir():
        run_cmd(["git", "clone", "--depth", "1", REPO_URL, str(REPO_DIR)])
    run_cmd(["git", "fetch", "--depth", "1", "origin", PINNED_SHA], cwd=REPO_DIR)
    run_cmd(["git", "checkout", "--force", PINNED_SHA], cwd=REPO_DIR)
    sha = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR, capture=True).stdout.strip()
    if sha != PINNED_SHA:
        raise RuntimeError(f"HEAD SHA mismatch: {sha} != {PINNED_SHA}")

    cargo_env = os.environ.copy()
    cargo_env["CARGO_HOME"] = str(Path.home() / ".cargo")
    cargo_env["RUSTUP_HOME"] = str(Path.home() / ".rustup")
    cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"

    diag_target = WORK_DIR / "target-diag"
    diag_env = {**cargo_env, "CARGO_TARGET_DIR": str(diag_target)}
    diag_bin, diag_sha, diag_build_s = ensure_binary(
        "diag-bench", sha, ["--features", "bench"], diag_target, diag_env
    )

    builds = {
        "sha": sha,
        "diag_bin": str(diag_bin),
        "diag_bin_sha256": diag_sha,
        "diag_build_s": diag_build_s,
    }
    (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

    host_meta = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "mount_source": mount_src,
        "nvme_device": nvme_dev,
        "cpu_count": os.cpu_count(),
        "sha": sha,
        "arm_envs": ARM_ENVS,
        "arm_labels": ARM_LABELS,
    }
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

    rows: list[dict] = []
    runs_started = 0
    failed = False
    error_msg: str | None = None

    try:
        for entry in plan:
            run_id = entry["run_id"]
            arm = entry["arm"]
            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            live_sha = sha256_file(diag_bin)
            if live_sha != diag_sha:
                raise RuntimeError(f"{run_id}: binary SHA mismatch: {live_sha} != {diag_sha}")

            env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
            env.update(ARM_ENVS[arm])

            cmd = [
                "taskset",
                "-c",
                "0-15",
                str(diag_bin),
                "--bench",
                entry["bench"],
                "--path",
                str(db_dir),
                "--pitr-format",
                "v8",
                "--wal",
                "--pitr",
                "--wal-io-mode",
                "parallel",
                "--value-size",
                str(entry["value_size"]),
                "--compaction",
                "none",
                "--target-sst-size",
                str(entry["target_sst_size"]),
                "--memtable-limit",
                str(entry["memtable_limit"]),
                "--threads",
                str(entry["threads"]),
                "--tokio-threads",
                "8",
                "--num",
                str(entry["num"]),
                "--latency-sample-every",
                str(entry["sample_every"]),
                "--output",
                "json",
            ]
            if entry["batch_size"] is not None:
                cmd.extend(["--wal-batch-size", str(entry["batch_size"])])
            if entry["mixed_batch_threads"] is not None:
                cmd.extend(["--mixed-batch-threads", str(entry["mixed_batch_threads"])])

            stdout_path = run_dir / "stdout.log"
            stderr_path = run_dir / "stderr.log"

            verify_device_idle(nvme_dev)
            disk_before = read_diskstats(nvme_dev)
            runs_started += 1
            rc, peak_rss_kib, wall_s = run_cmd_with_rusage(
                cmd, env=env, stdout_path=stdout_path, stderr_path=stderr_path
            )
            disk_after = read_diskstats(nvme_dev)
            delta = diff_diskstats(disk_before, disk_after)

            stdout_txt = stdout_path.read_text()
            stderr_txt = stderr_path.read_text()
            if rc != 0:
                raise RuntimeError(
                    f"Run {run_id} failed with exit code {rc}: {stderr_txt[-500:]}"
                )

            payload = extract_json_stdout(stdout_txt)
            (run_dir / "result.json").write_text(json.dumps(payload, indent=2) + "\n")

            meta = {
                "run_id": run_id,
                "sha": sha,
                "arm": arm,
                "cell": entry["cell"],
                "diagnostic": True,
                "binary_sha256": live_sha,
                "exit_code": rc,
                "wall_s": wall_s,
                "peak_rss_kib": peak_rss_kib,
                "disk_delta": delta,
                "toykv_env": {k: v for k, v in sorted(env.items()) if k.startswith("TOYKV_")},
                "command": cmd,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            row = summarize_metrics(entry, payload, delta, wall_s, peak_rss_kib)
            expected_flags = 1 if arm == "arm_c" else 0
            if (
                row["v8_header_flags_start"] != expected_flags
                or row["v8_header_flags_end"] != expected_flags
            ):
                raise RuntimeError(
                    f"{run_id}: unexpected v8_header_flags start={row['v8_header_flags_start']} end={row['v8_header_flags_end']} expected={expected_flags}"
                )

            rows.append(row)
            plc_ms = (row["worker_deferred_placement_cpu_ns"] or 0) / 1e6
            st_ms = (row["worker_deferred_stamp_cpu_ns"] or 0) / 1e6
            pk_ms = (row["worker_packed_encode_cpu_ns"] or 0) / 1e6
            hol_ms = (row["worker_deferred_hol_blocked_wall_ns"] or 0) / 1e6
            print(
                f"[{runs_started}/{len(plan)}] {run_id}: tps={row['tps']:.1f} flags={row['v8_header_flags_start']}/{row['v8_header_flags_end']} sqe={row['worker_data_sqes_submitted']} fsync={row['worker_fsync_sqe_count']} plc={plc_ms:.2f}ms st={st_ms:.2f}ms pk={pk_ms:.2f}ms hol={row['worker_deferred_hol_blocked_polls']}({hol_ms:.2f}ms) wall={wall_s}s",
                flush=True,
            )

            if db_dir.exists():
                shutil.rmtree(db_dir)
    except BaseException as exc:
        failed = True
        error_msg = str(exc) or type(exc).__name__
        print(f"ERROR: {error_msg}", file=sys.stderr, flush=True)
        if not isinstance(exc, Exception):
            raise
    finally:
        write_outputs(RESULTS_DIR, plan, rows, sha, failed=failed)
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
        sys.exit(1)
    print(f"ALL {len(rows)}/{len(plan)} RUNS COMPLETED SUCCESSFULLY", flush=True)


def recompute(results_dir: Path, out_dir: Path) -> None:
    plan = json.loads((results_dir / "plan.json").read_text())
    builds = json.loads((results_dir / "builds.json").read_text())
    remote_exit = json.loads((results_dir / "remote-exit.json").read_text())
    if builds.get("sha") != PINNED_SHA:
        raise RuntimeError(f"Expected builds.json sha={PINNED_SHA}, got {builds.get('sha')}")
    if remote_exit.get("failed") is not False:
        raise RuntimeError(f"remote-exit.json indicates failure: {remote_exit}")
    if remote_exit.get("runs_started") != len(plan):
        raise RuntimeError(
            f"runs_started mismatch: {remote_exit.get('runs_started')} != {len(plan)}"
        )

    rows = []
    for entry in plan:
        run_id = entry["run_id"]
        run_dir = results_dir / "runs" / run_id
        meta = json.loads((run_dir / "run-metadata.json").read_text())
        payload = json.loads((run_dir / "result.json").read_text())
        if meta.get("run_id") != run_id or meta.get("sha") != PINNED_SHA:
            raise RuntimeError(f"{run_id}: metadata mismatch")
        if meta.get("arm") != entry["arm"] or meta.get("exit_code") != 0:
            raise RuntimeError(f"{run_id}: arm or exit_code mismatch")
        if meta.get("binary_sha256") != builds.get("diag_bin_sha256"):
            raise RuntimeError(f"{run_id}: binary_sha256 mismatch")
        if (meta.get("toykv_env") or {}) != ARM_ENVS[entry["arm"]]:
            raise RuntimeError(f"{run_id}: toykv_env mismatch")
        if int(payload["result"]["ops"]) != int(entry["num"]):
            raise RuntimeError(f"{run_id}: ops mismatch")
        rows.append(
            summarize_metrics(
                entry, payload, meta["disk_delta"], float(meta["wall_s"]), int(meta["peak_rss_kib"])
            )
        )

    write_outputs(out_dir, plan, rows, PINNED_SHA, failed=False)
    print(f"Recomputed {len(rows)}/{len(plan)} runs -> {out_dir}")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        run_suite()
    elif len(sys.argv) == 4 and sys.argv[1] == "--recompute":
        recompute(Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        print(
            f"usage: {sys.argv[0]} [--recompute <results_dir> <out_dir>]",
            file=sys.stderr,
        )
        sys.exit(2)
