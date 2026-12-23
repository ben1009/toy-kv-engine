#!/usr/bin/env python3
"""Run 87-run (81 formal + 6 diagnostic) RFC 040 M5 3-arm page-packing A/B on Z3 1 SSD."""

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

PINNED_SHA = "74f0ba5584e6aef4a9e39f7fe6b4c2cf95bd17d6"
REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"
MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "rfc040-m5-page-packing-z3"
REPO_DIR = WORK_DIR / "toy-kv-engine"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

WAL_V8_HEADER_LEN = 4096
WAL_V8_FRAME_LEN = 4096
WAL_V8_FRAME_MAGIC = b"TKVW8FR1"
WAL_V8_HEADER_FLAG_PACKED_DATA = 0x0001

# Arm A: Zero-env production default (NativeAsync, W=512, P=4, PointOnlyLookahead, writev=16, drain_cap=0).
# Arm B: Deferred Placement (1 ticket/page).
# Arm C: Deferred Placement + 4 KiB Worker Page Packing.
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

DIAG_BUDGET_CUTOFF_S = 35 * 60

CELL_ORDER = [
    "c1_point_1k",
    "c16_point_1k",
    "c128_point_1k",
    "c512_point_1k",
    "c128_point_256b",
    "c512_point_256b",
    "batch64",
    "mixed",
    "rotation_c256_1k",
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
    """Run cmd writing stdout/stderr to files and reap via os.wait4 to capture ru_maxrss (KiB)."""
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


def inspect_v8_wal_dir(db_dir: Path) -> dict:
    """Scan all V8 *.wal files in db_dir for header flags, frame counts, and packed tickets."""
    wal_files = 0
    header_flags_seen: set[int] = set()
    data_frames = 0
    frontier_frames = 0
    packed_data_frames = 0
    packed_tickets = 0

    for wal_path in sorted(db_dir.rglob("*.wal")):
        try:
            with wal_path.open("rb") as f:
                header = f.read(WAL_V8_HEADER_LEN)
                if len(header) < WAL_V8_HEADER_LEN:
                    continue
                version = int.from_bytes(header[4:6], "big")
                if version != 8:
                    continue
                wal_files += 1
                flags = int.from_bytes(header[6:8], "big")
                header_flags_seen.add(flags)

                while True:
                    frame = f.read(WAL_V8_FRAME_LEN)
                    if len(frame) < WAL_V8_FRAME_LEN:
                        break
                    if frame[:8] != WAL_V8_FRAME_MAGIC:
                        if all(b == 0 for b in frame):
                            break
                        continue
                    kind = int.from_bytes(frame[10:12], "big")
                    if kind == 1:
                        data_frames += 1
                    elif kind == 2:
                        frontier_frames += 1
                    elif kind == 3:
                        packed_data_frames += 1
                        # 64-byte frame header + 8-byte packed header prefix -> record_count at [72:74]
                        rec_count = int.from_bytes(frame[72:74], "big")
                        packed_tickets += rec_count
        except OSError:
            continue

    combined_flags = 0
    for fl in header_flags_seen:
        combined_flags |= fl
    total_data_pages = data_frames + packed_data_frames
    total_tickets = data_frames + packed_tickets
    return {
        "wal_files": wal_files,
        "wal_header_flags": combined_flags,
        "wal_header_flags_has_packed_data": bool(combined_flags & WAL_V8_HEADER_FLAG_PACKED_DATA),
        "wal_data_frames": data_frames,
        "wal_frontier_frames": frontier_frames,
        "wal_packed_data_frames": packed_data_frames,
        "wal_packed_tickets": packed_tickets,
        "tickets_per_packed_page": (
            round(packed_tickets / packed_data_frames, 3) if packed_data_frames > 0 else None
        ),
        "tickets_per_data_page": (
            round(total_tickets / total_data_pages, 3) if total_data_pages > 0 else None
        ),
    }


def build_plan() -> list[dict]:
    plan: list[dict] = []
    idx = 1

    cells = [
        {
            "cell": "c1_point_1k",
            "bench": "wal_async_point",
            "threads": 1,
            "num": 32000,
            "value_size": 1024,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 1,
        },
        {
            "cell": "c16_point_1k",
            "bench": "wal_async_point",
            "threads": 16,
            "num": 64000,
            "value_size": 1024,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 1,
        },
        {
            "cell": "c128_point_1k",
            "bench": "wal_async_point",
            "threads": 128,
            "num": 128000,
            "value_size": 1024,
            "batch_size": None,
            "mixed_batch_threads": None,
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
        {
            "cell": "c128_point_256b",
            "bench": "wal_async_point",
            "threads": 128,
            "num": 128000,
            "value_size": 256,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
        },
        {
            "cell": "c512_point_256b",
            "bench": "wal_async_point",
            "threads": 512,
            "num": 128000,
            "value_size": 256,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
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
            "cell": "rotation_c256_1k",
            "bench": "wal_async_point",
            "threads": 256,
            "num": 128000,
            "value_size": 1024,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 8388608,
            "memtable_limit": 2,
            "sample_every": 10,
        },
    ]

    # Suite 1: 81 Formal Release runs (3 Latin-square reps x 9 cells x 3 arms).
    for rep_idx, order in enumerate(LATIN_3, start=1):
        for c in cells:
            for arm in order:
                plan.append(
                    {
                        "run_id": f"{idx:03d}-formal-{c['cell']}-r{rep_idx}-{arm}",
                        "suite": "formal",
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
                        "diagnostic": False,
                    }
                )
                idx += 1

    # Suite 2: 6 Diagnostic runs (2 cells x 3 arms, bench feature).
    diag_cells = [c for c in cells if c["cell"] in ("c128_point_1k", "c512_point_256b")]
    for c in diag_cells:
        for arm in ("arm_a", "arm_b", "arm_c"):
            plan.append(
                {
                    "run_id": f"{idx:03d}-diag-{c['cell']}-r1-{arm}",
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
                    "rep": 1,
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
    wal_stats: dict,
) -> dict:
    res = payload["result"]
    lat = payload.get("latency") or res.get("latency_us") or {}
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

    row: dict = {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "cell": entry["cell"],
        "bench": entry["bench"],
        "threads": entry["threads"],
        "value_size": entry["value_size"],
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
        "max_us": lat_us("max_ms", "max"),
        "bytes_written": bytes_written,
        "nvme_process_mib_per_s": (
            round(nvme_process_mib_per_s, 2) if nvme_process_mib_per_s is not None else None
        ),
        "bytes_per_op": round(bytes_per_op, 1) if bytes_per_op is not None else None,
        "wal_files": wal_stats.get("wal_files"),
        "wal_header_flags": wal_stats.get("wal_header_flags"),
        "wal_data_frames": wal_stats.get("wal_data_frames"),
        "wal_frontier_frames": wal_stats.get("wal_frontier_frames"),
        "wal_packed_data_frames": wal_stats.get("wal_packed_data_frames"),
        "wal_packed_tickets": wal_stats.get("wal_packed_tickets"),
        "tickets_per_packed_page": wal_stats.get("tickets_per_packed_page"),
        "tickets_per_data_page": wal_stats.get("tickets_per_data_page"),
        "data_sqe_count": None,
        "data_sqe_per_op": None,
        "worker_data_writev_sqe_count": None,
        "worker_data_writev_buffers_coalesced": None,
        "worker_fsync_sqe_count": None,
        "avg_group_size": None,
        "max_inflight_tickets": None,
    }

    p = res.get("wal_pipeline") or {}
    end = p.get("wal_io_end") or {}
    if end:
        for k in (
            "max_inflight_tickets",
            "worker_data_writev_sqe_count",
            "worker_data_writev_buffers_coalesced",
            "worker_fsync_sqe_count",
        ):
            if k in end:
                row[k] = end[k]
        data_sqe = end.get("worker_data_sqe_count")
        if data_sqe is None:
            single = end.get("worker_data_single_sqe_count")
            writev = end.get("worker_data_writev_sqe_count")
            if isinstance(single, (int, float)) or isinstance(writev, (int, float)):
                data_sqe = (single or 0) + (writev or 0)
        if data_sqe is not None:
            row["data_sqe_count"] = int(data_sqe)
            if ops > 0:
                row["data_sqe_per_op"] = round(float(data_sqe) / ops, 4)
        fsync_sqe = end.get("worker_fsync_sqe_count")
        if isinstance(fsync_sqe, (int, float)) and fsync_sqe > 0:
            row["avg_group_size"] = round(ops / float(fsync_sqe), 2)
    return row


def write_outputs(
    out_dir: Path,
    plan: list[dict],
    rows: list[dict],
    sha: str,
    *,
    failed: bool,
    diagnostics_skipped_for_budget: bool = False,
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
        "diagnostics_skipped_for_budget": diagnostics_skipped_for_budget,
        "sha": sha,
        "arm_labels": ARM_LABELS,
        "formal_aggregates": {},
        "diagnostic_runs": [],
    }

    for cell in CELL_ORDER:
        cell_out: dict = {}
        for arm in ("arm_a", "arm_b", "arm_c"):
            subset = [
                r for r in rows if r["suite"] == "formal" and r["cell"] == cell and r["arm"] == arm
            ]
            if not subset:
                continue

            def mean_of(key: str, ndigits: int = 2) -> float | None:
                vals = [r[key] for r in subset if r[key] is not None]
                return round(statistics.mean(vals), ndigits) if vals else None

            tps_vals = [r["tps"] for r in subset]
            p999_vals = [r["p999_us"] for r in subset if r["p999_us"] is not None]
            rss_vals = [r["peak_rss_mib"] for r in subset]
            cell_out[arm] = {
                "n": len(subset),
                "tps_mean": round(statistics.mean(tps_vals), 2),
                "tps_median": round(statistics.median(tps_vals), 2),
                "peak_rss_mib_mean": round(statistics.mean(rss_vals), 2),
                "peak_rss_mib_max": round(max(rss_vals), 2),
                "cpu_us_per_put_mean": mean_of("cpu_us_per_put", 3),
                "p50_us_mean": mean_of("p50_us", 2),
                "p99_us_mean": mean_of("p99_us", 2),
                "p999_us_mean": round(statistics.mean(p999_vals), 2) if p999_vals else None,
                "p999_us_median": round(statistics.median(p999_vals), 2) if p999_vals else None,
                "p999_us_max": round(max(p999_vals), 2) if p999_vals else None,
                "nvme_process_mib_per_s_mean": mean_of("nvme_process_mib_per_s", 2),
                "bytes_per_op_mean": mean_of("bytes_per_op", 1),
                "wal_header_flags_mean": mean_of("wal_header_flags", 1),
                "wal_data_frames_mean": mean_of("wal_data_frames", 1),
                "wal_frontier_frames_mean": mean_of("wal_frontier_frames", 1),
                "wal_packed_data_frames_mean": mean_of("wal_packed_data_frames", 1),
                "wal_packed_tickets_mean": mean_of("wal_packed_tickets", 1),
                "tickets_per_packed_page_mean": mean_of("tickets_per_packed_page", 3),
                "tickets_per_data_page_mean": mean_of("tickets_per_data_page", 3),
            }
        if "arm_a" in cell_out and "arm_b" in cell_out and cell_out["arm_a"]["tps_mean"] > 0:
            cell_out["b_vs_a_tps_pct"] = round(
                ((cell_out["arm_b"]["tps_mean"] / cell_out["arm_a"]["tps_mean"]) - 1.0) * 100.0, 2
            )
        if "arm_a" in cell_out and "arm_c" in cell_out and cell_out["arm_a"]["tps_mean"] > 0:
            cell_out["c_vs_a_tps_pct"] = round(
                ((cell_out["arm_c"]["tps_mean"] / cell_out["arm_a"]["tps_mean"]) - 1.0) * 100.0, 2
            )
            if (
                cell_out["arm_a"]["bytes_per_op_mean"]
                and cell_out["arm_c"]["bytes_per_op_mean"]
            ):
                cell_out["c_vs_a_bytes_per_op_pct"] = round(
                    (
                        (
                            cell_out["arm_c"]["bytes_per_op_mean"]
                            / cell_out["arm_a"]["bytes_per_op_mean"]
                        )
                        - 1.0
                    )
                    * 100.0,
                    2,
                )
        if "arm_b" in cell_out and "arm_c" in cell_out and cell_out["arm_b"]["tps_mean"] > 0:
            cell_out["c_vs_b_tps_pct"] = round(
                ((cell_out["arm_c"]["tps_mean"] / cell_out["arm_b"]["tps_mean"]) - 1.0) * 100.0, 2
            )
        if cell_out:
            summary["formal_aggregates"][cell] = cell_out

    for r in rows:
        if r["suite"] == "diagnostic":
            summary["diagnostic_runs"].append(r)

    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def run_suite() -> None:
    suite_start = time.monotonic()
    mount_src, nvme_dev = detect_single_nvme()
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    # Clone or fetch pinned SHA.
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

    formal_target = WORK_DIR / "target-formal"
    diag_target = WORK_DIR / "target-diag"
    formal_env = {**cargo_env, "CARGO_TARGET_DIR": str(formal_target)}
    diag_env = {**cargo_env, "CARGO_TARGET_DIR": str(diag_target)}

    formal_bin, formal_sha, formal_build_s = ensure_binary(
        "formal-no-default-features", sha, ["--no-default-features"], formal_target, formal_env
    )
    diag_bin, diag_sha, diag_build_s = ensure_binary(
        "diag-bench", sha, ["--features", "bench"], diag_target, diag_env
    )

    builds = {
        "sha": sha,
        "formal_bin": str(formal_bin),
        "formal_bin_sha256": formal_sha,
        "formal_build_s": formal_build_s,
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
    diagnostics_skipped_for_budget = False
    error_msg: str | None = None

    try:
        for entry in plan:
            run_id = entry["run_id"]
            arm = entry["arm"]
            is_diag = bool(entry["diagnostic"])
            if is_diag and (time.monotonic() - suite_start) > DIAG_BUDGET_CUTOFF_S:
                diagnostics_skipped_for_budget = True
                print(f"Skipping diagnostic {run_id}: budget cutoff reached", flush=True)
                continue

            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            bin_path = diag_bin if is_diag else formal_bin
            expected_bin_sha = diag_sha if is_diag else formal_sha
            live_sha = sha256_file(bin_path)
            if live_sha != expected_bin_sha:
                raise RuntimeError(
                    f"{run_id}: binary SHA mismatch: {live_sha} != {expected_bin_sha}"
                )

            env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
            env.update(ARM_ENVS[arm])

            cmd = [
                "taskset",
                "-c",
                "0-15",
                str(bin_path),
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

            wal_stats = inspect_v8_wal_dir(db_dir) if db_dir.exists() else {}
            payload = extract_json_stdout(stdout_txt)
            (run_dir / "result.json").write_text(json.dumps(payload, indent=2) + "\n")

            meta = {
                "run_id": run_id,
                "sha": sha,
                "arm": arm,
                "cell": entry["cell"],
                "diagnostic": is_diag,
                "binary_sha256": live_sha,
                "exit_code": rc,
                "wall_s": wall_s,
                "peak_rss_kib": peak_rss_kib,
                "disk_delta": delta,
                "wal_stats": wal_stats,
                "toykv_env": {k: v for k, v in sorted(env.items()) if k.startswith("TOYKV_")},
                "command": cmd,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            row = summarize_metrics(entry, payload, delta, wall_s, peak_rss_kib, wal_stats)
            rows.append(row)
            print(
                f"[{runs_started}/{len(plan)}] {run_id}: tps={row['tps']:.1f} bpo={row['bytes_per_op']} tpp={row['tickets_per_packed_page']} tpd={row['tickets_per_data_page']} flags={row['wal_header_flags']} packed={row['wal_packed_data_frames']} rss={row['peak_rss_mib']:.1f}MiB cpu={row['cpu_us_per_put']} wall={wall_s}s",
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
        write_outputs(
            RESULTS_DIR,
            plan,
            rows,
            sha,
            failed=failed,
            diagnostics_skipped_for_budget=diagnostics_skipped_for_budget,
        )
        (RESULTS_DIR / "remote-exit.json").write_text(
            json.dumps(
                {
                    "failed": failed,
                    "runs_started": runs_started,
                    "diagnostics_skipped_for_budget": diagnostics_skipped_for_budget,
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
    diag_skipped = bool(remote_exit.get("diagnostics_skipped_for_budget", False))
    expected_entries = [e for e in plan if not (diag_skipped and e["diagnostic"])]
    if remote_exit.get("runs_started") != len(expected_entries):
        raise RuntimeError(
            f"runs_started mismatch: {remote_exit.get('runs_started')} != {len(expected_entries)}"
        )

    rows = []
    for entry in expected_entries:
        run_id = entry["run_id"]
        run_dir = results_dir / "runs" / run_id
        meta = json.loads((run_dir / "run-metadata.json").read_text())
        payload = json.loads((run_dir / "result.json").read_text())
        expected_sha = (
            builds.get("diag_bin_sha256")
            if entry["diagnostic"]
            else builds.get("formal_bin_sha256")
        )
        if meta.get("run_id") != run_id:
            raise RuntimeError(f"{run_id}: meta run_id mismatch")
        if meta.get("sha") != PINNED_SHA:
            raise RuntimeError(f"{run_id}: meta sha mismatch")
        if meta.get("arm") != entry["arm"]:
            raise RuntimeError(f"{run_id}: meta arm mismatch")
        if meta.get("exit_code") != 0:
            raise RuntimeError(f"{run_id}: non-zero exit_code")
        if meta.get("binary_sha256") != expected_sha:
            raise RuntimeError(f"{run_id}: binary_sha256 mismatch")
        te = meta.get("toykv_env") or {}
        if te != ARM_ENVS[entry["arm"]]:
            raise RuntimeError(f"{run_id}: toykv_env mismatch: {te} != {ARM_ENVS[entry['arm']]}")
        if int(payload["result"]["ops"]) != int(entry["num"]):
            raise RuntimeError(
                f"{run_id}: ops mismatch {payload['result']['ops']} != {entry['num']}"
            )
        rows.append(
            summarize_metrics(
                entry,
                payload,
                meta["disk_delta"],
                float(meta["wall_s"]),
                int(meta["peak_rss_kib"]),
                meta.get("wal_stats") or {},
            )
        )

    write_outputs(
        out_dir,
        plan,
        rows,
        PINNED_SHA,
        failed=False,
        diagnostics_skipped_for_budget=diag_skipped,
    )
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
