#!/usr/bin/env python3
"""Run 88-run 2x2 (writev 8/16 x drain_cap unset/0) + guardrail/rotation experiment on Z3 1 SSD."""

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

PINNED_SHA = "4ee0d7bdf80d5b428a3874c8e763e2dcc2314b11"
REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"
MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "combo-z3-v3"
REPO_DIR = WORK_DIR / "toy-kv-engine"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

ARMS = {
    "arm_a": {"writev": "8", "drain_cap": None},
    "arm_b": {"writev": "16", "drain_cap": None},
    "arm_c": {"writev": "8", "drain_cap": "0"},
    "arm_d": {"writev": "16", "drain_cap": "0"},
}

LATIN_4 = [
    ["arm_a", "arm_b", "arm_c", "arm_d"],
    ["arm_b", "arm_c", "arm_d", "arm_a"],
    ["arm_c", "arm_d", "arm_a", "arm_b"],
    ["arm_d", "arm_a", "arm_b", "arm_c"],
]

ROT_3 = [
    ["arm_a", "arm_c", "arm_d"],
    ["arm_c", "arm_d", "arm_a"],
    ["arm_d", "arm_a", "arm_c"],
]

COMMON_ENV = {
    "TOYKV_WAL_V8_DURABILITY_MODE": "native_async",
    "TOYKV_WAL_V8_BATCH_ADMISSION_MAX": "1",
    "TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER": "0",
    "TOYKV_WAL_V8_EXTENT_WINDOW_KIB": "1024",
    "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "16",
    "TOYKV_WAL_V8_EXTENT_LOOKAHEAD": "1",
}

DIAG_ENV = {
    "TOYKV_BENCH_V8_WORKER_CRITICAL_PATH": "1",
    "TOYKV_BENCH_V8_WORKER_DURABILITY_WINDOW": "1",
    "TOYKV_BENCH_V8_WORKER_MAX_INFLIGHT_FSYNCS": "1",
}


def run_cmd(cmd: list[str], *, cwd: Path | None = None, env: dict[str, str] | None = None, capture: bool = False, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        env=env,
        text=True,
        capture_output=capture,
        check=check,
    )


def detect_single_nvme() -> tuple[str, str]:
    mount_src = run_cmd(["findmnt", "-n", "-o", "SOURCE", str(MOUNT_POINT)], capture=True).stdout.strip()
    base = Path(mount_src).name
    if not re.match(r"^nvme\d+n\d+$", base):
        raise RuntimeError(f"Expected single NVMe device mounted at {MOUNT_POINT}, got {mount_src}")
    return mount_src, base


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
            }
    raise RuntimeError(f"Device {dev} not found in /proc/diskstats")


def verify_device_idle(dev: str, timeout_s: int = 120) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        before = read_diskstats(dev)
        time.sleep(2)
        after = read_diskstats(dev)
        if after["sectors_written"] == before["sectors_written"] and after["io_ms"] == before["io_ms"]:
            return
    raise RuntimeError(f"{dev} still has background write activity after {timeout_s}s")


def disk_delta(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    return {k: after[k] - before[k] for k in before}


def build_plan() -> list[dict]:
    plan = []
    idx = 1

    # Suite 1: 2x2 Formal Release Matrix (48 runs)
    for rep_idx, order in enumerate(LATIN_4, start=1):
        for c in (128, 256, 512):
            for arm in order:
                plan.append({
                    "run_id": f"{idx:03d}-matrix-c{c}-r{rep_idx}-{arm}",
                    "suite": "matrix",
                    "cell": f"c{c}",
                    "bench": "wal_async_point",
                    "threads": c,
                    "window": c,
                    "num": 128000,
                    "batch_size": None,
                    "mixed_batch_threads": None,
                    "target_sst_size": 536870912,
                    "memtable_limit": 4,
                    "sample_every": 10,
                    "rep": rep_idx,
                    "arm": arm,
                    "writev": ARMS[arm]["writev"],
                    "drain_cap": ARMS[arm]["drain_cap"],
                    "diagnostic": False,
                })
                idx += 1

    # Suite 2: Guardrail & Rotation Formal Release Matrix (36 runs)
    guardrails = [
        {
            "cell": "c1_point",
            "bench": "wal_async_point",
            "threads": 1,
            "window": 128,
            "num": 32000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 1,
        },
        {
            "cell": "batch64",
            "bench": "wal_batch_concurrent",
            "threads": 16,
            "window": 128,
            "num": 640000,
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
            "window": 128,
            "num": 128000,
            "batch_size": 16,
            "mixed_batch_threads": 2,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
        },
        {
            "cell": "rotation_c256",
            "bench": "wal_async_point",
            "threads": 256,
            "window": 256,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 67108864,
            "memtable_limit": 2,
            "sample_every": 10,
        },
    ]
    for rep_idx, order in enumerate(ROT_3, start=1):
        for g in guardrails:
            for arm in order:
                plan.append({
                    "run_id": f"{idx:03d}-guard-{g['cell']}-r{rep_idx}-{arm}",
                    "suite": "guardrail",
                    "rep": rep_idx,
                    "arm": arm,
                    "writev": ARMS[arm]["writev"],
                    "drain_cap": ARMS[arm]["drain_cap"],
                    "diagnostic": False,
                    **g,
                })
                idx += 1

    # Suite 3: Diagnostic C512 (4 runs)
    for arm in ("arm_a", "arm_b", "arm_c", "arm_d"):
        plan.append({
            "run_id": f"{idx:03d}-diag-c512-r1-{arm}",
            "suite": "diagnostic",
            "cell": "c512",
            "bench": "wal_async_point",
            "threads": 512,
            "window": 512,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
            "rep": 1,
            "arm": arm,
            "writev": ARMS[arm]["writev"],
            "drain_cap": ARMS[arm]["drain_cap"],
            "diagnostic": True,
        })
        idx += 1

    return plan


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise RuntimeError(f"No JSON object found in stdout:\n{text[:1000]}")
    return json.loads(text[start : end + 1])


def summarize_metrics(entry: dict, payload: dict, delta: dict[str, int], wall_s: float) -> dict:
    res = payload["result"]
    elapsed_ms = float(res.get("measure_elapsed_ms") or res.get("elapsed_ms") or 0.0)
    ops = int(res["ops"])
    tps = float(res["ops_per_sec"])
    lat = payload.get("latency") or res.get("latency_us") or {}

    def lat_us(ms_key: str, us_key: str) -> float | None:
        if isinstance(lat.get(ms_key), (int, float)):
            return round(float(lat[ms_key]) * 1000.0, 2)
        if isinstance(lat.get(us_key), (int, float)):
            return round(float(lat[us_key]), 2)
        return None

    written_mib = delta["sectors_written"] * 512 / (1024 * 1024)
    cpu_user = res.get("process_cpu_user_ms")
    cpu_sys = res.get("process_cpu_system_ms")
    cpu_us = (
        round((float(cpu_user) + float(cpu_sys)) * 1000.0 / ops, 3)
        if isinstance(cpu_user, (int, float)) and isinstance(cpu_sys, (int, float)) and ops > 0
        else None
    )

    row: dict = {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "cell": entry["cell"],
        "rep": entry["rep"],
        "arm": entry["arm"],
        "writev": entry["writev"],
        "drain_cap": entry["drain_cap"] if entry["drain_cap"] is not None else "unset",
        "ops": ops,
        "tps": round(tps, 2),
        "elapsed_ms": round(elapsed_ms, 3),
        "wall_s": round(wall_s, 3),
        "cpu_us_per_put": cpu_us,
        "p50_us": lat_us("p50_ms", "p50"),
        "p99_us": lat_us("p99_ms", "p99"),
        "p999_us": lat_us("p999_ms", "p999"),
        "max_us": lat_us("max_ms", "max"),
        "nvme_writes_completed": delta["writes_completed"],
        "nvme_written_mib": round(written_mib, 3),
        "nvme_process_mib_per_s": round(written_mib / wall_s, 3) if wall_s > 0 else None,
        "sync_count": None,
        "kv_per_group": None,
        "data_sqes": None,
        "writev_sqes": None,
        "writev_buffers_coalesced": None,
        "drain_cap_hits": None,
        "drain_cap_groups_drained": None,
        "drain_cap_groups_deferred": None,
        "prev_t7_to_t3_us": None,
        "t3_to_t4_us": None,
        "t4_to_t5_us": None,
        "t5_to_t6_us": None,
        "t6_to_t7_us": None,
        "fsync_enqueue_to_submit_us": None,
        "frontier_enqueue_to_submit_us": None,
    }

    p = res.get("wal_pipeline") or {}
    if p:
        sync_count = p.get("sync_count")
        row["sync_count"] = sync_count
        if isinstance(sync_count, int) and sync_count > 0:
            row["kv_per_group"] = round(ops / sync_count, 4)
        io_end = p.get("wal_io_end") or {}
        row["data_sqes"] = io_end.get("worker_data_sqes_submitted")
        row["writev_sqes"] = io_end.get("worker_data_writev_sqe_count")
        row["writev_buffers_coalesced"] = io_end.get("worker_data_writev_buffers_coalesced")
        row["drain_cap_hits"] = io_end.get("worker_durability_ready_drain_cap_hits")
        row["drain_cap_groups_drained"] = io_end.get("worker_durability_ready_data_groups_drained")
        row["drain_cap_groups_deferred"] = io_end.get("worker_durability_ready_data_groups_deferred")
        ct = p.get("durability_cycle_trace") or {}
        cycles = ct.get("cycle_count") or sync_count
        for k in ("prev_t7_to_t3", "t3_to_t4", "t4_to_t5", "t5_to_t6", "t6_to_t7"):
            v = ct.get(k)
            if isinstance(v, dict) and v.get("mean_ns") is not None:
                row[f"{k}_us"] = round(v["mean_ns"] / 1000.0, 3)
        wcp = p.get("worker_critical_path") or {}
        if isinstance(cycles, int) and cycles > 0:
            for k in ("fsync_enqueue_to_submit", "frontier_enqueue_to_submit"):
                v = wcp.get(k)
                if isinstance(v, dict) and v.get("total_ns") is not None:
                    row[f"{k}_us"] = round(v["total_ns"] / 1000.0 / cycles, 3)
    return row


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def ensure_binary(label: str, sha: str, feature_args: list[str], target_dir: Path, cargo_env: dict[str, str]) -> tuple[Path, str, float]:
    bin_path = BIN_DIR / f"write-perf-{sha}-{label}"
    sidecar = Path(f"{bin_path}.sha256")
    if bin_path.is_file() and sidecar.is_file():
        expected = sidecar.read_text().strip().split()[0]
        actual = sha256_file(bin_path)
        if actual == expected:
            return bin_path, actual, 0.0
    print(f"Building write-perf-{label} at {sha[:8]}...", flush=True)
    t0 = time.time()
    run_cmd(["cargo", "build", "--locked", "--release", *feature_args, "--bin", "write-perf"], cwd=REPO_DIR, env=cargo_env)
    shutil.copy2(target_dir / "release" / "write-perf", bin_path)
    build_s = round(time.time() - t0, 2)
    digest = sha256_file(bin_path)
    sidecar.write_text(f"{digest}  {bin_path.name}\n")
    return bin_path, digest, build_s


def write_outputs(out_dir: Path, plan: list[dict], rows: list[dict], sha: str, failed: bool) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    if rows:
        with (out_dir / "runs.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)

    summary: dict = {
        "complete": (not failed and len(rows) == len(plan)),
        "planned_runs": len(plan),
        "completed_runs": len(rows),
        "sha": sha,
        "matrix_aggregates": {},
        "guardrail_aggregates": {},
        "diagnostic_aggregates": {},
    }

    for suite_name, target_key in (
        ("matrix", "matrix_aggregates"),
        ("guardrail", "guardrail_aggregates"),
        ("diagnostic", "diagnostic_aggregates"),
    ):
        cells = list(dict.fromkeys(e["cell"] for e in plan if e["suite"] == suite_name))
        for cell in cells:
            base_rows = sorted(
                [r for r in rows if r["suite"] == suite_name and r["cell"] == cell and r["arm"] == "arm_a"],
                key=lambda r: r["rep"],
            )
            base_tps = statistics.mean(r["tps"] for r in base_rows) if base_rows else None
            for arm in ("arm_a", "arm_b", "arm_c", "arm_d"):
                subset = sorted(
                    [r for r in rows if r["suite"] == suite_name and r["cell"] == cell and r["arm"] == arm],
                    key=lambda r: r["rep"],
                )
                if not subset:
                    continue
                tps_mean = statistics.mean(r["tps"] for r in subset)
                agg: dict = {
                    "n": len(subset),
                    "writev": ARMS[arm]["writev"],
                    "drain_cap": ARMS[arm]["drain_cap"] if ARMS[arm]["drain_cap"] is not None else "unset",
                    "tps_mean": round(tps_mean, 1),
                    "tps_median": round(statistics.median(r["tps"] for r in subset), 1),
                    "delta_vs_arm_a_pct": round((tps_mean - base_tps) / base_tps * 100.0, 2) if base_tps else None,
                    "wins_vs_arm_a": sum(1 for a, b in zip(base_rows, subset) if b["tps"] > a["tps"]) if (arm != "arm_a" and len(base_rows) == len(subset)) else None,
                    "cpu_us_per_put_mean": round(statistics.mean(r["cpu_us_per_put"] for r in subset if r["cpu_us_per_put"] is not None), 2) if any(r["cpu_us_per_put"] is not None for r in subset) else None,
                    "p50_mean_us": round(statistics.mean(r["p50_us"] for r in subset if r["p50_us"] is not None), 1) if any(r["p50_us"] is not None for r in subset) else None,
                    "p99_mean_us": round(statistics.mean(r["p99_us"] for r in subset if r["p99_us"] is not None), 1) if any(r["p99_us"] is not None for r in subset) else None,
                    "p999_mean_us": round(statistics.mean(r["p999_us"] for r in subset if r["p999_us"] is not None), 1) if any(r["p999_us"] is not None for r in subset) else None,
                    "nvme_process_mib_per_s_mean": round(statistics.mean(r["nvme_process_mib_per_s"] for r in subset if r["nvme_process_mib_per_s"] is not None), 1) if any(r["nvme_process_mib_per_s"] is not None for r in subset) else None,
                }
                if suite_name == "diagnostic":
                    for field in (
                        "kv_per_group",
                        "data_sqes",
                        "writev_sqes",
                        "writev_buffers_coalesced",
                        "drain_cap_hits",
                        "drain_cap_groups_drained",
                        "drain_cap_groups_deferred",
                        "prev_t7_to_t3_us",
                        "t3_to_t4_us",
                        "t4_to_t5_us",
                        "t5_to_t6_us",
                        "t6_to_t7_us",
                        "fsync_enqueue_to_submit_us",
                        "frontier_enqueue_to_submit_us",
                    ):
                        vals = [r[field] for r in subset if r[field] is not None]
                        agg[field] = round(statistics.mean(vals), 3) if vals else None
                summary[target_key][f"{cell}_{arm}"] = agg

    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def main() -> None:
    if RESULTS_DIR.exists() and any(RESULTS_DIR.iterdir()):
        raise RuntimeError(f"RESULTS_DIR must be empty/fresh: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    mount_src, dev = detect_single_nvme()
    verify_device_idle(dev)

    if not (REPO_DIR / ".git").exists():
        run_cmd(["git", "clone", "--no-tags", REPO_URL, str(REPO_DIR)])
    run_cmd(["git", "fetch", "origin", PINNED_SHA], cwd=REPO_DIR)
    run_cmd(["git", "checkout", "--detach", PINNED_SHA], cwd=REPO_DIR)
    sha = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR, capture=True).stdout.strip()
    if sha != PINNED_SHA:
        raise RuntimeError(f"Expected commit {PINNED_SHA}, got {sha}")
    repo_status = run_cmd(["git", "status", "--porcelain"], cwd=REPO_DIR, capture=True).stdout.strip()
    if repo_status:
        raise RuntimeError(f"REPO_DIR is dirty; refusing to build SHA-keyed binary:\n{repo_status}")

    host_meta = {
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "kernel": platform.release(),
        "mount_source": mount_src,
        "nvme_device": dev,
        "cpu_count": os.cpu_count(),
        "sha": sha,
    }
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    cargo_env = os.environ.copy()
    cargo_bin = str(Path.home() / ".cargo" / "bin")
    cargo_env["PATH"] = f"{cargo_bin}:{cargo_env.get('PATH', '')}"
    target_dir = WORK_DIR / "target"
    cargo_env["CARGO_TARGET_DIR"] = str(target_dir)

    formal_bin, formal_sha256, formal_build_s = ensure_binary(
        "formal", sha, ["--no-default-features"], target_dir, cargo_env
    )
    diag_bin, diag_sha256, diag_build_s = ensure_binary(
        "diag", sha, ["--features", "bench"], target_dir, cargo_env
    )

    (RESULTS_DIR / "builds.json").write_text(
        json.dumps(
            {
                "sha": sha,
                "formal_build_s": formal_build_s,
                "diag_build_s": diag_build_s,
                "formal_bin_sha256": formal_sha256,
                "diag_bin_sha256": diag_sha256,
            },
            indent=2,
        )
        + "\n"
    )

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

    rows: list[dict] = []
    runs_started = 0
    failed = False
    error_msg: str | None = None

    try:
        for entry in plan:
            run_id = entry["run_id"]
            is_diag = bool(entry["diagnostic"])
            run_dir = RESULTS_DIR / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            binary = diag_bin if is_diag else formal_bin
            cmd = [
                "taskset", "-c", "0-15",
                str(binary),
                "--path", str(db_dir),
                "--bench", entry["bench"],
                "--threads", str(entry["threads"]),
                "--tokio-threads", "8",
                "--pitr-format", "v8",
                "--wal", "--pitr",
                "--wal-io-mode", "parallel",
                "--compaction", "none",
                "--target-sst-size", str(entry["target_sst_size"]),
                "--memtable-limit", str(entry["memtable_limit"]),
                "--value-size", "1024",
                "--num", str(entry["num"]),
                "--latency-sample-every", str(entry["sample_every"]),
                "--output", "json",
            ]
            if entry["batch_size"] is not None:
                cmd.extend(["--wal-batch-size", str(entry["batch_size"])])
            if entry["mixed_batch_threads"] is not None:
                cmd.extend(["--mixed-batch-threads", str(entry["mixed_batch_threads"])])
            if is_diag:
                cmd.append("--wal-durability-cycle-trace")

            env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
            env.update(COMMON_ENV)
            env["TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS"] = str(entry["window"])
            env["TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS"] = str(entry["writev"])
            if entry["drain_cap"] is not None:
                env["TOYKV_WAL_V8_DURABILITY_READY_DATA_DRAIN_CAP"] = str(entry["drain_cap"])
            else:
                env.pop("TOYKV_WAL_V8_DURABILITY_READY_DATA_DRAIN_CAP", None)
            if is_diag:
                env.update(DIAG_ENV)

            runs_started += 1
            before = read_diskstats(dev)
            started_at = datetime.now(timezone.utc).isoformat()
            t_start = time.time()
            proc = run_cmd(cmd, env=env, capture=True, check=False)
            wall_s = round(time.time() - t_start, 3)
            after = read_diskstats(dev)
            delta = disk_delta(before, after)

            (run_dir / "stderr.log").write_text(proc.stderr)
            if proc.returncode != 0:
                (run_dir / "stdout.log").write_text(proc.stdout)
                raise RuntimeError(f"Run {run_id} failed with exit {proc.returncode}: {proc.stderr[-500:]}")

            payload = extract_json_stdout(proc.stdout)
            (run_dir / "result.json").write_text(json.dumps(payload, indent=2) + "\n")
            meta = {
                "run_id": run_id,
                "suite": entry["suite"],
                "cell": entry["cell"],
                "arm": entry["arm"],
                "writev": entry["writev"],
                "drain_cap": entry["drain_cap"],
                "expected_ops": entry["num"],
                "rep": entry["rep"],
                "sha": sha,
                "binary_sha256": diag_sha256 if is_diag else formal_sha256,
                "exit_code": proc.returncode,
                "started_at_utc": started_at,
                "wall_s": wall_s,
                "disk_delta": delta,
                "command": cmd,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            row = summarize_metrics(entry, payload, delta, wall_s)
            rows.append(row)
            print(
                f"[{runs_started}/{len(plan)}] {run_id}: tps={row['tps']:.1f} p99={row['p99_us']} p999={row['p999_us']} cpu={row['cpu_us_per_put']} wall={wall_s}s",
                flush=True,
            )

            if db_dir.exists():
                shutil.rmtree(db_dir)
    except Exception as exc:
        failed = True
        error_msg = str(exc)
        print(f"ERROR: {error_msg}", file=sys.stderr, flush=True)
    finally:
        write_outputs(RESULTS_DIR, plan, rows, sha, failed=failed)
        (RESULTS_DIR / "remote-exit.json").write_text(
            json.dumps({"failed": failed, "runs_started": runs_started, "error": error_msg}, indent=2) + "\n"
        )

    if failed:
        sys.exit(1)
    print(f"ALL {len(plan)} RUNS COMPLETED SUCCESSFULLY", flush=True)


def recompute(results_dir: Path, out_dir: Path) -> None:
    plan = json.loads((results_dir / "plan.json").read_text())
    builds = json.loads((results_dir / "builds.json").read_text())
    remote_exit = json.loads((results_dir / "remote-exit.json").read_text())
    if builds.get("sha") != PINNED_SHA:
        raise RuntimeError(f"Expected builds.json sha={PINNED_SHA}, got {builds.get('sha')}")
    failed = bool(remote_exit.get("failed", True)) or (remote_exit.get("runs_started") != len(plan))
    rows = []
    for entry in plan:
        run_dir = results_dir / entry["run_id"]
        result_path = run_dir / "result.json"
        meta_path = run_dir / "run-metadata.json"
        if not result_path.is_file() or not meta_path.is_file():
            if failed:
                continue
            missing = [p.name for p in (result_path, meta_path) if not p.is_file()]
            raise FileNotFoundError(f"Missing output file(s) in {run_dir}: {', '.join(missing)}")
        payload = json.loads(result_path.read_text())
        meta = json.loads(meta_path.read_text())
        if meta.get("run_id") != entry["run_id"]:
            raise RuntimeError(f"run_id mismatch in {run_dir}: {meta.get('run_id')} != {entry['run_id']}")
        if meta.get("sha") != builds["sha"]:
            raise RuntimeError(f"sha mismatch in {run_dir}: {meta.get('sha')} != {builds['sha']}")
        if meta.get("arm") != entry["arm"]:
            raise RuntimeError(f"arm mismatch in {run_dir}: {meta.get('arm')} != {entry['arm']}")
        if meta.get("exit_code") != 0:
            raise RuntimeError(f"non-zero exit_code in {run_dir}: {meta.get('exit_code')}")
        ops = payload.get("result", {}).get("ops")
        if ops != entry["num"]:
            raise RuntimeError(f"unexpected ops in {run_dir}: {ops} != {entry['num']}")
        expected_bin_key = "diag_bin_sha256" if entry.get("diagnostic") else "formal_bin_sha256"
        if expected_bin_key in builds or "binary_sha256" in meta:
            if meta.get("binary_sha256") != builds.get(expected_bin_key):
                raise RuntimeError(
                    f"binary_sha256 mismatch in {run_dir}: {meta.get('binary_sha256')} != {builds.get(expected_bin_key)}"
                )
        rows.append(summarize_metrics(entry, payload, meta["disk_delta"], float(meta["wall_s"])))
    write_outputs(out_dir, plan, rows, builds["sha"], failed=failed)
    print(f"Recomputed {len(rows)}/{len(plan)} runs (failed={failed}) into {out_dir}")


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--recompute":
        recompute(Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        main()
