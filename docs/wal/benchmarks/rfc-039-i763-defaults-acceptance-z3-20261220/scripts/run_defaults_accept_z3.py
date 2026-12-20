#!/usr/bin/env python3
"""Run 58-run final production-default acceptance suite on Z3 1 SSD (RFC 039 / #763 / PR #800)."""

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

PINNED_SHA = "8b22ab3b993397112081c643d00f09ca3011c486"
REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"
MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "defaults-accept-z3"
REPO_DIR = WORK_DIR / "toy-kv-engine"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

BASE_NATIVE_ENV = {
    "TOYKV_WAL_V8_DURABILITY_MODE": "native_async",
    "TOYKV_WAL_V8_BATCH_ADMISSION_MAX": "1",
    "TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER": "0",
    "TOYKV_WAL_V8_EXTENT_WINDOW_KIB": "1024",
    "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "16",
    "TOYKV_WAL_V8_EXTENT_LOOKAHEAD": "1",
}

ARM_ENVS = {
    "arm_a": {
        **BASE_NATIVE_ENV,
        "TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS": "8",
        "TOYKV_WAL_V8_DURABILITY_READY_DATA_DRAIN_CAP": "off",
    },
    "arm_b": {
        **BASE_NATIVE_ENV,
    },
    "arm_zero_env": {},
}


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


def build_plan() -> list[dict]:
    plan: list[dict] = []
    idx = 1

    cells = [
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
            "reps": 3,
            "direct_tokio": None,
        },
        {
            "cell": "c16_point",
            "bench": "wal_async_point",
            "threads": 16,
            "window": 128,
            "num": 64000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 1,
            "reps": 3,
            "direct_tokio": None,
        },
        {
            "cell": "c128_point",
            "bench": "wal_async_point",
            "threads": 128,
            "window": 128,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
            "reps": 3,
            "direct_tokio": None,
        },
        {
            "cell": "c256_point",
            "bench": "wal_async_point",
            "threads": 256,
            "window": 256,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
            "reps": 3,
            "direct_tokio": None,
        },
        {
            "cell": "c512_point",
            "bench": "wal_async_point",
            "threads": 512,
            "window": 512,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
            "reps": 3,
            "direct_tokio": None,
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
            "reps": 3,
            "direct_tokio": None,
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
            "reps": 3,
            "direct_tokio": None,
        },
        {
            "cell": "sustained_rot",
            "bench": "wal_async_point",
            "threads": 256,
            "window": 256,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 8388608,
            "memtable_limit": 2,
            "sample_every": 10,
            "reps": 4,
            "direct_tokio": None,
        },
        {
            "cell": "blocking_pool",
            "bench": "wal_async_point",
            "threads": 128,
            "window": 128,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
            "reps": 3,
            "direct_tokio": "0",
        },
    ]

    for c in cells:
        for rep_idx in range(1, c["reps"] + 1):
            order = ["arm_a", "arm_b"] if rep_idx % 2 == 1 else ["arm_b", "arm_a"]
            for arm in order:
                plan.append({
                    "run_id": f"{idx:03d}-{c['cell']}-r{rep_idx}-{arm}",
                    "suite": "ab",
                    "cell": c["cell"],
                    "bench": c["bench"],
                    "threads": c["threads"],
                    "window": c["window"],
                    "num": c["num"],
                    "batch_size": c["batch_size"],
                    "mixed_batch_threads": c["mixed_batch_threads"],
                    "target_sst_size": c["target_sst_size"],
                    "memtable_limit": c["memtable_limit"],
                    "sample_every": c["sample_every"],
                    "direct_tokio": c["direct_tokio"],
                    "rep": rep_idx,
                    "arm": arm,
                })
                idx += 1

    # Pure zero-TOYKV_* production defaults sanity verification (Caller default path).
    for rep_idx in range(1, 3):
        plan.append({
            "run_id": f"{idx:03d}-zero_env_prod-r{rep_idx}-arm_zero_env",
            "suite": "zero_env",
            "cell": "zero_env_prod",
            "bench": "wal_async_point",
            "threads": 128,
            "window": 128,
            "num": 128000,
            "batch_size": None,
            "mixed_batch_threads": None,
            "target_sst_size": 536870912,
            "memtable_limit": 4,
            "sample_every": 10,
            "direct_tokio": None,
            "rep": rep_idx,
            "arm": "arm_zero_env",
        })
        idx += 1

    return plan


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise RuntimeError(f"No JSON object found in stdout:\n{text[:1000]}")
    return json.loads(text[start : end + 1])


def summarize_metrics(entry: dict, payload: dict, disk_delta: dict[str, int], wall_s: float) -> dict:
    res = payload["result"]
    lat = payload.get("latency") or res.get("latency_us") or {}
    ops = int(res["ops"])
    elapsed_ms = float(res.get("measure_elapsed_ms") or res.get("elapsed_ms") or 0.0)
    tps = float(res["ops_per_sec"])
    tps_elapsed = ops / (elapsed_ms / 1000.0) if elapsed_ms > 0 else 0.0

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

    return {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "cell": entry["cell"],
        "bench": entry["bench"],
        "threads": entry["threads"],
        "window": entry["window"],
        "rep": entry["rep"],
        "arm": entry["arm"],
        "ops": ops,
        "tps": round(tps, 2),
        "tps_elapsed": round(tps_elapsed, 2),
        "measure_elapsed_ms": round(elapsed_ms, 2),
        "wall_s": round(wall_s, 3),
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
    }


def write_outputs(out_dir: Path, plan: list[dict], rows: list[dict], sha: str, failed: bool) -> None:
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
        "ab_aggregates": {},
        "zero_env_aggregates": {},
    }

    ab_cells = sorted({r["cell"] for r in rows if r["suite"] == "ab"})
    for cell in ab_cells:
        cell_out: dict = {}
        for arm in ("arm_a", "arm_b"):
            subset = [r for r in rows if r["suite"] == "ab" and r["cell"] == cell and r["arm"] == arm]
            if not subset:
                continue
            tps_vals = [r["tps"] for r in subset]
            p50_vals = [r["p50_us"] for r in subset if r["p50_us"] is not None]
            p99_vals = [r["p99_us"] for r in subset if r["p99_us"] is not None]
            p999_vals = [r["p999_us"] for r in subset if r["p999_us"] is not None]
            cpu_vals = [r["cpu_us_per_put"] for r in subset if r["cpu_us_per_put"] is not None]
            mib_vals = [r["nvme_process_mib_per_s"] for r in subset if r["nvme_process_mib_per_s"] is not None]
            cell_out[arm] = {
                "n": len(subset),
                "tps_mean": round(statistics.mean(tps_vals), 2),
                "tps_median": round(statistics.median(tps_vals), 2),
                "cpu_us_per_put_mean": round(statistics.mean(cpu_vals), 3) if cpu_vals else None,
                "p50_us_mean": round(statistics.mean(p50_vals), 2) if p50_vals else None,
                "p99_us_mean": round(statistics.mean(p99_vals), 2) if p99_vals else None,
                "p999_us_mean": round(statistics.mean(p999_vals), 2) if p999_vals else None,
                "p999_us_median": round(statistics.median(p999_vals), 2) if p999_vals else None,
                "p999_us_max": round(max(p999_vals), 2) if p999_vals else None,
                "nvme_process_mib_per_s_mean": round(statistics.mean(mib_vals), 2) if mib_vals else None,
            }
        a_by_rep = {r["rep"]: r["tps"] for r in rows if r["suite"] == "ab" and r["cell"] == cell and r["arm"] == "arm_a"}
        b_by_rep = {r["rep"]: r["tps"] for r in rows if r["suite"] == "ab" and r["cell"] == cell and r["arm"] == "arm_b"}
        paired = sorted(set(a_by_rep) & set(b_by_rep))
        if paired:
            wins = sum(1 for rep in paired if b_by_rep[rep] > a_by_rep[rep])
            a_mean = cell_out["arm_a"]["tps_mean"]
            b_mean = cell_out["arm_b"]["tps_mean"]
            cell_out["b_vs_a_pct"] = round(((b_mean / a_mean) - 1.0) * 100.0, 2) if a_mean > 0 else None
            cell_out["b_paired_wins"] = f"{wins}/{len(paired)}"
        summary["ab_aggregates"][cell] = cell_out

    ze_rows = [r for r in rows if r["suite"] == "zero_env"]
    if ze_rows:
        summary["zero_env_aggregates"] = {
            "n": len(ze_rows),
            "tps_mean": round(statistics.mean(r["tps"] for r in ze_rows), 2),
            "p99_us_mean": round(statistics.mean(r["p99_us"] for r in ze_rows if r["p99_us"] is not None), 2),
            "p999_us_mean": round(statistics.mean(r["p999_us"] for r in ze_rows if r["p999_us"] is not None), 2),
        }

    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def run_suite() -> None:
    if RESULTS_DIR.exists():
        raise RuntimeError(f"RESULTS_DIR already exists: {RESULTS_DIR}; move or delete it first")
    RESULTS_DIR.mkdir(parents=True, exist_ok=False)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    mount_src, nvme_dev = detect_single_nvme()
    if not REPO_DIR.exists():
        run_cmd(["git", "clone", "--no-checkout", REPO_URL, str(REPO_DIR)])
    run_cmd(["git", "fetch", "origin", PINNED_SHA], cwd=REPO_DIR)
    run_cmd(["git", "checkout", "--detach", PINNED_SHA], cwd=REPO_DIR)
    dirty = run_cmd(["git", "status", "--porcelain"], cwd=REPO_DIR, capture=True).stdout.strip()
    if dirty:
        raise RuntimeError(f"REPO_DIR is dirty:\n{dirty}")
    sha = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR, capture=True).stdout.strip()
    if sha != PINNED_SHA:
        raise RuntimeError(f"HEAD mismatch: expected {PINNED_SHA}, got {sha}")

    target_dir = WORK_DIR / "target-formal"
    cargo_env = {**os.environ, "CARGO_TARGET_DIR": str(target_dir)}
    formal_bin, formal_sha, formal_build_s = ensure_binary(
        "formal", sha, ["--no-default-features"], target_dir, cargo_env
    )

    builds = {
        "sha": sha,
        "formal_bin": str(formal_bin),
        "formal_bin_sha256": formal_sha,
        "formal_build_s": formal_build_s,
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
            run_dir.mkdir(parents=True, exist_ok=False)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            # Re-hash binary before every run for strict runtime provenance verification.
            live_sha = sha256_file(formal_bin)
            if live_sha != formal_sha:
                raise RuntimeError(
                    f"{run_id}: binary SHA mismatch before execution: {live_sha} != {formal_sha}"
                )

            env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
            env.update(ARM_ENVS[arm])
            if arm != "arm_zero_env":
                env["TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS"] = str(entry["window"])
            if entry["direct_tokio"] is not None:
                env["TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT"] = str(entry["direct_tokio"])

            cmd = [
                "taskset", "-c", "0-15",
                str(formal_bin),
                "--bench", entry["bench"],
                "--path", str(db_dir),
                "--pitr-format", "v8",
                "--wal",
                "--pitr",
                "--wal-io-mode", "parallel",
                "--value-size", "1024",
                "--compaction", "none",
                "--target-sst-size", str(entry["target_sst_size"]),
                "--memtable-limit", str(entry["memtable_limit"]),
                "--threads", str(entry["threads"]),
                "--tokio-threads", "8",
                "--num", str(entry["num"]),
                "--latency-sample-every", str(entry["sample_every"]),
                "--output", "json",
            ]
            if entry["batch_size"] is not None:
                cmd.extend(["--wal-batch-size", str(entry["batch_size"])])
            if entry["mixed_batch_threads"] is not None:
                cmd.extend(["--mixed-batch-threads", str(entry["mixed_batch_threads"])])

            verify_device_idle(nvme_dev)
            disk_before = read_diskstats(nvme_dev)
            runs_started += 1
            t0 = time.monotonic()
            proc = run_cmd(cmd, env=env, capture=True, check=False)
            wall_s = round(time.monotonic() - t0, 4)
            disk_after = read_diskstats(nvme_dev)
            delta = diff_diskstats(disk_before, disk_after)

            (run_dir / "stdout.log").write_text(proc.stdout)
            (run_dir / "stderr.log").write_text(proc.stderr)
            if proc.returncode != 0:
                raise RuntimeError(
                    f"Run {run_id} failed with exit code {proc.returncode}: {proc.stderr[-500:]}"
                )

            payload = extract_json_stdout(proc.stdout)
            (run_dir / "result.json").write_text(json.dumps(payload, indent=2) + "\n")

            meta = {
                "run_id": run_id,
                "sha": sha,
                "arm": arm,
                "cell": entry["cell"],
                "binary_sha256": live_sha,
                "exit_code": proc.returncode,
                "wall_s": wall_s,
                "disk_delta": delta,
                "toykv_env": {k: v for k, v in sorted(env.items()) if k.startswith("TOYKV_")},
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
    except BaseException as exc:
        failed = True
        error_msg = str(exc) or type(exc).__name__
        print(f"ERROR: {error_msg}", file=sys.stderr, flush=True)
        if not isinstance(exc, Exception):
            raise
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
        if meta.get("run_id") != run_id:
            raise RuntimeError(f"{run_id}: meta run_id mismatch")
        if meta.get("sha") != PINNED_SHA:
            raise RuntimeError(f"{run_id}: meta sha mismatch")
        if meta.get("arm") != entry["arm"]:
            raise RuntimeError(f"{run_id}: meta arm mismatch")
        if meta.get("exit_code") != 0:
            raise RuntimeError(f"{run_id}: non-zero exit_code")
        if meta.get("binary_sha256") != builds.get("formal_bin_sha256"):
            raise RuntimeError(f"{run_id}: binary_sha256 mismatch")
        if entry["arm"] == "arm_zero_env" and meta.get("toykv_env"):
            raise RuntimeError(f"{run_id}: arm_zero_env must have zero TOYKV_* env vars")
        if entry["arm"] == "arm_b":
            te = meta.get("toykv_env") or {}
            if "TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS" in te or "TOYKV_WAL_V8_DURABILITY_READY_DATA_DRAIN_CAP" in te:
                raise RuntimeError(f"{run_id}: arm_b must leave writev and drain_cap unset")
        if int(payload["result"]["ops"]) != int(entry["num"]):
            raise RuntimeError(
                f"{run_id}: ops mismatch {payload['result']['ops']} != {entry['num']}"
            )
        rows.append(summarize_metrics(entry, payload, meta["disk_delta"], float(meta["wall_s"])))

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
