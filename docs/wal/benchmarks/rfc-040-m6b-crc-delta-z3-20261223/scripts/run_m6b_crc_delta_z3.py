#!/usr/bin/env python3
"""Run 48-run formal Release 4-arm CRC-delta A/B on Z3 1 SSD (--no-default-features)."""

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

OLD_SHA = "d8fd08ac6bbacf2fd612234519ac043ee179c8c4"
NEW_SHA = "8db8e6cd59bbe894edc2b4a2e2f24e7af9dbda6b"
REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"
MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "rfc040-m6b-crc-delta-z3"
REPO_DIR = WORK_DIR / "toy-kv-engine"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

ARM_SPECS = {
    "arm_a": {"sha": NEW_SHA, "bin_key": "new", "env": {}},
    "arm_b": {
        "sha": OLD_SHA,
        "bin_key": "old",
        "env": {"TOYKV_WAL_V8_DEFERRED_PLACEMENT": "1"},
    },
    "arm_c": {
        "sha": NEW_SHA,
        "bin_key": "new",
        "env": {"TOYKV_WAL_V8_DEFERRED_PLACEMENT": "1"},
    },
    "arm_d": {
        "sha": NEW_SHA,
        "bin_key": "new",
        "env": {
            "TOYKV_WAL_V8_DEFERRED_PLACEMENT": "1",
            "TOYKV_WAL_V8_PAGE_PACKING": "1",
        },
    },
}

ARM_LABELS = {
    "arm_a": "Production default (zero-env, new binary)",
    "arm_b": "Old CRC combine + Deferred Placement",
    "arm_c": "New CRC delta + Deferred Placement",
    "arm_d": "New CRC delta + Deferred Placement + 4 KiB Page Packing",
}

ROTATION_4 = [
    ["arm_a", "arm_b", "arm_c", "arm_d"],
    ["arm_b", "arm_c", "arm_d", "arm_a"],
    ["arm_c", "arm_d", "arm_a", "arm_b"],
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


def build_formal_binary(label: str, sha: str, target_dir: Path, cargo_env: dict[str, str]) -> tuple[Path, str, float]:
    bin_path = BIN_DIR / f"write-perf-{sha}-{label}"
    sidecar = Path(f"{bin_path}.sha256")
    if bin_path.is_file() and sidecar.is_file():
        expected = sidecar.read_text().strip().split()[0]
        actual = sha256_file(bin_path)
        if actual == expected:
            return bin_path, actual, 0.0
    run_cmd(["git", "fetch", "--depth", "1", "origin", sha], cwd=REPO_DIR)
    run_cmd(["git", "checkout", "--force", sha], cwd=REPO_DIR)
    checked = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR, capture=True).stdout.strip()
    if checked != sha:
        raise RuntimeError(f"HEAD mismatch: {checked} != {sha}")
    print(f"Building write-perf-{label} at {sha[:8]}...", flush=True)
    t0 = time.time()
    run_cmd(
        ["cargo", "build", "--locked", "--release", "--no-default-features", "--bin", "write-perf"],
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


def verify_device_idle(dev: str, wait_s: float = 2.0, timeout_s: float = 120.0) -> None:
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
    for rep_idx, order in enumerate(ROTATION_4, start=1):
        for c in cells:
            for arm in order:
                plan.append(
                    {
                        "run_id": f"{idx:03d}-formal-{c['cell']}-r{rep_idx}-{arm}",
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
                        "sha": ARM_SPECS[arm]["sha"],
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
    device_nvme_mib_per_s = (bytes_written / (1024 * 1024)) / wall_s if wall_s > 0 else None
    bytes_per_op = bytes_written / ops if ops > 0 else None

    def lat_us(ms_key: str, us_key: str) -> float | None:
        if isinstance(lat.get(ms_key), (int, float)):
            return round(float(lat[ms_key]) * 1000.0, 2)
        if isinstance(lat.get(us_key), (int, float)):
            return round(float(lat[us_key]), 2)
        return None

    return {
        "run_id": entry["run_id"],
        "cell": entry["cell"],
        "bench": entry["bench"],
        "threads": entry["threads"],
        "rep": entry["rep"],
        "arm": entry["arm"],
        "sha": entry["sha"][:8],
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
        "device_nvme_mib_per_s": (
            round(device_nvme_mib_per_s, 2) if device_nvme_mib_per_s is not None else None
        ),
        "bytes_per_op": round(bytes_per_op, 1) if bytes_per_op is not None else None,
        "v8_header_flags": params.get("v8_header_flags"),
    }


def validate_payload(entry: dict, payload: dict) -> None:
    run_id = entry["run_id"]
    expected_workload = entry["bench"].replace("-", "_")
    if payload.get("workload") != expected_workload:
        raise RuntimeError(
            f"{run_id}: workload mismatch: {payload.get('workload')} != {expected_workload}"
        )
    if int(payload["result"]["ops"]) != int(entry["num"]):
        raise RuntimeError(f"{run_id}: ops mismatch")
    params = payload.get("params") or {}
    checks = (
        ("threads", entry["threads"]),
        ("value_size", entry["value_size"]),
        ("batch_size", entry["batch_size"]),
        ("wal_format_version", 8),
        ("wal_io_mode", "parallel"),
    )
    for key, expected in checks:
        if params.get(key) != expected:
            raise RuntimeError(f"{run_id}: params.{key} mismatch: {params.get(key)} != {expected}")


def write_outputs(out_dir: Path, plan: list[dict], rows: list[dict], *, failed: bool) -> None:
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
        "old_sha": OLD_SHA,
        "new_sha": NEW_SHA,
        "arm_labels": ARM_LABELS,
        "aggregates": {},
    }

    for cell in CELL_ORDER:
        cell_out: dict = {}
        for arm in ("arm_a", "arm_b", "arm_c", "arm_d"):
            subset = [r for r in rows if r["cell"] == cell and r["arm"] == arm]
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
                "cpu_us_per_put_mean": mean_of("cpu_us_per_put", 3),
                "p50_us_mean": mean_of("p50_us", 2),
                "p99_us_mean": mean_of("p99_us", 2),
                "p999_us_mean": round(statistics.mean(p999_vals), 2) if p999_vals else None,
                "p999_us_median": round(statistics.median(p999_vals), 2) if p999_vals else None,
                "p999_us_max": round(max(p999_vals), 2) if p999_vals else None,
                "device_nvme_mib_per_s_mean": mean_of("device_nvme_mib_per_s", 2),
                "bytes_per_op_mean": mean_of("bytes_per_op", 1),
                "v8_header_flags_values": sorted({r["v8_header_flags"] for r in subset}),
            }
        a = cell_out.get("arm_a", {}).get("tps_mean")
        b = cell_out.get("arm_b", {}).get("tps_mean")
        c = cell_out.get("arm_c", {}).get("tps_mean")
        d = cell_out.get("arm_d", {}).get("tps_mean")
        if a and b:
            cell_out["b_vs_a_tps_pct"] = round(((b / a) - 1.0) * 100.0, 2)
        if a and c:
            cell_out["c_vs_a_tps_pct"] = round(((c / a) - 1.0) * 100.0, 2)
        if b and c:
            cell_out["c_vs_b_tps_pct"] = round(((c / b) - 1.0) * 100.0, 2)
        if a and d:
            cell_out["d_vs_a_tps_pct"] = round(((d / a) - 1.0) * 100.0, 2)
            cell_out["d_pct_of_a"] = round((d / a) * 100.0, 2)
        if c and d:
            cell_out["d_vs_c_tps_pct"] = round(((d / c) - 1.0) * 100.0, 2)
        if cell_out:
            summary["aggregates"][cell] = cell_out

    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def run_suite() -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    # Invalidate any prior completion status before setup or execution begins.
    (RESULTS_DIR / "summary.json").unlink(missing_ok=True)
    (RESULTS_DIR / "runs.csv").unlink(missing_ok=True)
    (RESULTS_DIR / "remote-exit.json").write_text(
        json.dumps(
            {
                "failed": True,
                "runs_started": 0,
                "error": "in_progress",
            },
            indent=2,
        )
        + "\n"
    )

    plan = build_plan()
    rows: list[dict] = []
    runs_started = 0
    failed = False
    error_msg: str | None = None

    try:
        BIN_DIR.mkdir(parents=True, exist_ok=True)
        DB_ROOT.mkdir(parents=True, exist_ok=True)
        mount_src, nvme_dev = detect_single_nvme()

        if not (REPO_DIR / ".git").is_dir():
            run_cmd(["git", "clone", "--depth", "1", REPO_URL, str(REPO_DIR)])

        cargo_env = os.environ.copy()
        cargo_env["CARGO_HOME"] = str(Path.home() / ".cargo")
        cargo_env["RUSTUP_HOME"] = str(Path.home() / ".rustup")
        cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"

        target_dir = WORK_DIR / "target-formal"
        build_env = {**cargo_env, "CARGO_TARGET_DIR": str(target_dir)}
        old_bin, old_sha_hex, old_build_s = build_formal_binary(
            "old-no-default", OLD_SHA, target_dir, build_env
        )
        new_bin, new_sha_hex, new_build_s = build_formal_binary(
            "new-no-default", NEW_SHA, target_dir, build_env
        )

        # Flush post-build pagecache before run 1.
        run_cmd(["sync"])
        verify_device_idle(nvme_dev)

        bins = {
            "old": (old_bin, old_sha_hex),
            "new": (new_bin, new_sha_hex),
        }

        builds = {
            "old_sha": OLD_SHA,
            "old_bin": str(old_bin),
            "old_bin_sha256": old_sha_hex,
            "old_build_s": old_build_s,
            "new_sha": NEW_SHA,
            "new_bin": str(new_bin),
            "new_bin_sha256": new_sha_hex,
            "new_build_s": new_build_s,
        }
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

        host_meta = {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "kernel": platform.release(),
            "machine": platform.machine(),
            "mount_source": mount_src,
            "nvme_device": nvme_dev,
            "cpu_count": os.cpu_count(),
            "old_sha": OLD_SHA,
            "new_sha": NEW_SHA,
            "arm_specs": ARM_SPECS,
            "arm_labels": ARM_LABELS,
        }
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

        for entry in plan:
            run_id = entry["run_id"]
            arm = entry["arm"]
            spec = ARM_SPECS[arm]
            bin_path, expected_bin_sha = bins[spec["bin_key"]]

            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)

            live_sha = sha256_file(bin_path)
            if live_sha != expected_bin_sha:
                raise RuntimeError(f"{run_id}: binary SHA mismatch: {live_sha} != {expected_bin_sha}")

            env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
            env.update(spec["env"])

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

            payload = extract_json_stdout(stdout_txt)
            result_path = run_dir / "result.json"
            result_path.write_text(json.dumps(payload, indent=2) + "\n")
            result_sha256 = sha256_file(result_path)

            meta = {
                "run_id": run_id,
                "sha": entry["sha"],
                "arm": arm,
                "cell": entry["cell"],
                "binary_sha256": live_sha,
                "result_sha256": result_sha256,
                "exit_code": rc,
                "wall_s": wall_s,
                "peak_rss_kib": peak_rss_kib,
                "disk_delta": delta,
                "toykv_env": {k: v for k, v in sorted(env.items()) if k.startswith("TOYKV_")},
                "command": cmd,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            validate_payload(entry, payload)
            row = summarize_metrics(entry, payload, delta, wall_s, peak_rss_kib)
            expected_flags = 1 if arm == "arm_d" else 0
            if row["v8_header_flags"] != expected_flags:
                raise RuntimeError(
                    f"{run_id}: unexpected v8_header_flags={row['v8_header_flags']} expected={expected_flags}"
                )

            rows.append(row)
            print(
                f"[{runs_started}/{len(plan)}] {run_id}: tps={row['tps']:.1f} bpo={row['bytes_per_op']} flags={row['v8_header_flags']} cpu={row['cpu_us_per_put']} p999={row['p999_us']} wall={wall_s}s",
                flush=True,
            )

            if db_dir.exists():
                shutil.rmtree(db_dir)
            run_cmd(["sync"])
    except BaseException as exc:
        failed = True
        error_msg = str(exc) or type(exc).__name__
        print(f"ERROR: {error_msg}", file=sys.stderr, flush=True)
        if not isinstance(exc, Exception):
            raise
    finally:
        write_outputs(RESULTS_DIR, plan, rows, failed=failed)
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
    expected_plan = build_plan()
    if plan != expected_plan:
        raise RuntimeError("plan.json does not match build_plan()")
    builds = json.loads((results_dir / "builds.json").read_text())
    remote_exit = json.loads((results_dir / "remote-exit.json").read_text())
    if remote_exit.get("failed") is not False:
        raise RuntimeError(f"remote-exit.json indicates failure: {remote_exit}")
    if remote_exit.get("runs_started") != len(plan):
        raise RuntimeError(
            f"runs_started mismatch: {remote_exit.get('runs_started')} != {len(plan)}"
        )

    rows = []
    for entry in plan:
        run_id = entry["run_id"]
        spec = ARM_SPECS[entry["arm"]]
        run_dir = results_dir / "runs" / run_id
        meta = json.loads((run_dir / "run-metadata.json").read_text())
        payload = json.loads((run_dir / "result.json").read_text())
        expected_sha = (
            builds["old_bin_sha256"] if spec["bin_key"] == "old" else builds["new_bin_sha256"]
        )
        if meta.get("run_id") != run_id or meta.get("sha") != entry["sha"]:
            raise RuntimeError(f"{run_id}: metadata mismatch")
        if meta.get("arm") != entry["arm"] or meta.get("exit_code") != 0:
            raise RuntimeError(f"{run_id}: arm or exit_code mismatch")
        if meta.get("binary_sha256") != expected_sha:
            raise RuntimeError(f"{run_id}: binary_sha256 mismatch")
        if (meta.get("toykv_env") or {}) != spec["env"]:
            raise RuntimeError(f"{run_id}: toykv_env mismatch")
        if "result_sha256" in meta:
            actual_result_sha = sha256_file(run_dir / "result.json")
            if actual_result_sha != meta["result_sha256"]:
                raise RuntimeError(
                    f"{run_id}: result_sha256 mismatch: {actual_result_sha} != {meta['result_sha256']}"
                )
        validate_payload(entry, payload)
        row = summarize_metrics(
            entry, payload, meta["disk_delta"], float(meta["wall_s"]), int(meta["peak_rss_kib"])
        )
        expected_flags = 1 if entry["arm"] == "arm_d" else 0
        if row["v8_header_flags"] != expected_flags:
            raise RuntimeError(
                f"{run_id}: unexpected v8_header_flags={row['v8_header_flags']} expected={expected_flags}"
            )
        rows.append(row)

    write_outputs(out_dir, plan, rows, failed=False)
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
