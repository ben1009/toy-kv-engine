#!/usr/bin/env python3
"""Run 64-run RFC 040 M7 Final Zero-Env Guardrail A/B on Z3 single NVMe SSD.

Arms (single formal Release binary at PINNED_SHA, --no-default-features):
  arm_a: {"TOYKV_WAL_V8_DEFERRED_PLACEMENT": "0"} (previous production default, flags=0)
  arm_b: {} (true Zero-Env M7 production default, flags=1)

Matrix (64 formal runs):
  - 54 guardrail runs: 9 cells x 2 arms x 3 interleaved reps (AB, BA, AB)
  - 10 extended batch64_long runs: 5 interleaved reps (AB, BA, AB, BA, AB), num=768,000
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

PINNED_SHA = "400e254fc6caf293cf61cabf19711210b07bed4f"
REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"
MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "rfc040-m7-guardrail-z3"
REPO_DIR = WORK_DIR / "toy-kv-engine"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

ARM_SPECS = {
    "arm_a": {"env": {"TOYKV_WAL_V8_DEFERRED_PLACEMENT": "0"}, "expected_flags": 0},
    "arm_b": {"env": {}, "expected_flags": 1},
}

ARM_LABELS = {
    "arm_a": "Previous production baseline (TOYKV_WAL_V8_DEFERRED_PLACEMENT=0, flags=0)",
    "arm_b": "Zero-env M7 production default (Deferred + 4 KiB Page Packing + CRC Delta, flags=1)",
}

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
    "batch64_long",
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


def build_formal_binary(target_dir: Path, cargo_env: dict[str, str]) -> tuple[Path, str, float]:
    bin_path = BIN_DIR / f"write-perf-{PINNED_SHA}-formal-no-default"
    sidecar = Path(f"{bin_path}.sha256")
    if bin_path.is_file() and sidecar.is_file():
        expected = sidecar.read_text().strip().split()[0]
        actual = sha256_file(bin_path)
        if actual == expected:
            print(f"Reusing verified binary {bin_path} ({actual[:12]})", flush=True)
            return bin_path, actual, 0.0

    print(f"Fetching and building formal write-perf at {PINNED_SHA[:8]}...", flush=True)
    run_cmd(["git", "fetch", "--depth", "1", "origin", PINNED_SHA], cwd=REPO_DIR)
    run_cmd(["git", "checkout", "--detach", PINNED_SHA], cwd=REPO_DIR)
    head = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR, capture=True).stdout.strip()
    if head != PINNED_SHA:
        raise RuntimeError(f"HEAD mismatch: {head} != {PINNED_SHA}")
    dirty = run_cmd(["git", "status", "--porcelain"], cwd=REPO_DIR, capture=True).stdout.strip()
    if dirty:
        raise RuntimeError(f"Build checkout is not clean at {PINNED_SHA}:\n{dirty}")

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
    print(f"Built {bin_path.name} in {build_s}s (sha256={digest[:12]})", flush=True)
    return bin_path, digest, build_s


def detect_single_nvme() -> tuple[str, str]:
    cp = run_cmd(["findmnt", "-no", "SOURCE", str(MOUNT_POINT)], capture=True)
    mount_src = cp.stdout.strip()
    if not mount_src.startswith("/dev/"):
        raise RuntimeError(f"Unexpected mount source for {MOUNT_POINT}: {mount_src!r}")
    dev = Path(mount_src).name
    # Map partition names like nvme1n1p1 -> nvme1n1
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


def build_plan() -> list[dict]:
    plan: list[dict] = []
    idx = 1

    guardrail_cells = [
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

    for rep_idx, order in enumerate(
        [["arm_a", "arm_b"], ["arm_b", "arm_a"], ["arm_a", "arm_b"]], start=1
    ):
        for c in guardrail_cells:
            for arm in order:
                plan.append(
                    {
                        "run_id": f"{idx:03d}-guardrail-{c['cell']}-r{rep_idx}-{arm}",
                        "suite": "guardrail",
                        "sha": PINNED_SHA,
                        "rep": rep_idx,
                        "arm": arm,
                        **c,
                    }
                )
                idx += 1

    batch64_long = {
        "cell": "batch64_long",
        "bench": "wal_batch_concurrent",
        "threads": 16,
        "num": 768000,
        "value_size": 1024,
        "batch_size": 64,
        "mixed_batch_threads": None,
        "target_sst_size": 536870912,
        "memtable_limit": 4,
        "sample_every": 1,
    }
    for rep_idx, order in enumerate(
        [
            ["arm_a", "arm_b"],
            ["arm_b", "arm_a"],
            ["arm_a", "arm_b"],
            ["arm_b", "arm_a"],
            ["arm_a", "arm_b"],
        ],
        start=1,
    ):
        for arm in order:
            plan.append(
                {
                    "run_id": f"{idx:03d}-tail-{batch64_long['cell']}-r{rep_idx}-{arm}",
                    "suite": "batch64_long",
                    "sha": PINNED_SHA,
                    "rep": rep_idx,
                    "arm": arm,
                    **batch64_long,
                }
            )
            idx += 1

    return plan


def validate_payload(entry: dict, payload: dict) -> None:
    run_id = entry["run_id"]
    expected_workload = entry["bench"]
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


def summarize_metrics(
    entry: dict, payload: dict, disk_delta: dict[str, int], wall_s: float, peak_rss_kib: int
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
        "suite": entry["suite"],
        "cell": entry["cell"],
        "bench": entry["bench"],
        "threads": entry["threads"],
        "value_size": entry["value_size"],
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
        "pinned_sha": PINNED_SHA,
        "arm_labels": ARM_LABELS,
        "aggregates": {},
    }

    for cell in CELL_ORDER:
        cell_out: dict = {}
        for arm in ("arm_a", "arm_b"):
            subset = sorted(
                [r for r in rows if r["cell"] == cell and r["arm"] == arm],
                key=lambda r: r["rep"],
            )
            if not subset:
                continue

            def mean_of(key: str, ndigits: int = 2) -> float | None:
                vals = [r[key] for r in subset if r[key] is not None]
                return round(statistics.mean(vals), ndigits) if vals else None

            tps_vals = [r["tps"] for r in subset]
            p999_vals = [r["p999_us"] for r in subset if r["p999_us"] is not None]
            rss_vals = [r["peak_rss_mib"] for r in subset]
            arm_entry: dict = {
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
            if cell in ("batch64", "batch64_long"):
                arm_entry["p999_us_per_rep"] = [r["p999_us"] for r in subset]
                arm_entry["tps_per_rep"] = [r["tps"] for r in subset]
            cell_out[arm] = arm_entry

        if "arm_a" in cell_out and "arm_b" in cell_out:
            a = cell_out["arm_a"]["tps_mean"]
            b = cell_out["arm_b"]["tps_mean"]
            cell_out["b_vs_a_tps_pct"] = round(((b / a) - 1.0) * 100.0, 2)
            cell_out["b_pct_of_a"] = round((b / a) * 100.0, 2)
            by_rep_a = {r["rep"]: r["tps"] for r in rows if r["cell"] == cell and r["arm"] == "arm_a"}
            by_rep_b = {r["rep"]: r["tps"] for r in rows if r["cell"] == cell and r["arm"] == "arm_b"}
            common_reps = sorted(set(by_rep_a) & set(by_rep_b))
            cell_out["b_win_count"] = sum(1 for rep in common_reps if by_rep_b[rep] > by_rep_a[rep])
            cell_out["b_win_total"] = len(common_reps)
            bpo_a = cell_out["arm_a"].get("bytes_per_op_mean")
            bpo_b = cell_out["arm_b"].get("bytes_per_op_mean")
            if bpo_a and bpo_b is not None:
                cell_out["b_vs_a_bpo_pct"] = round(((bpo_b / bpo_a) - 1.0) * 100.0, 2)
        if cell_out:
            summary["aggregates"][cell] = cell_out

    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def run_suite() -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    # Invalidate prior status before creating BIN_DIR/DB_ROOT or running setup.
    (RESULTS_DIR / "summary.json").unlink(missing_ok=True)
    (RESULTS_DIR / "runs.csv").unlink(missing_ok=True)
    (RESULTS_DIR / "remote-exit.json").write_text(
        json.dumps({"failed": True, "runs_started": 0, "error": "in_progress"}, indent=2) + "\n"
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
        bin_path, expected_bin_sha, build_s = build_formal_binary(target_dir, build_env)

        run_cmd(["sync"])
        verify_device_idle(nvme_dev)

        builds = {
            "pinned_sha": PINNED_SHA,
            "bin": str(bin_path),
            "bin_sha256": expected_bin_sha,
            "build_s": build_s,
            "features": "--release --no-default-features --locked",
        }
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

        host_meta = {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "kernel": platform.release(),
            "machine": platform.machine(),
            "mount_source": mount_src,
            "nvme_device": nvme_dev,
            "cpu_count": os.cpu_count(),
            "pinned_sha": PINNED_SHA,
            "arm_specs": ARM_SPECS,
            "arm_labels": ARM_LABELS,
        }
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

        for entry in plan:
            run_id = entry["run_id"]
            arm = entry["arm"]
            spec = ARM_SPECS[arm]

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
            expected_flags = spec["expected_flags"]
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
                {"failed": failed, "runs_started": runs_started, "error": error_msg},
                indent=2,
            )
            + "\n"
        )

    if failed:
        sys.exit(1)
    print(f"ALL {len(rows)}/{len(plan)} RUNS COMPLETED SUCCESSFULLY", flush=True)


def recompute(results_dir: Path, out_dir: Path) -> None:
    plan = json.loads((results_dir / "plan.json").read_text())
    if plan != build_plan():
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
        result_path = run_dir / "result.json"
        payload = json.loads(result_path.read_text())
        if meta.get("run_id") != run_id or meta.get("sha") != entry["sha"]:
            raise RuntimeError(f"{run_id}: metadata mismatch")
        if meta.get("arm") != entry["arm"] or meta.get("exit_code") != 0:
            raise RuntimeError(f"{run_id}: arm or exit_code mismatch")
        if meta.get("binary_sha256") != builds["bin_sha256"]:
            raise RuntimeError(f"{run_id}: binary_sha256 mismatch")
        if (meta.get("toykv_env") or {}) != spec["env"]:
            raise RuntimeError(f"{run_id}: toykv_env mismatch")
        actual_result_sha = sha256_file(result_path)
        if meta.get("result_sha256") != actual_result_sha:
            raise RuntimeError(f"{run_id}: result_sha256 mismatch")
        validate_payload(entry, payload)
        row = summarize_metrics(
            entry, payload, meta["disk_delta"], float(meta["wall_s"]), int(meta["peak_rss_kib"])
        )
        expected_flags = spec["expected_flags"]
        if row["v8_header_flags"] != expected_flags:
            raise RuntimeError(
                f"{run_id}: unexpected v8_header_flags={row['v8_header_flags']} expected={expected_flags}"
            )
        rows.append(row)

    if out_dir.resolve() == results_dir.resolve():
        raise RuntimeError("out_dir must differ from results_dir")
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
