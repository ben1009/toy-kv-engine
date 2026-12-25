#!/usr/bin/env python3
"""Issue #767: Same-host Z3 single-SSD durable write comparison.

Arms:
  a  pre_pitr         (pre-PITR baseline, 2f556ccb)
  b  v4_parallel      (ordinary V4 Parallel WAL, PITR off, main 6cdb2003)
  c  v8_pitr          (V8 PITR Native Async + Page Packing + RFS8, main 6cdb2003)
  d  rocksdb          (upstream RocksDB v11.14.0, enable_pipelined_write=false, sync=true)
  d2 rocksdb_pipelined (upstream RocksDB v11.14.0, enable_pipelined_write=true, sync=true)

Matrix: 74 scored runs, counterbalanced interleaved on /dev/nvme1n1 (ext4, rw,noatime).
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path

WORK_ROOT = Path("/mnt/test-ssd/work")
REPO_A = WORK_ROOT / "repo-a"
REPO_B = WORK_ROOT / "repo-b"
PRE_PITR_CRATE = WORK_ROOT / "pre-pitr-bench"
ROCKSDB_DIR = WORK_ROOT / "rocksdb"
BIN_DIR = WORK_ROOT / "bins"
RESULTS_DIR = WORK_ROOT / "results"
DB_ROOT = Path("/mnt/test-ssd/db")

REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"
ROCKSDB_URL = "https://github.com/facebook/rocksdb.git"

SEGMENT_BYTES = 512 * 1024 * 1024
MEMTABLE_LIMIT = 8
VALUE_SIZE = 1024
TOKIO_THREADS = 8
LATENCY_SAMPLE_EVERY = 10
BATCH_SIZE = 64
BATCH_TOTAL_OPS = 768_000
PIN_CPUS = list(range(16))
IDLE_TIMEOUT_SECS = 60.0

PRE_PITR_CARGO_TOML = """[package]
name = "pre-pitr-bench"
version = "0.1.0"
edition = "2024"
publish = false

[dependencies]
anyhow = "1"
clap = { version = "4.4.17", features = ["derive"] }
kv-engine = { path = "../repo-a/kv-engine" }
libc = "0.2"
serde = { version = "1.0", features = ["derive"] }
serde_json = "1.0"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "sync", "time"] }
"""


def run_cmd(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    timeout: int | None = None,
) -> subprocess.CompletedProcess[str]:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        env=merged_env,
        text=True,
        capture_output=True,
        timeout=timeout,
    )


def checked_cmd(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    timeout: int | None = None,
) -> str:
    res = run_cmd(cmd, cwd=cwd, env=env, timeout=timeout)
    if res.returncode != 0:
        raise RuntimeError(
            f"Command failed (rc={res.returncode}): {' '.join(cmd)}\n"
            f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
        )
    return res.stdout


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def detect_single_nvme() -> tuple[str, str]:
    mount_src = checked_cmd(["findmnt", "-n", "-o", "SOURCE", "/mnt/test-ssd"]).strip()
    if not mount_src.startswith("/dev/nvme"):
        raise RuntimeError(f"Expected single /dev/nvme* mount on /mnt/test-ssd, got: {mount_src!r}")
    fstype = checked_cmd(["findmnt", "-n", "-o", "FSTYPE", "/mnt/test-ssd"]).strip()
    if fstype != "ext4":
        raise RuntimeError(f"Expected ext4 on /mnt/test-ssd, got: {fstype!r}")
    mount_opts = checked_cmd(["findmnt", "-n", "-o", "OPTIONS", "/mnt/test-ssd"]).strip()
    if "noatime" not in mount_opts.split(","):
        raise RuntimeError(f"Expected noatime mount option on /mnt/test-ssd, got: {mount_opts!r}")
    dev = Path(mount_src).name
    if not Path(f"/sys/block/{dev}/stat").exists():
        raise RuntimeError(f"Missing /sys/block/{dev}/stat for {mount_src}")
    return mount_src, dev


def read_disk_stat(dev: str) -> dict[str, int]:
    fields = Path(f"/sys/block/{dev}/stat").read_text().split()
    return {
        "reads_completed": int(fields[0]),
        "sectors_read": int(fields[2]),
        "writes_completed": int(fields[4]),
        "sectors_written": int(fields[6]),
        "inflight_ios": int(fields[8]),
        "io_ms": int(fields[9]),
        "weighted_io_ms": int(fields[10]),
    }


def verify_device_idle(dev: str) -> None:
    deadline = time.monotonic() + IDLE_TIMEOUT_SECS
    prev = read_disk_stat(dev)
    while time.monotonic() < deadline:
        time.sleep(0.5)
        cur = read_disk_stat(dev)
        if (
            cur["inflight_ios"] == 0
            and cur["writes_completed"] == prev["writes_completed"]
            and cur["sectors_written"] == prev["sectors_written"]
        ):
            return
        prev = cur
    raise RuntimeError(f"Device {dev} did not become idle within {IDLE_TIMEOUT_SECS}s: {prev}")


def read_proc_stat_threads(pid: int) -> dict[int, tuple[str, int]]:
    out: dict[int, tuple[str, int]] = {}
    task_dir = Path(f"/proc/{pid}/task")
    try:
        tids = list(task_dir.iterdir())
    except OSError:
        return out
    for tid_dir in tids:
        try:
            tid = int(tid_dir.name)
            stat = (tid_dir / "stat").read_text()
            rparen = stat.rfind(")")
            lparen = stat.find("(")
            if lparen < 0 or rparen < 0:
                continue
            comm = stat[lparen + 1 : rparen]
            rest = stat[rparen + 2 :].split()
            utime = int(rest[11])
            stime = int(rest[12])
            out[tid] = (comm, utime + stime)
        except (OSError, ValueError, IndexError):
            continue
    return out


def summarize_thread_cpu(
    baseline_threads: dict[int, tuple[str, int]],
    last_threads: dict[int, tuple[str, int]],
    wall_s: float,
) -> dict[str, float | None]:
    if wall_s <= 0 or not last_threads:
        return {
            "wal_io_worker_cpu_pct": None,
            "tokio_worker_cpu_sum_pct": None,
            "tokio_worker_cpu_max_pct": None,
            "v8_pitr_archive_cpu_pct": None,
            "v8_inc_seal_cpu_pct": None,
            "extent_lookahead_cpu_pct": None,
            "all_threads_cpu_sum_pct": None,
        }
    hz = os.sysconf(os.sysconf_names["SC_CLK_TCK"])
    tokio_pcts: list[float] = []
    wal_worker = 0.0
    archive_cpu = 0.0
    inc_seal_cpu = 0.0
    extent_cpu = 0.0
    total_pct = 0.0
    for tid, (comm, ticks1) in last_threads.items():
        ticks0 = baseline_threads[tid][1] if tid in baseline_threads else 0
        delta = max(0, ticks1 - ticks0)
        pct = (delta / hz) / wall_s * 100.0
        total_pct += pct
        if comm.startswith("tokio-runtime"):
            tokio_pcts.append(pct)
        elif "wal-io-worker" in comm or "wal-worker" in comm or "wal-v4" in comm or "wal-v8" in comm:
            wal_worker += pct
        elif "pitr-archive" in comm or "v8-pitr-arch" in comm:
            archive_cpu += pct
        elif "inc-seal" in comm or "v8-inc-seal" in comm:
            inc_seal_cpu += pct
        elif "extent" in comm:
            extent_cpu += pct
    return {
        "wal_io_worker_cpu_pct": round(wal_worker, 2) if wal_worker > 0 else None,
        "tokio_worker_cpu_sum_pct": round(sum(tokio_pcts), 2) if tokio_pcts else None,
        "tokio_worker_cpu_max_pct": round(max(tokio_pcts), 2) if tokio_pcts else None,
        "v8_pitr_archive_cpu_pct": round(archive_cpu, 2) if archive_cpu > 0 else None,
        "v8_inc_seal_cpu_pct": round(inc_seal_cpu, 2) if inc_seal_cpu > 0 else None,
        "extent_lookahead_cpu_pct": round(extent_cpu, 2) if extent_cpu > 0 else None,
        "all_threads_cpu_sum_pct": round(total_pct, 2),
    }


def collect_host_metadata(mount_src: str, dev: str, args: argparse.Namespace) -> dict:
    uname = platform.uname()
    cpuinfo = Path("/proc/cpuinfo").read_text()
    model = next(
        (line.split(":", 1)[1].strip() for line in cpuinfo.splitlines() if line.startswith("model name")),
        "unknown",
    )
    mem_kib = next(
        (
            int(line.split(":", 1)[1].split()[0])
            for line in Path("/proc/meminfo").read_text().splitlines()
            if line.startswith("MemTotal:")
        ),
        0,
    )
    nvme_model_path = Path(f"/sys/block/{dev}/device/model")
    nvme_model = nvme_model_path.read_text().strip() if nvme_model_path.exists() else "unknown"
    scheduler = Path(f"/sys/block/{dev}/queue/scheduler").read_text().strip()
    return {
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "hostname": uname.node,
        "kernel": uname.release,
        "arch": uname.machine,
        "cpu_model": model,
        "cpu_count": os.cpu_count(),
        "mem_total_gib": round(mem_kib / (1024 * 1024), 2),
        "nvme_device": mount_src,
        "nvme_block": dev,
        "nvme_model": nvme_model,
        "io_scheduler": scheduler,
        "mount_options": checked_cmd(["findmnt", "-n", "-o", "OPTIONS", "/mnt/test-ssd"]).strip(),
        "fs_type": checked_cmd(["findmnt", "-n", "-o", "FSTYPE", "/mnt/test-ssd"]).strip(),
        "sha_a_pre_pitr": args.sha_a,
        "sha_b_main": args.sha_b,
        "rocksdb_tag": args.rocksdb_tag,
        "rocksdb_sha": args.rocksdb_sha,
    }


def ensure_build_tools() -> None:
    if shutil.which("cargo") is None:
        cargo_dir = Path.home() / ".cargo" / "bin"
        try:
            if (cargo_dir / "cargo").exists():
                os.environ["PATH"] = f"{cargo_dir}:{os.environ.get('PATH', '')}"
        except OSError:
            pass
    missing = [tool for tool in ("git", "cmake", "g++", "make", "cargo") if shutil.which(tool) is None]
    if "cargo" in missing:
        raise RuntimeError("cargo not found in PATH or ~/.cargo/bin")
    apt_pkgs = [p for p in missing if p != "cargo"]
    if apt_pkgs:
        prefix = ["sudo"] if os.geteuid() != 0 else []
        checked_cmd([*prefix, "apt-get", "update"])
        checked_cmd([*prefix, "apt-get", "install", "-y", *apt_pkgs])


def build_all(args: argparse.Namespace) -> dict[str, dict]:
    ensure_build_tools()
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    builds: dict[str, dict] = {}

    # 1. Repo A (pre_pitr 2f556ccb) + pre-pitr-bench
    if not REPO_A.exists():
        checked_cmd(["git", "clone", REPO_URL, str(REPO_A)], timeout=600)
    checked_cmd(["git", "fetch", "--all", "--tags"], cwd=REPO_A, timeout=300)
    checked_cmd(["git", "checkout", "--force", args.sha_a], cwd=REPO_A, timeout=120)
    head_a = checked_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_A).strip()
    if head_a != args.sha_a:
        raise RuntimeError(f"repo-a HEAD mismatch: expected {args.sha_a}, got {head_a}")

    PRE_PITR_CRATE.mkdir(parents=True, exist_ok=True)
    (PRE_PITR_CRATE / "src").mkdir(exist_ok=True)
    (PRE_PITR_CRATE / "Cargo.toml").write_text(PRE_PITR_CARGO_TOML)
    shutil.copy2(REPO_A / "rust-toolchain", PRE_PITR_CRATE / "rust-toolchain")
    shutil.copy2(WORK_ROOT / "pre_pitr_bench_main.rs", PRE_PITR_CRATE / "src" / "main.rs")
    pre_pitr_rustc = checked_cmd(["rustc", "--version"], cwd=PRE_PITR_CRATE).strip()
    checked_cmd(["cargo", "build", "--release"], cwd=PRE_PITR_CRATE, timeout=1200)
    pre_pitr_bin = BIN_DIR / "pre-pitr-bench"
    shutil.copy2(PRE_PITR_CRATE / "target" / "release" / "pre-pitr-bench", pre_pitr_bin)
    builds["pre_pitr"] = {
        "repo_sha": head_a,
        "rustc": pre_pitr_rustc,
        "binary": str(pre_pitr_bin),
        "binary_sha256": sha256_file(pre_pitr_bin),
        "driver_sha256": sha256_file(PRE_PITR_CRATE / "src" / "main.rs"),
    }

    # 2. Repo B (main 6cdb2003) -> write-perf --no-default-features
    if not REPO_B.exists():
        checked_cmd(["git", "clone", REPO_URL, str(REPO_B)], timeout=600)
    checked_cmd(["git", "fetch", "--all", "--tags"], cwd=REPO_B, timeout=300)
    checked_cmd(["git", "checkout", "--force", args.sha_b], cwd=REPO_B, timeout=120)
    head_b = checked_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_B).strip()
    if head_b != args.sha_b:
        raise RuntimeError(f"repo-b HEAD mismatch: expected {args.sha_b}, got {head_b}")
    main_rustc = checked_cmd(["rustc", "--version"], cwd=REPO_B).strip()
    checked_cmd(
        ["cargo", "build", "--release", "--package", "kv-engine", "--bin", "write-perf", "--no-default-features"],
        cwd=REPO_B,
        timeout=1200,
    )
    wp_bin = BIN_DIR / "write-perf"
    shutil.copy2(REPO_B / "target" / "release" / "write-perf", wp_bin)
    wp_sha = sha256_file(wp_bin)
    builds["v4_parallel"] = {
        "repo_sha": head_b,
        "rustc": main_rustc,
        "cargo_features": "none (--no-default-features)",
        "binary": str(wp_bin),
        "binary_sha256": wp_sha,
    }
    builds["v8_pitr"] = dict(builds["v4_parallel"])

    # 3. Upstream RocksDB v11.14.0 -> rocksdb-bench
    if not ROCKSDB_DIR.exists():
        checked_cmd(
            ["git", "clone", "--depth", "1", "--branch", args.rocksdb_tag, ROCKSDB_URL, str(ROCKSDB_DIR)],
            timeout=600,
        )
    rocksdb_head = checked_cmd(["git", "rev-parse", "HEAD"], cwd=ROCKSDB_DIR).strip()
    if rocksdb_head != args.rocksdb_sha:
        raise RuntimeError(f"rocksdb HEAD mismatch: expected {args.rocksdb_sha}, got {rocksdb_head}")
    checked_cmd(
        [
            "cmake",
            "-S",
            ".",
            "-B",
            "build",
            "-DCMAKE_BUILD_TYPE=Release",
            "-DWITH_GFLAGS=0",
            "-DWITH_BENCHMARK_TOOLS=0",
            "-DWITH_TESTS=0",
            "-DWITH_TOOLS=0",
            "-DWITH_SNAPPY=0",
            "-DWITH_LZ4=0",
            "-DWITH_ZSTD=0",
            "-DWITH_ZLIB=0",
            "-DWITH_BZ2=0",
            "-DPORTABLE=0",
        ],
        cwd=ROCKSDB_DIR,
        timeout=300,
    )
    checked_cmd(["cmake", "--build", "build", "--target", "rocksdb", "-j16"], cwd=ROCKSDB_DIR, timeout=1200)
    rocksdb_bin = BIN_DIR / "rocksdb-bench"
    cxx_ver = checked_cmd(["g++", "--version"]).splitlines()[0].strip()
    checked_cmd(
        [
            "g++",
            "-O3",
            "-march=native",
            "-std=c++20",
            f"-I{ROCKSDB_DIR / 'include'}",
            str(WORK_ROOT / "rocksdb_bench.cpp"),
            str(ROCKSDB_DIR / "build" / "librocksdb.a"),
            "-lpthread",
            "-ldl",
            "-o",
            str(rocksdb_bin),
        ],
        timeout=300,
    )
    builds["rocksdb"] = {
        "repo_sha": rocksdb_head,
        "tag": args.rocksdb_tag,
        "compiler": cxx_ver,
        "binary": str(rocksdb_bin),
        "binary_sha256": sha256_file(rocksdb_bin),
        "driver_sha256": sha256_file(WORK_ROOT / "rocksdb_bench.cpp"),
    }
    builds["rocksdb_pipelined"] = dict(builds["rocksdb"])
    return builds


def rotate_order(arms: list[str], rep: int) -> list[str]:
    shift = (rep - 1) % len(arms)
    return arms[shift:] + arms[:shift]


def build_plan(args: argparse.Namespace) -> list[dict]:
    arm_meta = {
        "a": ("pre_pitr", args.sha_a),
        "b": ("v4_parallel", args.sha_b),
        "c": ("v8_pitr", args.sha_b),
        "d": ("rocksdb", args.rocksdb_sha),
        "d2": ("rocksdb_pipelined", args.rocksdb_sha),
    }

    plan: list[dict] = []
    idx = 0

    def add_entry(
        suite: str,
        cell: str,
        arm: str,
        rep: int,
        mode: str,
        writers: int,
        measure_s: int,
    ) -> None:
        nonlocal idx
        idx += 1
        arm_name, src_sha = arm_meta[arm]
        plan.append(
            {
                "index": idx,
                "run_id": f"{suite}_{cell}_{arm}_r{rep}",
                "suite": suite,
                "cell": cell,
                "arm": arm,
                "arm_name": arm_name,
                "rep": rep,
                "mode": mode,
                "writers": writers,
                "value_size": VALUE_SIZE,
                "warmup_secs": 2 if mode == "point" else 0,
                "measurement_secs": measure_s,
                "batch_size": BATCH_SIZE if mode == "batch" else None,
                "num": BATCH_TOTAL_OPS if mode == "batch" else None,
                "source_sha": src_sha,
            }
        )

    point_cells = [
        ("point_c1", 1, ["a", "b", "c", "d"], 3, 10),
        ("point_c16", 16, ["a", "b", "c", "d"], 3, 10),
        ("point_c128", 128, ["a", "b", "c", "d", "d2"], 3, 10),
        ("point_c512", 512, ["a", "b", "c", "d", "d2"], 3, 10),
    ]
    for cell, writers, arms, reps, secs in point_cells:
        for rep in range(1, reps + 1):
            for arm in rotate_order(arms, rep):
                add_entry("formal", cell, arm, rep, "point", writers, secs)

    for rep in range(1, 4):
        for arm in rotate_order(["a", "b", "c", "d", "d2"], rep):
            add_entry("formal", "batch64_t16", arm, rep, "batch", 16, 0)

    for arm in ["a", "b", "c", "d", "d2"]:
        add_entry("sustained30", "sustained30_c512", arm, 1, "point", 512, 30)

    assert len(plan) == 74, f"Expected 74 planned runs, got {len(plan)}"
    return plan


def command_for_entry(entry: dict, db_dir: Path) -> list[str]:
    arm = entry["arm"]
    mode = entry["mode"]
    writers = str(entry["writers"])
    if arm == "a":
        cmd = [
            str(BIN_DIR / "pre-pitr-bench"),
            "--mode",
            mode,
            "--path",
            str(db_dir),
            "--threads",
            writers,
            "--value-size",
            str(VALUE_SIZE),
            "--tokio-threads",
            str(TOKIO_THREADS),
            "--target-sst-size",
            str(SEGMENT_BYTES),
            "--memtable-limit",
            str(MEMTABLE_LIMIT),
            "--latency-sample-every",
            str(LATENCY_SAMPLE_EVERY),
        ]
        if mode == "point":
            cmd += ["--warmup-secs", str(entry["warmup_secs"]), "--measurement-secs", str(entry["measurement_secs"])]
        else:
            cmd += ["--batch-size", str(BATCH_SIZE), "--num", str(BATCH_TOTAL_OPS)]
        return cmd

    if arm in ("b", "c"):
        cmd = [
            str(BIN_DIR / "write-perf"),
            "--path",
            str(db_dir),
            "--threads",
            writers,
            "--value-size",
            str(VALUE_SIZE),
            "--wal",
            "--wal-io-mode",
            "parallel",
            "--compaction",
            "none",
            "--memtable-limit",
            str(MEMTABLE_LIMIT),
            "--tokio-threads",
            str(TOKIO_THREADS),
            "--target-sst-size",
            str(SEGMENT_BYTES),
            "--latency-sample-every",
            str(LATENCY_SAMPLE_EVERY),
            "--output",
            "json",
        ]
        if arm == "c":
            cmd += ["--pitr", "--pitr-format", "v8"]
            if mode == "point":
                cmd += ["--pitr-max-segment-bytes", str(SEGMENT_BYTES)]
        if mode == "point":
            cmd += [
                "--bench",
                "wal_async_point",
                "--timed-steady",
                "--warmup-secs",
                str(entry["warmup_secs"]),
                "--measurement-secs",
                str(entry["measurement_secs"]),
            ]
        else:
            cmd += [
                "--bench",
                "wal_batch_concurrent",
                "--wal-batch-size",
                str(BATCH_SIZE),
                "--num",
                str(BATCH_TOTAL_OPS),
            ]
        return cmd

    # d / d2: RocksDB
    cmd = [
        str(BIN_DIR / "rocksdb-bench"),
        "--mode",
        mode,
        "--path",
        str(db_dir),
        "--threads",
        writers,
        "--value-size",
        str(VALUE_SIZE),
        "--write-buffer-size",
        str(SEGMENT_BYTES),
        "--max-write-buffer-number",
        str(MEMTABLE_LIMIT),
        "--latency-sample-every",
        str(LATENCY_SAMPLE_EVERY),
    ]
    if arm == "d2":
        cmd.append("--pipelined-write")
    if mode == "point":
        cmd += ["--warmup-secs", str(entry["warmup_secs"]), "--measurement-secs", str(entry["measurement_secs"])]
    else:
        cmd += ["--batch-size", str(BATCH_SIZE), "--num", str(BATCH_TOTAL_OPS)]
    return cmd


def row_from_saved_run(entry: dict, raw: dict, meta: dict) -> dict:
    run_id = entry["run_id"]
    res = raw.get("record", {}).get("result") or raw.get("result") or raw
    lat = raw.get("record", {}).get("latency") or raw.get("latency") or {}

    ops = res.get("ops")
    elapsed_ms = res.get("measure_elapsed_ms")
    cpu_u = res.get("process_cpu_user_ms")
    cpu_s = res.get("process_cpu_system_ms")
    cpu_us_per_op = (
        round(((cpu_u or 0.0) + (cpu_s or 0.0)) * 1000.0 / ops, 3)
        if isinstance(ops, (int, float)) and ops > 0 and (cpu_u is not None or cpu_s is not None)
        else None
    )

    wall_s = float(meta["wall_s"])
    disk_delta = meta["disk_delta"]
    peak_rss_kib = int(meta["peak_rss_kib"])
    t_stats = meta["thread_cpu"]

    bytes_written = disk_delta["sectors_written"] * 512
    dev_bw_mib_s = round(bytes_written / (1024 * 1024) / wall_s, 2) if wall_s > 0 else None
    dev_avg_qd = round(disk_delta["weighted_io_ms"] / (wall_s * 1000.0), 4) if wall_s > 0 else None

    return {
        "run_id": run_id,
        "suite": entry["suite"],
        "cell": entry["cell"],
        "arm": entry["arm"],
        "arm_name": entry["arm_name"],
        "rep": entry["rep"],
        "mode": entry["mode"],
        "writers": entry["writers"],
        "value_size": entry["value_size"],
        "measurement_secs": entry["measurement_secs"],
        "elapsed_s": round(elapsed_ms / 1000.0, 4) if isinstance(elapsed_ms, (int, float)) else None,
        "wall_s": round(wall_s, 4),
        "drain_elapsed_ms": res.get("drain_elapsed_ms"),
        "ops": ops,
        "ops_total_including_drain": res.get("ops_total_including_drain"),
        "tps": round(res["ops_per_sec"], 1) if isinstance(res.get("ops_per_sec"), (int, float)) else None,
        "avg_ms": lat.get("avg_ms"),
        "p50_ms": lat.get("p50_ms"),
        "p95_ms": lat.get("p95_ms"),
        "p99_ms": lat.get("p99_ms"),
        "p999_ms": lat.get("p999_ms"),
        "max_ms": lat.get("max_ms"),
        "latency_samples": lat.get("samples"),
        "process_cpu_user_ms": cpu_u,
        "process_cpu_system_ms": cpu_s,
        "cpu_us_per_op": cpu_us_per_op,
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "dev_writes_completed": disk_delta["writes_completed"],
        "dev_bytes_written": bytes_written,
        "dev_bw_mib_s": dev_bw_mib_s,
        "dev_avg_qd": dev_avg_qd,
        "wal_io_worker_cpu_pct": t_stats.get("wal_io_worker_cpu_pct"),
        "tokio_worker_cpu_sum_pct": t_stats.get("tokio_worker_cpu_sum_pct"),
        "tokio_worker_cpu_max_pct": t_stats.get("tokio_worker_cpu_max_pct"),
        "v8_pitr_archive_cpu_pct": t_stats.get("v8_pitr_archive_cpu_pct"),
        "v8_inc_seal_cpu_pct": t_stats.get("v8_inc_seal_cpu_pct"),
        "extent_lookahead_cpu_pct": t_stats.get("extent_lookahead_cpu_pct"),
        "all_threads_cpu_sum_pct": t_stats.get("all_threads_cpu_sum_pct"),
    }


def execute_run(entry: dict, dev: str) -> dict:
    verify_device_idle(dev)
    run_id = entry["run_id"]
    run_dir = RESULTS_DIR / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    db_dir = DB_ROOT / run_id
    if db_dir.exists():
        shutil.rmtree(db_dir)
    db_dir.mkdir(parents=True, exist_ok=True)

    cmd = command_for_entry(entry, db_dir)
    timeout_s = 240.0 if entry["measurement_secs"] >= 30 else 180.0
    stdout_path = run_dir / "stdout.json"
    stderr_path = run_dir / "stderr.log"

    disk0 = read_disk_stat(dev)
    t0 = time.monotonic()

    def preexec() -> None:
        os.sched_setaffinity(0, set(PIN_CPUS))

    baseline_threads: dict[int, tuple[str, int]] = {}
    last_threads: dict[int, tuple[str, int]] = {}
    with stdout_path.open("w", encoding="utf-8") as out_f, stderr_path.open("w", encoding="utf-8") as err_f:
        proc = subprocess.Popen(
            cmd,
            stdout=out_f,
            stderr=err_f,
            preexec_fn=preexec,
        )
        deadline = t0 + timeout_s
        while True:
            pid_done, status, rusage = os.wait4(proc.pid, os.WNOHANG)
            if pid_done == proc.pid:
                break
            cur_threads = read_proc_stat_threads(proc.pid)
            if cur_threads:
                if not baseline_threads:
                    baseline_threads = cur_threads
                last_threads = cur_threads
            if time.monotonic() > deadline:
                proc.kill()
                _, status, rusage = os.wait4(proc.pid, 0)
                raise RuntimeError(f"Run {run_id} timed out after {timeout_s}s")
            time.sleep(0.25)

    wall_s = time.monotonic() - t0
    disk1 = read_disk_stat(dev)
    rc = os.waitstatus_to_exitcode(status)
    peak_rss_kib = int(rusage.ru_maxrss)

    # Reclaim disk space immediately after telemetry collection
    shutil.rmtree(db_dir, ignore_errors=True)
    disk_delta = {k: int(disk1[k] - disk0[k]) for k in disk0}
    t_stats = summarize_thread_cpu(baseline_threads, last_threads, wall_s)

    if rc != 0:
        err_text = stderr_path.read_text(encoding="utf-8", errors="replace")
        raise RuntimeError(f"Run {run_id} exited with rc={rc}:\n{err_text}")

    parsed = json.loads(stdout_path.read_text(encoding="utf-8"))
    if isinstance(parsed, list) and parsed:
        raw = parsed[0]
    elif isinstance(parsed, dict):
        raw = parsed
    else:
        raise RuntimeError(f"Run {run_id} produced invalid JSON output")
    (run_dir / "result.json").write_text(json.dumps(raw, indent=2) + "\n", encoding="utf-8")

    meta = {
        **entry,
        "rc": rc,
        "wall_s": round(wall_s, 4),
        "peak_rss_kib": peak_rss_kib,
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "disk_delta": disk_delta,
        "thread_cpu": t_stats,
        "cmd": cmd,
    }
    (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    return row_from_saved_run(entry, raw, meta)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sha-a", required=True)
    parser.add_argument("--sha-b", required=True)
    parser.add_argument("--rocksdb-tag", default="v11.14.0")
    parser.add_argument("--rocksdb-sha", default="3f56cbf410d680da46af16e6f19ab10da52be2f5")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()

    if not args.resume and RESULTS_DIR.exists() and any(RESULTS_DIR.iterdir()):
        raise RuntimeError(f"Refusing to overwrite non-empty {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    plan: list[dict] = []
    builds: dict[str, dict] = {}
    rows: list[dict] = []
    runs_started = 0
    failed = False
    error_msg: str | None = None

    try:
        mount_src, dev = detect_single_nvme()
        host_meta = collect_host_metadata(mount_src, dev, args)
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

        builds_path = RESULTS_DIR / "builds.json"
        if args.skip_build:
            if not builds_path.exists():
                raise RuntimeError("--skip-build requires an existing builds.json")
            builds = json.loads(builds_path.read_text(encoding="utf-8"))
        else:
            builds = build_all(args)
        builds_path.write_text(json.dumps(builds, indent=2) + "\n")

        plan = build_plan(args)
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

        for entry in plan:
            runs_started += 1
            run_dir = RESULTS_DIR / "runs" / entry["run_id"]
            res_file = run_dir / "result.json"
            meta_file = run_dir / "run-metadata.json"
            if args.resume and res_file.exists() and meta_file.exists():
                raw = json.loads(res_file.read_text(encoding="utf-8"))
                meta = json.loads(meta_file.read_text(encoding="utf-8"))
                if meta.get("rc") == 0:
                    row = row_from_saved_run(entry, raw, meta)
                    rows.append(row)
                    print(
                        f"[{entry['index']}/{len(plan)}] RESUMED {entry['run_id']} ({entry['arm_name']}) -> tps={row['tps']}",
                        flush=True,
                    )
                    continue
            print(f"[{entry['index']}/{len(plan)}] Running {entry['run_id']} ({entry['arm_name']})...", flush=True)
            row = execute_run(entry, dev)
            rows.append(row)
            print(
                f"  -> tps={row['tps']} p99={row['p99_ms']}ms p999={row['p999_ms']}ms max={row['max_ms']}ms rss={row['peak_rss_mib']}MiB",
                flush=True,
            )

    except Exception as exc:
        failed = True
        error_msg = f"{type(exc).__name__}: {exc}"
        print(f"ERROR: {error_msg}", file=sys.stderr, flush=True)
    finally:
        if rows:
            with (RESULTS_DIR / "runs.csv").open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
                writer.writeheader()
                writer.writerows(rows)

        summary = {
            "complete": (not failed) and len(rows) == len(plan) and len(plan) == 74,
            "planned_runs": len(plan),
            "completed_runs": len(rows),
            "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        }
        (RESULTS_DIR / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")

        remote_exit = {
            "failed": failed,
            "runs_started": runs_started,
            "completed_runs": len(rows),
            "error": error_msg,
            "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        }
        (RESULTS_DIR / "remote-exit.json").write_text(json.dumps(remote_exit, indent=2) + "\n")

    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
