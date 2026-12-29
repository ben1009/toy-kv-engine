#!/usr/bin/env python3
"""RFC 041 L=1/2/4 Z3 scaling, mutex/publication diagnostics, SSD metrics, and perf (68 runs)."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "l4-scaling-z3"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
VALUE_SIZE = 1024
TOKIO_THREADS = 12
MEASUREMENT_SECS = 2
WARMUP_SECS = 0
LATENCY_SAMPLE_EVERY = 10
DIAG_MUTEX_SAMPLE_EVERY = 64
DIAG_PUB_SAMPLE_EVERY = 64

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
EXPECTED_CPUS = frozenset(range(16))

ARMS = {
    "A": {
        "lanes": 1,
        "w_per_lane": 512,
        "w_total": 512,
        "p_total": 4,
        "expected_flags": 1,
        "expected_budget": 5 * SEGMENT_BYTES,
        "toykv_env": {
            "TOYKV_WAL_V8_LANES": "1",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "512",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "4",
        },
    },
    "B": {
        "lanes": 2,
        "w_per_lane": 256,
        "w_total": 512,
        "p_total": 4,
        "expected_flags": 3,
        "expected_budget": 10 * SEGMENT_BYTES,
        "toykv_env": {
            "TOYKV_WAL_V8_LANES": "2",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "256",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "4",
        },
    },
    "C": {
        "lanes": 4,
        "w_per_lane": 128,
        "w_total": 512,
        "p_total": 4,
        "expected_flags": 3,
        "expected_budget": 20 * SEGMENT_BYTES,
        "toykv_env": {
            "TOYKV_WAL_V8_LANES": "4",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "128",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "4",
        },
    },
    "D": {
        "lanes": 4,
        "w_per_lane": 256,
        "w_total": 1024,
        "p_total": 4,
        "expected_flags": 3,
        "expected_budget": 20 * SEGMENT_BYTES,
        "toykv_env": {
            "TOYKV_WAL_V8_LANES": "4",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "256",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "4",
        },
    },
    "E": {
        "lanes": 4,
        "w_per_lane": 256,
        "w_total": 1024,
        "p_total": 6,
        "expected_flags": 3,
        "expected_budget": 20 * SEGMENT_BYTES,
        "toykv_env": {
            "TOYKV_WAL_V8_LANES": "4",
            "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "256",
            "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "6",
        },
    },
}

ROUND_ORDERS = [
    ["A", "B", "C", "D", "E"],
    ["B", "C", "D", "E", "A"],
    ["C", "D", "E", "A", "B"],
    ["D", "E", "A", "B", "C"],
]
CONCURRENCY_LEVELS = [512, 1024, 2048]
DIAG_ARMS = ["A", "B", "C", "D", "E"]
PERF_ARMS = ["B", "C", "E"]

PERF_REPORTS = (
    ("perf-process-self.txt", ["--no-children"]),
    ("perf-process-children.txt", ["--children", "--percent-limit", "0.5"]),
    ("perf-lock-callers.txt", ["--no-children", "-g", "graph,0.5,caller"]),
)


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


def detect_single_nvme() -> tuple[str, str]:
    cp = run_cmd(["findmnt", "-no", "SOURCE", str(MOUNT_POINT)], capture=True)
    mount_src = cp.stdout.strip()
    if not mount_src.startswith("/dev/"):
        raise RuntimeError(f"Unexpected mount source for {MOUNT_POINT}: {mount_src!r}")
    resolved = Path(mount_src).resolve(strict=True)
    dev = resolved.name
    if dev.startswith("md") or dev.startswith("dm-"):
        raise RuntimeError(f"Refusing RAID/DM device {resolved} for single-NVMe benchmark")
    match = re.fullmatch(r"(nvme[0-9]+n[0-9]+)(?:p[0-9]+)?", dev)
    if not match or not (Path("/sys/block") / match[1]).is_dir():
        raise RuntimeError(f"Expected a single NVMe namespace, found {dev!r}")
    fs, opts = run_cmd(
        ["findmnt", "-no", "FSTYPE,OPTIONS", str(MOUNT_POINT)], capture=True
    ).stdout.split()
    if fs != "ext4" or "noatime" not in opts.split(","):
        raise RuntimeError(f"Expected ext4 with noatime, found fstype={fs!r} opts={opts!r}")
    return mount_src, match[1]


def read_diskstats(dev: str) -> dict[str, int]:
    for line in Path("/proc/diskstats").read_text().splitlines():
        parts = line.split()
        if len(parts) >= 14 and parts[2] == dev:
            return {
                "reads_completed": int(parts[3]),
                "sectors_read": int(parts[5]),
                "writes_completed": int(parts[7]),
                "sectors_written": int(parts[9]),
                "io_in_progress": int(parts[11]),
                "io_ms": int(parts[12]),
                "weighted_io_ms": int(parts[13]),
            }
    raise RuntimeError(f"Device {dev} not found in /proc/diskstats")


def diff_diskstats(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    return {k: after[k] - before[k] for k in before}


def compute_ssd_metrics(delta: dict[str, int] | None, dt_s: float | None) -> dict:
    if not delta or dt_s is None or dt_s <= 0.05:
        return {
            "ssd_sample_dt_s": None,
            "ssd_write_mib_s": None,
            "ssd_write_iops": None,
            "ssd_avg_qd": None,
            "ssd_await_ms": None,
            "ssd_util_pct": None,
        }
    writes = delta["writes_completed"]
    sectors = delta["sectors_written"]
    io_ms = delta["io_ms"]
    weighted_ms = delta["weighted_io_ms"]
    dt_ms = dt_s * 1000.0
    return {
        "ssd_sample_dt_s": round(dt_s, 4),
        "ssd_write_mib_s": round((sectors * 512.0) / (1024.0 * 1024.0) / dt_s, 2),
        "ssd_write_iops": round(writes / dt_s, 1),
        "ssd_avg_qd": round(weighted_ms / dt_ms, 3),
        "ssd_await_ms": round(weighted_ms / writes, 3) if writes > 0 else None,
        "ssd_util_pct": round(100.0 * io_ms / dt_ms, 2),
    }


def verify_device_idle(dev: str, *, quiet_s: float = 1.0, timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    prev = read_diskstats(dev)
    quiet_start = None
    while time.time() < deadline:
        time.sleep(0.25)
        cur = read_diskstats(dev)
        if (
            cur["io_in_progress"] == 0
            and cur["writes_completed"] == prev["writes_completed"]
            and cur["reads_completed"] == prev["reads_completed"]
        ):
            if quiet_start is None:
                quiet_start = time.time()
            if time.time() - quiet_start >= quiet_s:
                return
        else:
            quiet_start = None
        prev = cur
    raise RuntimeError(f"Device {dev} did not become idle within {timeout_s}s")


def collect_host_metadata(mount_src: str, dev: str, head_sha: str) -> dict:
    def cmd_out(cmd):
        return run_cmd(cmd, capture=True, check=False).stdout.strip()

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpu_count": os.cpu_count(),
        "cpu_model": cmd_out(
            ["bash", "-c", "lscpu | sed -n 's/^Model name:[[:space:]]*//p' | head -n1"]
        ),
        "mem_total_kib": cmd_out(["bash", "-c", "awk '/MemTotal/ {print $2}' /proc/meminfo"]),
        "mount_point": str(MOUNT_POINT),
        "mount_source": mount_src,
        "block_device": dev,
        "mount_opts": cmd_out(["findmnt", "-no", "SOURCE,FSTYPE,OPTIONS", str(MOUNT_POINT)]),
        "head_sha": head_sha,
        "source_patch_sha256": None,
        "rustc_version": cmd_out(["rustc", "--version"]),
        "cargo_version": cmd_out(["cargo", "--version"]),
    }


def prepare_checkout(repo_dir: Path, sha: str, cargo_env: dict[str, str]) -> None:
    if not (repo_dir / ".git").exists():
        run_cmd(["git", "clone", "https://github.com/ben1009/toy-kv-engine.git", str(repo_dir)])
    run_cmd(["git", "-C", str(repo_dir), "fetch", "origin", sha], check=False)
    run_cmd(["git", "-C", str(repo_dir), "checkout", "--detach", sha])
    head = run_cmd(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], capture=True).stdout.strip()
    if head != sha:
        raise RuntimeError(f"HEAD mismatch: got {head}, expected {sha}")
    dirty = run_cmd(
        ["git", "-C", str(repo_dir), "status", "--porcelain", "--untracked-files=all"],
        capture=True,
    ).stdout.strip()
    if dirty:
        raise RuntimeError(f"Dirty checkout: {repo_dir}")


def build_binary(
    repo_dir: Path,
    sha: str,
    label: str,
    feature_args: list[str],
    target_dir: Path,
    cargo_env: dict[str, str],
) -> tuple[Path, str, float]:
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    bin_path = BIN_DIR / f"write-perf-{label}-{sha[:8]}"
    t0 = time.time()
    print(f"Building {bin_path.name} ({' '.join(feature_args)} --locked --release)...", flush=True)
    run_cmd(
        [
            "cargo",
            "build",
            "--locked",
            "--release",
            *feature_args,
            "--bin",
            "write-perf",
        ],
        cwd=repo_dir,
        env={**cargo_env, "CARGO_TARGET_DIR": str(target_dir)},
    )
    shutil.copy2(target_dir / "release" / "write-perf", bin_path)
    build_s = round(time.time() - t0, 2)
    digest = sha256_file(bin_path)
    print(f"Built {bin_path.name} in {build_s}s (sha256={digest[:12]})", flush=True)
    return bin_path, digest, build_s


def proc_alive_not_zombie(pid: int) -> bool:
    try:
        return os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None
    except ChildProcessError:
        return False


def snapshot_proc_threads(pid: int):
    ts = time.monotonic()
    out = {}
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
            out[tid] = (comm, int(fields[11]) + int(fields[12]))
        except (OSError, ValueError, IndexError):
            continue
    return ts, out


def compute_thread_stats(s0, s1) -> dict:
    t0, d0 = s0
    t1, d1 = s1
    dt = t1 - t0
    if dt <= 0.05 or not d0 or not d1:
        return {"sample_ok": False, "sample_dt_s": round(dt, 4), "cpu_sample_incomplete": True}
    wal_worker_pct = 0.0
    wal_worker_pcts = []
    tokio_pcts = []
    total_pct = 0.0
    per_tid = []
    for tid, (comm, ticks1) in d1.items():
        ticks0 = d0[tid][1] if tid in d0 else 0
        dticks = ticks1 - ticks0
        if dticks < 0:
            continue
        pct = 100.0 * (dticks / (CLK_TCK * dt))
        total_pct += pct
        if "wal-io-worker" in comm:
            wal_worker_pct += pct
            wal_worker_pcts.append(round(pct, 2))
        elif any(comm.startswith(p) for p in TOKIO_PREFIXES):
            tokio_pcts.append(pct)
        if pct >= 1.0:
            per_tid.append({"tid": tid, "comm": comm, "cpu_pct": round(pct, 2)})
    per_tid.sort(key=lambda x: x["cpu_pct"], reverse=True)
    exited = [(tid, comm) for tid, (comm, _) in d0.items() if tid not in d1]
    exited_wal_worker_count = sum(1 for _, comm in exited if "wal-io-worker" in comm)
    return {
        "sample_ok": True,
        "sample_dt_s": round(dt, 4),
        "wal_io_worker_cpu_pct": round(wal_worker_pct, 2),
        "wal_io_worker_count": len(wal_worker_pcts),
        "wal_io_worker_cpu_per_thread_pct": sorted(wal_worker_pcts, reverse=True),
        "tokio_worker_cpu_sum_pct": round(sum(tokio_pcts), 2),
        "tokio_worker_cpu_max_pct": round(max(tokio_pcts), 2) if tokio_pcts else 0.0,
        "tokio_worker_count": len(tokio_pcts),
        "all_threads_cpu_sum_pct": round(total_pct, 2),
        "exited_thread_count": len(exited),
        "exited_wal_io_worker_count": exited_wal_worker_count,
        "cpu_sample_incomplete": len(exited) > 0 or len(wal_worker_pcts) == 0,
        "top_threads": per_tid[:12],
    }


def pin_cpus() -> list[int]:
    os.sched_setaffinity(0, EXPECTED_CPUS)
    actual = os.sched_getaffinity(0)
    if actual != EXPECTED_CPUS:
        raise RuntimeError(
            f"Unexpected CPU affinity: expected {sorted(EXPECTED_CPUS)}, got {sorted(actual)}"
        )
    return sorted(actual)


def run_cmd_with_rusage(
    cmd,
    *,
    env,
    dev: str,
    stdout_path: Path,
    stderr_path: Path,
    sample_start_s: float,
    sample_end_s: float,
    perf_attach=None,
):
    t_start = time.monotonic()
    perf_rc = None
    win_ds0 = win_ds1 = None
    win_t0 = win_t1 = None
    with stdout_path.open("w") as out_f, stderr_path.open("w") as err_f:
        proc = subprocess.Popen(cmd, env=env, stdout=out_f, stderr=err_f, preexec_fn=pin_cpus)
        s0 = s1 = None
        if perf_attach is None:
            while proc_alive_not_zombie(proc.pid):
                now = time.monotonic()
                if s0 is None and now >= t_start + sample_start_s:
                    cand = snapshot_proc_threads(proc.pid)
                    if cand[1]:
                        s0 = cand
                        win_t0 = time.monotonic()
                        win_ds0 = read_diskstats(dev)
                elif s0 is not None and now >= t_start + sample_end_s:
                    cand = snapshot_proc_threads(proc.pid)
                    if cand[1]:
                        s1 = cand
                        win_t1 = time.monotonic()
                        win_ds1 = read_diskstats(dev)
                    break
                time.sleep(0.05)
        else:
            perf_prefix, perf_data_path, perf_log_path, delay_s, dur_s = perf_attach
            time.sleep(delay_s)
            if proc_alive_not_zombie(proc.pid):
                win_t0 = time.monotonic()
                win_ds0 = read_diskstats(dev)
                with perf_data_path.open("wb") as pdata_f, perf_log_path.open("w") as plog_f:
                    rec = subprocess.Popen(
                        [
                            *perf_prefix,
                            "perf",
                            "record",
                            "-e",
                            "cpu-clock:u",
                            "-F",
                            "397",
                            "--call-graph",
                            "dwarf,8192",
                            "-o",
                            "-",
                            "-p",
                            str(proc.pid),
                            "--",
                            "sleep",
                            str(dur_s),
                        ],
                        stdout=pdata_f,
                        stderr=plog_f,
                    )
                    perf_rc = rec.wait(timeout=30)
                win_t1 = time.monotonic()
                win_ds1 = read_diskstats(dev)
        t_stats = (
            compute_thread_stats(s0, s1)
            if (perf_attach is None and s0 is not None and s1 is not None)
            else {"sample_ok": False, "cpu_sample_incomplete": True}
        )
        win_delta = (
            diff_diskstats(win_ds0, win_ds1)
            if (win_ds0 is not None and win_ds1 is not None)
            else None
        )
        win_dt_s = (win_t1 - win_t0) if (win_t0 is not None and win_t1 is not None) else None
        _, status, rusage = os.wait4(proc.pid, 0)
        rc = os.waitstatus_to_exitcode(status)
    return (
        rc,
        int(rusage.ru_maxrss),
        round(time.monotonic() - t_start, 4),
        t_stats,
        win_delta,
        win_dt_s,
        perf_rc,
    )


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    if start < 0:
        raise RuntimeError(f"No JSON object found in stdout: {text[-400:]!r}")
    return json.loads(text[start:])


def probe_perf_prefix() -> list[str] | None:
    if not shutil.which("perf"):
        return None
    for prefix in ([], ["sudo", "-n"]):
        with tempfile.TemporaryDirectory(prefix="l4-perf-probe-", dir="/tmp") as td:
            data = Path(td) / "probe.data"
            with data.open("wb") as out_f:
                cp = subprocess.run(
                    [
                        *prefix,
                        "perf",
                        "record",
                        "-e",
                        "cpu-clock:u",
                        "-F",
                        "397",
                        "--call-graph",
                        "dwarf,8192",
                        "-o",
                        "-",
                        "--",
                        "python3",
                        "-c",
                        "x=0\nfor i in range(500000):\n x+=i",
                    ],
                    stdout=out_f,
                    stderr=subprocess.PIPE,
                )
            if cp.returncode == 0 and data.exists() and data.stat().st_size > 0:
                return prefix
    return None


def make_plan_entry(idx: int, suite: str, round_idx: int, conc: int, arm: str, build: str) -> dict:
    spec = ARMS[arm]
    prefix = "rel" if suite == "release" else suite
    run_id = (
        f"{prefix}_r{round_idx}_c{conc}_{arm}" if suite == "release" else f"{prefix}_c{conc}_{arm}"
    )
    return {
        "index": idx,
        "run_id": run_id,
        "suite": suite,
        "round": round_idx,
        "cell": f"c{conc}",
        "writers": conc,
        "arm": arm,
        "build": build,
        "lanes": spec["lanes"],
        "w_per_lane": spec["w_per_lane"],
        "w_total": spec["w_total"],
        "p_total": spec["p_total"],
        "expected_flags": spec["expected_flags"],
        "expected_budget": spec["expected_budget"],
        "value_size": VALUE_SIZE,
        "tokio_threads": TOKIO_THREADS,
        "segment_bytes": SEGMENT_BYTES,
        "target_sst_size": TARGET_SST_SIZE,
        "warmup_secs": WARMUP_SECS,
        "measurement_secs": MEASUREMENT_SECS,
        "toykv_env": dict(spec["toykv_env"]),
    }


def build_plan() -> list[dict]:
    plan: list[dict] = []
    idx = 0
    for round_idx, order in enumerate(ROUND_ORDERS, start=1):
        for conc in CONCURRENCY_LEVELS:
            for arm in order:
                idx += 1
                plan.append(make_plan_entry(idx, "release", round_idx, conc, arm, "release"))
    for arm in DIAG_ARMS:
        idx += 1
        plan.append(make_plan_entry(idx, "diag", 1, 1024, arm, "diag"))
    for arm in PERF_ARMS:
        idx += 1
        plan.append(make_plan_entry(idx, "perf", 1, 1024, arm, "release"))
    return plan


def scan_wal_files(db_dir: Path) -> list[dict]:
    workload_dir = db_dir / "wal_async_point"
    scan_dir = workload_dir if workload_dir.is_dir() else db_dir
    if not scan_dir.is_dir():
        return []
    return sorted(
        [
            {"name": p.name, "size": p.stat().st_size}
            for p in scan_dir.iterdir()
            if p.is_file() and p.name.endswith(".wal")
        ],
        key=lambda x: x["name"],
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--head-sha", required=True)
    args = parser.parse_args()
    head_sha = args.head_sha.strip()
    if not re.fullmatch(r"[0-9a-f]{40}", head_sha):
        raise RuntimeError(f"Expected 40-char lowercase head SHA, got {head_sha!r}")

    effective_cpus = pin_cpus()
    mount_src, dev = detect_single_nvme()
    if RESULTS_DIR.exists():
        shutil.rmtree(RESULTS_DIR)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / "runs").mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    cargo_env = dict(os.environ)
    cargo_bin = str(Path.home() / ".cargo" / "bin")
    if cargo_bin not in cargo_env.get("PATH", ""):
        cargo_env["PATH"] = f"{cargo_bin}:{cargo_env.get('PATH', '')}"

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")
    host_meta = collect_host_metadata(mount_src, dev, head_sha)
    perf_prefix = probe_perf_prefix()
    host_meta["perf_available"] = perf_prefix is not None
    host_meta["perf_prefix"] = perf_prefix
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    runs_started = 0
    runs_completed = 0
    failed = False
    error_message = None
    rows: list[dict] = []

    try:
        repo_dir = WORK_DIR / "repo"
        prepare_checkout(repo_dir, head_sha, cargo_env)
        builds = {}
        for label, feature_args in (
            ("release", ["--no-default-features"]),
            ("diag", ["--features", "bench"]),
        ):
            target_dir = WORK_DIR / f"target-{label}"
            bpath, bsha, build_secs = build_binary(
                repo_dir, head_sha, label, feature_args, target_dir, cargo_env
            )
            builds[label] = {
                "sha": head_sha,
                "path": str(bpath),
                "sha256": bsha,
                "build_secs": build_secs,
                "feature_args": feature_args,
                "source_patch_sha256": None,
            }
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

        base_env = {k: v for k, v in cargo_env.items() if not k.startswith("TOYKV_")}
        for entry in plan:
            run_id = entry["run_id"]
            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            repo_pitr_dir = db_dir.with_suffix(".pitr-repository")
            for p in (db_dir, repo_pitr_dir):
                if p.exists():
                    shutil.rmtree(p)
            db_dir.mkdir(parents=True, exist_ok=True)

            binfo = builds[entry["build"]]
            cmd = [
                binfo["path"],
                "--path",
                str(db_dir),
                "--no-cleanup",
                "--threads",
                str(entry["writers"]),
                "--value-size",
                str(entry["value_size"]),
                "--pitr",
                "--pitr-format",
                "v8",
                "--wal",
                "--wal-io-mode",
                "parallel",
                "--compaction",
                "none",
                "--memtable-limit",
                "8",
                "--pitr-max-segment-bytes",
                str(entry["segment_bytes"]),
                "--target-sst-size",
                str(entry["target_sst_size"]),
                "--latency-sample-every",
                str(LATENCY_SAMPLE_EVERY),
                "--output",
                "json",
                "--bench",
                "wal_async_point",
                "--tokio-threads",
                str(entry["tokio_threads"]),
                "--timed-steady",
                "--warmup-secs",
                str(entry["warmup_secs"]),
                "--measurement-secs",
                str(entry["measurement_secs"]),
            ]
            is_diag = entry["suite"] == "diag"
            if is_diag:
                cmd.extend(
                    [
                        "--profile",
                        "--mutex-lock-sample-every",
                        str(DIAG_MUTEX_SAMPLE_EVERY),
                        "--mvcc-publication-sample-every",
                        str(DIAG_PUB_SAMPLE_EVERY),
                    ]
                )

            perf_root = None
            perf_attach = None
            is_perf = entry["suite"] == "perf"
            if is_perf and perf_prefix is not None:
                perf_root = Path(tempfile.mkdtemp(prefix="l4-perf-", dir="/tmp"))
                perf_attach = (
                    perf_prefix,
                    perf_root / "perf.data",
                    run_dir / "perf.log",
                    0.25,
                    1.4,
                )

            os.sync()
            verify_device_idle(dev)
            ds_before = read_diskstats(dev)
            runs_started += 1
            print(
                f"[{entry['index']}/{len(plan)}] Starting {run_id} "
                f"(build={entry['build']} env={entry['toykv_env']})...",
                flush=True,
            )
            rc, peak_rss_kib, wall_s, t_stats, win_delta, win_dt_s, perf_rc = run_cmd_with_rusage(
                cmd,
                env={**base_env, **entry["toykv_env"]},
                dev=dev,
                stdout_path=run_dir / "stdout.json",
                stderr_path=run_dir / "stderr.log",
                sample_start_s=0.25,
                sample_end_s=1.85,
                perf_attach=perf_attach,
            )
            ds_after = read_diskstats(dev)
            disk_delta = diff_diskstats(ds_before, ds_after)
            ssd_window = compute_ssd_metrics(win_delta, win_dt_s)

            wal_files = scan_wal_files(db_dir)
            (run_dir / "wal-files.json").write_text(json.dumps(wal_files, indent=2) + "\n")

            for p in (db_dir, repo_pitr_dir):
                if p.exists():
                    shutil.rmtree(p, ignore_errors=True)

            perf_report_sizes: dict[str, int] = {}
            perf_report_rcs: dict[str, int] = {}
            perf_ok = not is_perf
            if is_perf and perf_root is not None:
                pdata = perf_root / "perf.data"
                pdata_has_bytes = pdata.exists() and pdata.stat().st_size > 0
                if perf_rc == 0 and pdata_has_bytes:
                    for fname, extra_args in PERF_REPORTS:
                        out_rep = run_dir / fname
                        with out_rep.open("w") as rep_f, (run_dir / "perf-report.stderr").open(
                            "a"
                        ) as rep_err_f:
                            rr = subprocess.run(
                                [
                                    "perf",
                                    "report",
                                    "--stdio",
                                    *extra_args,
                                    "--demangle",
                                    "-i",
                                    str(pdata),
                                ],
                                stdout=rep_f,
                                stderr=rep_err_f,
                                check=False,
                            )
                        final_rc = rr.returncode
                        if final_rc != 0 or out_rep.stat().st_size == 0:
                            with out_rep.open("w") as rep_f, (
                                run_dir / "perf-report.stderr"
                            ).open("a") as rep_err_f:
                                rr2 = subprocess.run(
                                    [
                                        *perf_prefix,
                                        "perf",
                                        "report",
                                        "-f",
                                        "--stdio",
                                        *extra_args,
                                        "--demangle",
                                        "-i",
                                        str(pdata),
                                    ],
                                    stdout=rep_f,
                                    stderr=rep_err_f,
                                    check=False,
                                )
                            final_rc = rr2.returncode
                        perf_report_rcs[fname] = final_rc
                        perf_report_sizes[fname] = out_rep.stat().st_size if out_rep.exists() else 0
                    perf_ok = all(
                        perf_report_rcs.get(fname) == 0 and perf_report_sizes.get(fname, 0) > 0
                        for fname, _ in PERF_REPORTS
                    )
                shutil.rmtree(perf_root, ignore_errors=True)

            if rc != 0:
                stderr_tail = (run_dir / "stderr.log").read_text(errors="replace")[-800:]
                raise RuntimeError(f"Run {run_id} failed with rc={rc}: {stderr_tail}")

            stdout_txt = (run_dir / "stdout.json").read_text()
            result = extract_json_stdout(stdout_txt)
            (run_dir / "result.json").write_text(json.dumps(result, indent=2) + "\n")

            params = result.get("params", {})
            res = result.get("result", {})
            lat = result.get("latency", {})

            if params.get("v8_data_backend") != "worker":
                raise RuntimeError(
                    f"{run_id}: expected v8_data_backend='worker', got {params.get('v8_data_backend')!r}"
                )
            if params.get("v8_native_prep_permits") != entry["p_total"]:
                raise RuntimeError(
                    f"{run_id}: expected v8_native_prep_permits={entry['p_total']}, got {params.get('v8_native_prep_permits')!r}"
                )
            if params.get("v8_max_inflight_tickets") != entry["w_per_lane"]:
                raise RuntimeError(
                    f"{run_id}: expected v8_max_inflight_tickets={entry['w_per_lane']}, got {params.get('v8_max_inflight_tickets')!r}"
                )
            if params.get("v8_header_flags") != entry["expected_flags"]:
                raise RuntimeError(
                    f"{run_id}: expected v8_header_flags={entry['expected_flags']}, got {params.get('v8_header_flags')!r}"
                )
            if params.get("pitr_wal_lane_count") != entry["lanes"]:
                raise RuntimeError(
                    f"{run_id}: expected pitr_wal_lane_count={entry['lanes']}, got {params.get('pitr_wal_lane_count')!r}"
                )
            if params.get("pitr_max_segment_bytes") != entry["segment_bytes"]:
                raise RuntimeError(
                    f"{run_id}: expected pitr_max_segment_bytes={entry['segment_bytes']}, got {params.get('pitr_max_segment_bytes')!r}"
                )
            if params.get("pitr_max_unarchived_bytes") != entry["expected_budget"]:
                raise RuntimeError(
                    f"{run_id}: expected pitr_max_unarchived_bytes={entry['expected_budget']}, got {params.get('pitr_max_unarchived_bytes')!r}"
                )

            ops = res.get("ops") or 0
            cpu_ms = (res.get("process_cpu_user_ms") or 0.0) + (
                res.get("process_cpu_system_ms") or 0.0
            )
            cpu_us_per_op = (cpu_ms * 1000.0 / ops) if ops > 0 else None

            meta = {
                "run_id": run_id,
                "suite": entry["suite"],
                "round": entry["round"],
                "cell": entry["cell"],
                "writers": entry["writers"],
                "arm": entry["arm"],
                "build": entry["build"],
                "lanes": entry["lanes"],
                "w_per_lane": entry["w_per_lane"],
                "w_total": entry["w_total"],
                "p_total": entry["p_total"],
                "expected_flags": entry["expected_flags"],
                "expected_budget": entry["expected_budget"],
                "cmd": cmd,
                "binary_sha256": binfo["sha256"],
                "source_sha": binfo["sha"],
                "rc": rc,
                "perf_rc": perf_rc,
                "perf_ok": perf_ok,
                "perf_report_rcs": perf_report_rcs,
                "perf_report_sizes": perf_report_sizes,
                "wall_s": wall_s,
                "peak_rss_kib": peak_rss_kib,
                "effective_cpus": effective_cpus,
                "diskstats_before": ds_before,
                "diskstats_after": ds_after,
                "diskstats_delta": disk_delta,
                "diskstats_window_delta": win_delta,
                "ssd_window_metrics": ssd_window,
                "thread_stats": t_stats,
                "toykv_env": entry["toykv_env"],
                "wal_file_count": len(wal_files),
                "wal_files": wal_files,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

            row = {
                "run_id": run_id,
                "suite": entry["suite"],
                "round": entry["round"],
                "cell": entry["cell"],
                "writers": entry["writers"],
                "arm": entry["arm"],
                "build": entry["build"],
                "lanes": entry["lanes"],
                "w_per_lane": entry["w_per_lane"],
                "w_total": entry["w_total"],
                "p_total": entry["p_total"],
                "v8_header_flags": params.get("v8_header_flags"),
                "v8_data_backend": params.get("v8_data_backend"),
                "pitr_max_unarchived_bytes": params.get("pitr_max_unarchived_bytes"),
                "ops": ops,
                "ops_per_sec": round(res.get("ops_per_sec") or 0.0, 2),
                "p50_ms": lat.get("p50_ms"),
                "p95_ms": lat.get("p95_ms"),
                "p99_ms": lat.get("p99_ms"),
                "p999_ms": lat.get("p999_ms"),
                "max_ms": lat.get("max_ms"),
                "process_cpu_us_per_op": round(cpu_us_per_op, 3) if cpu_us_per_op is not None else "",
                "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
                "wal_io_worker_cpu_pct": t_stats.get("wal_io_worker_cpu_pct", ""),
                "wal_io_worker_count": t_stats.get("wal_io_worker_count", ""),
                "tokio_worker_cpu_sum_pct": t_stats.get("tokio_worker_cpu_sum_pct", ""),
                "all_threads_cpu_sum_pct": t_stats.get("all_threads_cpu_sum_pct", ""),
                "cpu_sample_incomplete": t_stats.get("cpu_sample_incomplete", True),
                "ssd_write_mib_s": ssd_window["ssd_write_mib_s"],
                "ssd_write_iops": ssd_window["ssd_write_iops"],
                "ssd_avg_qd": ssd_window["ssd_avg_qd"],
                "ssd_await_ms": ssd_window["ssd_await_ms"],
                "ssd_util_pct": ssd_window["ssd_util_pct"],
                "wal_rotation_retry_count": res.get("wal_rotation_retry_count", 0),
                "pitr_barrier_retry_count": res.get("pitr_barrier_retry_count", 0),
                "wal_file_count": len(wal_files),
                "perf_ok": perf_ok,
            }
            rows.append(row)
            if is_perf and not perf_ok:
                failed = True
                error_message = f"Perf capture failed for {run_id} (perf_rc={perf_rc}, report_rcs={perf_report_rcs})"
                print(f"  -> PERF FAILED: {error_message}", flush=True)
            else:
                runs_completed += 1
                print(
                    f"  -> OK TPS={row['ops_per_sec']:,.1f} P99={row['p99_ms']}ms P99.9={row['p999_ms']}ms "
                    f"RSS={row['peak_rss_mib']}MiB workers={row['wal_io_worker_count']}({row['wal_io_worker_cpu_pct']}%) "
                    f"ssd={row['ssd_write_mib_s']}MiB/s qd={row['ssd_avg_qd']} wals={len(wal_files)}",
                    flush=True,
                )

        if rows:
            with (RESULTS_DIR / "runs.csv").open("w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
                writer.writeheader()
                writer.writerows(rows)

    except Exception as exc:
        failed = True
        error_message = f"{type(exc).__name__}: {exc}"
        print(f"ERROR: {error_message}", flush=True)

    summary = {
        "complete": (not failed and runs_completed == len(plan)),
        "planned_runs": len(plan),
        "completed_runs": runs_completed,
        "head_sha": head_sha,
        "source_patch_sha256": None,
        "error": error_message,
    }
    (RESULTS_DIR / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    remote_exit = {
        "failed": failed,
        "runs_started": runs_started,
        "runs_completed": runs_completed,
        "error": error_message,
    }
    (RESULTS_DIR / "remote-exit.json").write_text(json.dumps(remote_exit, indent=2) + "\n")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
