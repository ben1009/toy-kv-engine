#!/usr/bin/env python3
"""Same-host Z3 Dual-SSD A/B verification for PR #989 (compaction sync + hash outside state_lock).

Compares two commits on the same z3-highmem-16-highlssd host with identical CLI patch:
- base: pre-PR #989 main (84656fa8)
- cand: merged PR #989 main (passed via --cand-sha)

Builds 4 binaries (reusing target/ deps):
- base_release, cand_release: --no-default-features (Phases 1 & 2, 18 uninstrumented runs)
- base_bench,   cand_bench:   --no-default-features --features bench (Phase 3, 6 diagnostic runs)

Plan (24 runs total, 4L2W, W/lane=256, P=4, tokio=10, C=1024, 1 KiB, H4 off):
- Phase 1 (6 Release runs, 3s+20s):  A (64m/32m/m4/2g/lev)
- Phase 2 (12 Release runs, 3s+45s): C_ext (512m/256m/m8/16g/lev), D_ext (1g/2g/m8/20g/lev)
- Phase 3 (6 bench runs, 3s+20s):    F_diag (A config with PR #987 lock holder attribution)
Each phase alternates (base, cand) across rounds: r1=(base,cand), r2=(cand,base), r3=(base,cand).
"""

from __future__ import annotations

import argparse
import csv
import errno
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

EXPECTED_MACHINE_TYPE = "z3-highmem-16-highlssd"
EXPECTED_CPUS = frozenset(range(16))
EXPECTED_FLAGS = 3  # PACKED_DATA | MULTI_LANE

FIO_MIN_BW_MIB_S = 1000.0
FIO_MAX_FSYNC_MEAN_US = 40.0
FIO_MAX_BW_DIFF_RATIO = 0.15

SSD0_MOUNT = Path("/mnt/ssd0")
SSD1_MOUNT = Path("/mnt/ssd1")

BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_MAIN = BOOT_WORK_DIR / "repo-main"
RESULTS_DIR = Path.home() / "bench-results" / "z3-compaction-lock-ab"

REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"

MIB = 1024 * 1024
GIB = 1024 * MIB

VALUE_SIZE = 1024
LOGICAL_BYTES_PER_OP = 21 + VALUE_SIZE
LANES = 4
WORKERS = 2
W_PER_LANE = 256
P_GLOBAL = 4
TOKIO_THREADS = 10
CLIENTS = 1024

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")

ARMS = {
    "A": {
        "label": "64m_32m_m4_2g_lev",
        "segment_bytes": 64 * MIB,
        "target_sst_size": 32 * MIB,
        "memtable_limit": 4,
        "spool_bytes": 2 * GIB,
        "compaction": "leveled",
        "archive_disk": "ssd1",
        "warmup_secs": 3,
        "measure_secs": 20,
        "latency_sample_every": 16,
    },
    "C_ext": {
        "label": "512m_256m_m8_16g_lev_45s",
        "segment_bytes": 512 * MIB,
        "target_sst_size": 256 * MIB,
        "memtable_limit": 8,
        "spool_bytes": 16 * GIB,
        "compaction": "leveled",
        "archive_disk": "ssd1",
        "warmup_secs": 3,
        "measure_secs": 45,
        "latency_sample_every": 16,
    },
    "D_ext": {
        "label": "1g_2g_m8_20g_lev_45s",
        "segment_bytes": 1 * GIB,
        "target_sst_size": 2 * GIB,
        "memtable_limit": 8,
        "spool_bytes": 20 * GIB,
        "compaction": "leveled",
        "archive_disk": "ssd1",
        "warmup_secs": 3,
        "measure_secs": 45,
        "latency_sample_every": 16,
    },
    "F_diag": {
        "label": "64m_32m_m4_2g_lev_lockdiag",
        "segment_bytes": 64 * MIB,
        "target_sst_size": 32 * MIB,
        "memtable_limit": 4,
        "spool_bytes": 2 * GIB,
        "compaction": "leveled",
        "archive_disk": "ssd1",
        "warmup_secs": 3,
        "measure_secs": 20,
        "latency_sample_every": 16,
    },
}

ROUND_VARIANT_ORDERS = (
    (1, ("base", "cand")),
    (2, ("cand", "base")),
    (3, ("base", "cand")),
)

STALL_PHASE_FIELDS = (
    "pitr_barrier_lock_wait",
    "pitr_archive_lock_wait",
    "pitr_sync_archive_under_barrier",
    "pitr_admission_stopped",
    "pitr_stop_admission_capture",
    "pitr_reconcile_before_seal",
    "v8_seal_sync_wal",
    "v8_seal_persist_active_boundary",
    "v8_seal_wait_segments_lock",
    "v8_seal_wait_state_lock",
    "v8_seal_wait_active_memtable_lock",
    "v8_seal_prepare",
    "v8_seal_read_and_hash",
    "v8_seal_stage_sidecar",
    "v8_seal_persist_started",
    "v8_seal_install_sidecar",
    "v8_seal_truncate_sync_wal",
    "v8_seal_publish_sidecar",
    "v8_seal_persist_sealed",
    "v8_seal_install_successor",
    "v8_seal_create_successor_wal",
    "v8_seal_start_successor_workers",
    "v8_seal_persist_new_memtable",
    "v8_seal_total",
    "pitr_archive_total",
    "archive_read_source",
    "archive_verify_objects",
    "archive_stage_and_sync",
    "flush_wait_state_lock",
    "flush_wait_flush_lock",
    "flush_build_sst",
    "flush_manifest_and_publish",
    "flush_total",
    "flush_pitr_reclaim",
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


def gcp_metadata(path: str) -> str:
    req = urllib.request.Request(
        f"http://metadata.google.internal/computeMetadata/v1/{path}",
        headers={"Metadata-Flavor": "Google"},
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.read().decode("utf-8").strip()


def read_cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return "unknown"


def verify_mount(mount: Path) -> tuple[str, str, int]:
    src = run_cmd(["findmnt", "-no", "SOURCE", str(mount)], capture=True).stdout.strip()
    fs, opts = run_cmd(["findmnt", "-no", "FSTYPE,OPTIONS", str(mount)], capture=True).stdout.split()
    if fs != "ext4" or "noatime" not in opts.split(","):
        raise RuntimeError(f"Expected ext4 rw,noatime at {mount}, got {fs} {opts}")
    resolved = Path(src).resolve(strict=True).name
    match = re.fullmatch(r"(nvme[0-9]+n[0-9]+)(?:p[0-9]+)?", resolved)
    if not match or not (Path("/sys/block") / match[1]).is_dir():
        raise RuntimeError(f"Expected single NVMe device at {mount}, got {resolved}")
    return src, match[1], mount.stat().st_dev


def read_all_diskstats(devs: list[str]) -> dict[str, dict[str, int]]:
    wanted = set(devs)
    out: dict[str, dict[str, int]] = {}
    for line in Path("/proc/diskstats").read_text().splitlines():
        parts = line.split()
        if len(parts) >= 14 and parts[2] in wanted:
            out[parts[2]] = {
                "reads_completed": int(parts[3]),
                "sectors_read": int(parts[5]),
                "read_ticks": int(parts[6]),
                "writes_completed": int(parts[7]),
                "sectors_written": int(parts[9]),
                "write_ticks": int(parts[10]),
                "io_in_progress": int(parts[11]),
                "io_ms": int(parts[12]),
                "weighted_io_ms": int(parts[13]),
                "flushes_completed": int(parts[18]) if len(parts) >= 20 else 0,
                "flush_ticks": int(parts[19]) if len(parts) >= 20 else 0,
            }
    missing = wanted - set(out)
    if missing:
        raise RuntimeError(f"Missing devices in /proc/diskstats: {sorted(missing)}")
    return out


def diff_diskstats(before: dict, after: dict) -> dict:
    return {dev: {k: after[dev][k] - before[dev][k] for k in before[dev]} for dev in before}


def device_metrics(delta: dict[str, int], dt_s: float) -> dict:
    dt_ms = dt_s * 1000.0
    writes = delta["writes_completed"]
    flushes = delta["flushes_completed"]
    return {
        "write_mib_s": round((delta["sectors_written"] * 512.0) / (1024.0 * 1024.0) / dt_s, 2),
        "write_iops": round(writes / dt_s, 1),
        "avg_qd": round(delta["weighted_io_ms"] / dt_ms, 3),
        "write_await_ms": round(delta["write_ticks"] / writes, 3) if writes > 0 else None,
        "flush_iops": round(flushes / dt_s, 1),
        "util_pct": round(100.0 * delta["io_ms"] / dt_ms, 2),
    }


def wait_idle(devs: list[str], quiet_s: float = 0.75, timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    prev = read_all_diskstats(devs)
    quiet_start = None
    while time.time() < deadline:
        time.sleep(0.25)
        cur = read_all_diskstats(devs)
        idle = all(
            cur[d]["io_in_progress"] == 0
            and cur[d]["writes_completed"] == prev[d]["writes_completed"]
            and cur[d]["reads_completed"] == prev[d]["reads_completed"]
            for d in devs
        )
        if idle:
            quiet_start = quiet_start or time.time()
            if time.time() - quiet_start >= quiet_s:
                return
        else:
            quiet_start = None
        prev = cur
    raise RuntimeError(f"Devices {devs} did not settle idle within {timeout_s}s")


def read_proc_ticks(pid: int) -> int | None:
    try:
        stat_text = Path(f"/proc/{pid}/stat").read_text()
        rest = stat_text.rsplit(")", 1)[1].split()
        return int(rest[11]) + int(rest[12])
    except (OSError, IndexError, ValueError):
        return None


def read_thread_ticks(pid: int) -> dict[int, tuple[str, int]]:
    out: dict[int, tuple[str, int]] = {}
    task_dir = Path(f"/proc/{pid}/task")
    if not task_dir.is_dir():
        return out
    for entry in task_dir.iterdir():
        try:
            comm = (entry / "comm").read_text().strip()
            stat_text = (entry / "stat").read_text()
            rest = stat_text.rsplit(")", 1)[1].split()
            ticks = int(rest[11]) + int(rest[12])
            out[int(entry.name)] = (comm, ticks)
        except (OSError, IndexError, ValueError):
            continue
    return out


def count_threads(snap: dict[int, tuple[str, int]]) -> tuple[int, int]:
    workers = sum(1 for comm, _ in snap.values() if "wal-io-worker" in comm)
    tokios = sum(1 for comm, _ in snap.values() if any(comm.startswith(p) for p in TOKIO_PREFIXES))
    return workers, tokios


def classify_comm(comm: str) -> str:
    if "wal-io-worker" in comm:
        return "worker"
    if any(comm.startswith(p) for p in TOKIO_PREFIXES):
        return "tokio"
    if comm.startswith("v8-inc-"):
        return "inc_seal"
    return "other"


def read_rss_mib(pid: int) -> float:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return 0.0


def wait4_with_timeout(proc: subprocess.Popen, timeout_s: float) -> tuple[int, int]:
    deadline = time.monotonic() + timeout_s
    killed = False
    while True:
        try:
            pid, status, rusage = os.wait4(proc.pid, os.WNOHANG)
        except ChildProcessError:
            return proc.returncode if proc.returncode is not None else -1, 0
        if pid == proc.pid:
            if os.WIFEXITED(status):
                rc = os.WEXITSTATUS(status)
            elif os.WIFSIGNALED(status):
                rc = -os.WTERMSIG(status)
            else:
                rc = status
            proc.returncode = rc
            return rc, int(rusage.ru_maxrss)
        if time.monotonic() >= deadline:
            if not killed:
                try:
                    proc.terminate()
                except OSError:
                    pass
                killed = True
                deadline = time.monotonic() + 10.0
            else:
                try:
                    proc.kill()
                except OSError:
                    pass
                _, status, rusage = os.wait4(proc.pid, 0)
                rc = -os.WTERMSIG(status) if os.WIFSIGNALED(status) else os.WEXITSTATUS(status)
                proc.returncode = rc
                raise RuntimeError(f"process pid={proc.pid} timed out after {timeout_s}s (killed, rc={rc})")
        time.sleep(0.02)


def stop_and_reap(proc: subprocess.Popen | None, timeout_s: float = 10.0) -> None:
    if proc is None or proc.returncode is not None:
        return
    try:
        proc.terminate()
        wait4_with_timeout(proc, timeout_s)
    except BaseException:
        try:
            proc.kill()
            os.wait4(proc.pid, 0)
        except OSError as exc:
            if exc.errno != errno.ECHILD:
                pass


def run_fio(label: str, directory: Path) -> dict:
    directory.mkdir(parents=True, exist_ok=True)
    try:
        proc = run_cmd(
            [
                "fio",
                f"--name={label}",
                f"--directory={directory}",
                "--rw=write",
                "--bs=16k",
                "--size=256m",
                "--numjobs=4",
                "--direct=1",
                "--fdatasync=1",
                "--ioengine=sync",
                "--time_based=1",
                "--runtime=5",
                "--group_reporting=1",
                "--output-format=json",
            ],
            capture=True,
        )
        data = json.loads(proc.stdout)
        job = data["jobs"][0]
        w = job["write"]
        sync = job.get("sync", {})
        return {
            "label": label,
            "write_mib_s": round(w["bw_bytes"] / (1024.0 * 1024.0), 2),
            "write_iops": round(w["iops"], 1),
            "write_clat_mean_us": round(w["clat_ns"]["mean"] / 1000.0, 2),
            "write_clat_p99_us": round(w["clat_ns"]["percentile"]["99.000000"] / 1000.0, 2),
            "fdatasync_mean_us": round(sync["lat_ns"]["mean"] / 1000.0, 2) if "lat_ns" in sync else None,
            "fdatasync_p99_us": round(sync["lat_ns"]["percentile"]["99.000000"] / 1000.0, 2) if "lat_ns" in sync else None,
        }
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def check_fio_gate(fio0: dict, fio1: dict) -> dict:
    bw0 = float(fio0["write_mib_s"])
    bw1 = float(fio1["write_mib_s"])
    fs0 = fio0["fdatasync_mean_us"]
    fs1 = fio1["fdatasync_mean_us"]
    bw_diff_ratio = abs(bw0 - bw1) / max(bw0, bw1) if max(bw0, bw1) > 0 else 1.0
    reasons = []
    if bw0 < FIO_MIN_BW_MIB_S:
        reasons.append(f"ssd0 write_mib_s={bw0} < {FIO_MIN_BW_MIB_S}")
    if bw1 < FIO_MIN_BW_MIB_S:
        reasons.append(f"ssd1 write_mib_s={bw1} < {FIO_MIN_BW_MIB_S}")
    if fs0 is None or float(fs0) > FIO_MAX_FSYNC_MEAN_US:
        reasons.append(f"ssd0 fdatasync_mean_us={fs0} > {FIO_MAX_FSYNC_MEAN_US}")
    if fs1 is None or float(fs1) > FIO_MAX_FSYNC_MEAN_US:
        reasons.append(f"ssd1 fdatasync_mean_us={fs1} > {FIO_MAX_FSYNC_MEAN_US}")
    if bw_diff_ratio > FIO_MAX_BW_DIFF_RATIO:
        reasons.append(f"bw_diff_ratio={bw_diff_ratio:.4f} > {FIO_MAX_BW_DIFF_RATIO}")
    return {
        "passed": len(reasons) == 0,
        "bw_diff_ratio": round(bw_diff_ratio, 4),
        "thresholds": {
            "min_bw_mib_s": FIO_MIN_BW_MIB_S,
            "max_fdatasync_mean_us": FIO_MAX_FSYNC_MEAN_US,
            "max_bw_diff_ratio": FIO_MAX_BW_DIFF_RATIO,
        },
        "reasons": reasons,
    }


def make_run_row(
    *,
    run_id: str,
    phase: str,
    kind: str,
    variant: str,
    build_key: str,
    rnd: int,
    arm: str,
    spec: dict,
) -> dict:
    return {
        "run_id": run_id,
        "phase": phase,
        "kind": kind,
        "variant": variant,
        "build_key": build_key,
        "profiled_bench": build_key.endswith("_bench"),
        "round": rnd,
        "arm": arm,
        "label": spec["label"],
        "lanes": LANES,
        "workers": WORKERS,
        "w_per_lane": W_PER_LANE,
        "expected_flags": EXPECTED_FLAGS,
        "segment_bytes": spec["segment_bytes"],
        "target_sst_size": spec["target_sst_size"],
        "memtable_limit": spec["memtable_limit"],
        "spool_bytes": spec["spool_bytes"],
        "compaction": spec["compaction"],
        "archive_disk": spec["archive_disk"],
        "clients": CLIENTS,
        "warmup_secs": spec["warmup_secs"],
        "measure_secs": spec["measure_secs"],
        "latency_sample_every": spec["latency_sample_every"],
        "quiet_s": 0.75,
        "tokio_threads": TOKIO_THREADS,
        "p_global": P_GLOBAL,
    }


def build_plan() -> list[dict]:
    plan: list[dict] = []
    # Phase 1: 6 uninstrumented Release runs (A: 3s+20s)
    for rnd, variants in ROUND_VARIANT_ORDERS:
        for variant in variants:
            spec = ARMS["A"]
            plan.append(
                make_run_row(
                    run_id=f"p1_r{rnd}_{variant}_A_{spec['label']}",
                    phase="release_A_20s",
                    kind="release",
                    variant=variant,
                    build_key=f"{variant}_release",
                    rnd=rnd,
                    arm="A",
                    spec=spec,
                )
            )
    # Phase 2: 12 uninstrumented Release runs (C_ext, D_ext: 3s+45s)
    for rnd, variants in ROUND_VARIANT_ORDERS:
        for arm in ("C_ext", "D_ext"):
            spec = ARMS[arm]
            for variant in variants:
                plan.append(
                    make_run_row(
                        run_id=f"p2_r{rnd}_{variant}_{arm}_{spec['label']}",
                        phase="release_ext_45s",
                        kind="release",
                        variant=variant,
                        build_key=f"{variant}_release",
                        rnd=rnd,
                        arm=arm,
                        spec=spec,
                    )
                )
    # Phase 3: 6 release+bench diagnostic runs (F_diag: 3s+20s)
    for rnd, variants in ROUND_VARIANT_ORDERS:
        for variant in variants:
            spec = ARMS["F_diag"]
            plan.append(
                make_run_row(
                    run_id=f"p3_r{rnd}_{variant}_F_diag_{spec['label']}",
                    phase="lock_attr_diag",
                    kind="diagnostic",
                    variant=variant,
                    build_key=f"{variant}_bench",
                    rnd=rnd,
                    arm="F_diag",
                    spec=spec,
                )
            )
    return plan


def build_binaries(args) -> dict:
    p_cli = args.patch_main_cli.resolve(strict=True)
    actual = sha256_file(p_cli)
    if actual != args.patch_main_cli_sha256:
        raise RuntimeError(f"patch_main_cli SHA-256 mismatch: {actual} != {args.patch_main_cli_sha256}")

    BIN_DIR.mkdir(parents=True, exist_ok=True)
    if REPO_MAIN.exists():
        shutil.rmtree(REPO_MAIN)
    run_cmd(["git", "clone", "--no-checkout", REPO_URL, str(REPO_MAIN)])

    builds: dict[str, dict] = {}
    for variant, sha in (("base", args.base_sha), ("cand", args.cand_sha)):
        run_cmd(["git", "checkout", "--force", "--detach", sha], cwd=REPO_MAIN)
        run_cmd(["git", "clean", "-fd"], cwd=REPO_MAIN)
        rustc_ver = run_cmd(["rustc", "--version"], cwd=REPO_MAIN, capture=True).stdout.strip()
        run_cmd(["git", "apply", "--check", str(p_cli)], cwd=REPO_MAIN)
        run_cmd(["git", "apply", str(p_cli)], cwd=REPO_MAIN)

        for profile_key, feat_args in (
            ("release", ["--no-default-features"]),
            ("bench", ["--no-default-features", "--features", "bench"]),
        ):
            build_key = f"{variant}_{profile_key}"
            t0 = time.monotonic()
            run_cmd(
                [
                    "cargo",
                    "build",
                    "--locked",
                    "--release",
                    "--package",
                    "kv-engine",
                    *feat_args,
                    "--bin",
                    "write-perf",
                ],
                cwd=REPO_MAIN,
            )
            secs = round(time.monotonic() - t0, 2)
            src = REPO_MAIN / "target" / "release" / "write-perf"
            dst = BIN_DIR / f"write-perf-{build_key}-{sha[:8]}"
            shutil.copy2(src, dst)
            builds[build_key] = {
                "variant": variant,
                "sha": sha,
                "key": build_key,
                "path": str(dst),
                "sha256": sha256_file(dst),
                "build_secs": secs,
                "feature_args": feat_args,
                "rustc_version": rustc_ver,
                "patches": [{"name": p_cli.name, "sha256": args.patch_main_cli_sha256}],
            }
            print(f"Built {build_key} ({sha[:8]}) in {secs}s", flush=True)

    if builds["base_release"]["sha256"] == builds["cand_release"]["sha256"]:
        raise RuntimeError("base_release and cand_release have identical SHA-256")
    return builds


def dir_stats(root: Path, predicate=None) -> tuple[int, int]:
    count = 0
    total = 0
    if not root.exists():
        return count, total
    for p in root.rglob("*"):
        if not p.is_file():
            continue
        if predicate is not None and not predicate(p):
            continue
        try:
            total += p.stat().st_size
            count += 1
        except OSError:
            continue
    return count, total


def audit_storage(
    *,
    lanes: int,
    db_path: Path,
    repo_path: Path,
    lane0: Path,
    lane1: Path,
    ssd0_st_dev: int,
    ssd1_st_dev: int,
) -> dict:
    sst_count, sst_bytes = dir_stats(db_path, lambda p: p.suffix == ".sst")
    arch_wal_files, arch_wal_bytes = dir_stats(
        repo_path / "wal",
        lambda p: ".tmp" not in p.name and p.suffix == ".wal",
    )
    arch_seal_files, arch_seal_bytes = dir_stats(
        repo_path / "wal",
        lambda p: ".tmp" not in p.name and p.suffix == ".seal",
    )
    repo_file_count, repo_total_bytes = dir_stats(repo_path)

    placed_st_devs: dict[str, list[int]] = {}
    rem_wal_count = 0
    rem_wal_bytes = 0
    for lane_id in range(lanes):
        expected_dir = lane1 if (lane_id % 2 == 1) else lane0
        expected_st_dev = ssd1_st_dev if (lane_id % 2 == 1) else ssd0_st_dev
        matches = sorted(expected_dir.glob(f"pitr-l{lane_id:02d}-*.wal"))
        devs = []
        for p in matches:
            st = p.stat()
            if st.st_dev != expected_st_dev:
                raise RuntimeError(
                    f"lane {lane_id} WAL {p} st_dev={st.st_dev} != expected {expected_st_dev}"
                )
            devs.append(st.st_dev)
            rem_wal_count += 1
            rem_wal_bytes += st.st_size
        placed_st_devs[f"l{lane_id:02d}"] = devs

    return {
        "sst_count": sst_count,
        "sst_bytes": sst_bytes,
        "archived_wal_files": arch_wal_files,
        "archived_wal_bytes": arch_wal_bytes,
        "archived_seal_files": arch_seal_files,
        "archived_seal_bytes": arch_seal_bytes,
        "repo_file_count": repo_file_count,
        "repo_total_bytes": repo_total_bytes,
        "remaining_active_wal_count": rem_wal_count,
        "remaining_active_wal_bytes": rem_wal_bytes,
        "placed_wal_st_devs": placed_st_devs,
    }


def extract_stall_summary(rfs: dict | None) -> dict:
    if not isinstance(rfs, dict):
        return {}
    out: dict = {
        "rfs_rotation_events": len(rfs.get("rotation_events") or []),
        "rfs_lock_holder_stats_count": len(rfs.get("lock_holder_stats") or []),
        "rfs_lock_events_count": len(rfs.get("lock_events") or []),
        "rfs_admission_stopped_in_progress_ms": rfs.get("admission_stopped_in_progress_ms"),
    }
    for field in STALL_PHASE_FIELDS:
        entry = rfs.get(field)
        if isinstance(entry, dict):
            out[f"rfs_{field}_count"] = int(entry.get("count", 0))
            out[f"rfs_{field}_total_ms"] = entry.get("total_ms")
            out[f"rfs_{field}_max_ms"] = entry.get("max_ms")
            out[f"rfs_{field}_mean_ms"] = entry.get("mean_ms")
    return out


def extract_rotation_events(row: dict, rfs: dict | None, measure_s: int) -> list[dict]:
    if not isinstance(rfs, dict):
        return []
    events = rfs.get("rotation_events") or []
    out: list[dict] = []
    window_ms = float(measure_s) * 1000.0
    for idx, ev in enumerate(events):
        started_off = float(ev.get("started_offset_ms", 0.0))
        seal_total = float(ev.get("seal_total_full_ms", 0.0))
        adm_stopped = float(ev.get("admission_stopped_clipped_ms", 0.0))
        strictly_in_window = (
            started_off > 0.0
            and (started_off + seal_total) < window_ms
            and adm_stopped >= seal_total * 0.95
        )
        out.append(
            {
                "run_id": row["run_id"],
                "variant": row["variant"],
                "round": row["round"],
                "arm": row["arm"],
                "label": row["label"],
                "event_idx": idx,
                "strictly_in_window": strictly_in_window,
                **ev,
            }
        )
    return out


def extract_lock_rows(row: dict, rfs: dict | None) -> tuple[list[dict], list[dict]]:
    if not isinstance(rfs, dict):
        return [], []
    holder_rows = [
        {"run_id": row["run_id"], "variant": row["variant"], "round": row["round"], "arm": row["arm"], **entry}
        for entry in (rfs.get("lock_holder_stats") or [])
    ]
    event_rows = [
        {
            "run_id": row["run_id"],
            "variant": row["variant"],
            "round": row["round"],
            "arm": row["arm"],
            "event_idx": idx,
            **entry,
        }
        for idx, entry in enumerate(rfs.get("lock_events") or [])
    ]
    return holder_rows, event_rows


def execute_run(
    row: dict, build: dict, ssd0_dev: str, ssd1_dev: str, ssd0_st_dev: int, ssd1_st_dev: int
) -> tuple[dict, list[dict], list[dict], list[dict]]:
    run_id = row["run_id"]
    lanes = row["lanes"]
    warmup_s = int(row["warmup_secs"])
    measure_s = int(row["measure_secs"])
    wait_timeout_s = warmup_s + measure_s + 150

    run_dir0 = SSD0_MOUNT / "work" / run_id
    run_dir1 = SSD1_MOUNT / "work" / run_id
    shutil.rmtree(run_dir0, ignore_errors=True)
    shutil.rmtree(run_dir1, ignore_errors=True)
    run_dir0.mkdir(parents=True, exist_ok=True)
    run_dir1.mkdir(parents=True, exist_ok=True)

    db_path = run_dir0 / "db"
    repo_path = (run_dir0 if row["archive_disk"] == "ssd0" else run_dir1) / "repo"
    lane0 = run_dir0 / "lane0"
    lane1 = run_dir1 / "lane1"
    lane0.mkdir(parents=True, exist_ok=True)
    lane1.mkdir(parents=True, exist_ok=True)

    cmd = [
        build["path"],
        "--bench", "wal_async_point",
        "--path", str(db_path),
        "--pitr",
        "--pitr-format", "v8",
        "--pitr-repository", str(repo_path),
        "--wal",
        "--wal-io-mode", "parallel",
        "--compaction", row["compaction"],
        "--timed-steady",
        "--warmup-secs", str(warmup_s),
        "--measurement-secs", str(measure_s),
        "--no-cleanup",
        "--threads", str(row["clients"]),
        "--value-size", str(VALUE_SIZE),
        "--target-sst-size", str(row["target_sst_size"]),
        "--memtable-limit", str(row["memtable_limit"]),
        "--tokio-threads", str(row["tokio_threads"]),
        "--pitr-max-segment-bytes", str(row["segment_bytes"]),
        "--pitr-max-unarchived-bytes", str(row["spool_bytes"]),
        "--latency-sample-every", str(row["latency_sample_every"]),
        "--wal-v8-lane-dirs", f"{lane0},{lane1}",
        "--output", "json",
    ]

    env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
    env.update(
        TOYKV_WAL_V8_LANES=str(lanes),
        TOYKV_WAL_V8_WORKERS=str(row["workers"]),
        TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=str(row["w_per_lane"]),
        TOYKV_WAL_V8_NATIVE_PREP_PERMITS=str(P_GLOBAL),
    )

    devs = [ssd0_dev, ssd1_dev]
    out_dir = RESULTS_DIR / "runs" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = out_dir / "result.json"
    stderr_path = out_dir / "stderr.log"

    peak_rss_mib = 0.0
    sample_polls = 0
    worker_ticks = 0
    tokio_ticks = 0
    inc_seal_ticks = 0
    max_workers_seen = 0
    max_tokios_seen = 0
    max_inc_seals_seen = 0
    proc: subprocess.Popen | None = None

    try:
        wait_idle(devs, quiet_s=float(row["quiet_s"]), timeout_s=60.0)
        with stdout_path.open("w") as stdout_f, stderr_path.open("w") as stderr_f:
            t_start = time.monotonic()
            proc = subprocess.Popen(cmd, stdout=stdout_f, stderr=stderr_f, env=env, text=True)

            t_spawn = None
            spawn_deadline = t_start + 30.0
            while proc.poll() is None:
                cand = read_thread_ticks(proc.pid)
                wc, tc = count_threads(cand)
                if wc >= row["workers"] and tc >= row["tokio_threads"]:
                    t_spawn = time.monotonic()
                    max_workers_seen = max(max_workers_seen, wc)
                    max_tokios_seen = max(max_tokios_seen, tc)
                    break
                if time.monotonic() >= spawn_deadline:
                    raise RuntimeError(
                        f"{run_id}: expected >= {row['workers']} wal-io-workers and >= {row['tokio_threads']} tokio threads"
                    )
                time.sleep(0.02)

            if t_spawn is None:
                rc, _ = wait4_with_timeout(proc, 5.0)
                raise RuntimeError(
                    f"{run_id}: exited before worker spawn (rc={rc}): {stderr_path.read_text()[:500]}"
                )

            warmup_pad = 0.5 if warmup_s > 0 else 0.1
            target_t0 = t_spawn + warmup_s + warmup_pad
            while proc.poll() is None and time.monotonic() < target_t0:
                peak_rss_mib = max(peak_rss_mib, read_rss_mib(proc.pid))
                time.sleep(0.02)

            sample_t0 = time.monotonic()
            sample_start_utc = datetime.now(timezone.utc).isoformat()
            disk_before = read_all_diskstats(devs)
            proc_ticks_before = read_proc_ticks(proc.pid)
            last_ticks = read_thread_ticks(proc.pid)

            tail_pad = 1.0 if measure_s >= 4 else 0.5
            sample_dur_target = max(1.0, float(measure_s) - tail_pad)
            target_t1 = sample_t0 + sample_dur_target
            while proc.poll() is None and time.monotonic() < target_t1:
                time.sleep(0.05)
                cur = read_thread_ticks(proc.pid)
                wc, tc = count_threads(cur)
                ic = sum(1 for comm, _ in cur.values() if comm.startswith("v8-inc-"))
                max_workers_seen = max(max_workers_seen, wc)
                max_tokios_seen = max(max_tokios_seen, tc)
                max_inc_seals_seen = max(max_inc_seals_seen, ic)
                for tid, (comm, ticks_now) in cur.items():
                    prev = last_ticks.get(tid)
                    delta = ticks_now if prev is None else max(0, ticks_now - prev[1])
                    bucket = classify_comm(comm)
                    if bucket == "worker":
                        worker_ticks += delta
                    elif bucket == "tokio":
                        tokio_ticks += delta
                    elif bucket == "inc_seal":
                        inc_seal_ticks += delta
                last_ticks = cur
                peak_rss_mib = max(peak_rss_mib, read_rss_mib(proc.pid))
                sample_polls += 1

            sample_t1 = time.monotonic()
            sample_end_utc = datetime.now(timezone.utc).isoformat()
            disk_after = read_all_diskstats(devs)
            proc_ticks_after = read_proc_ticks(proc.pid)

            rc, ru_maxrss_kib = wait4_with_timeout(proc, wait_timeout_s)
            elapsed = time.monotonic() - t_start

        if rc != 0:
            raise RuntimeError(f"{run_id} failed with rc={rc}: {stderr_path.read_text()[:800]}")
        if proc_ticks_before is None or proc_ticks_after is None or sample_polls == 0:
            raise RuntimeError(f"{run_id}: incomplete steady-window telemetry (polls={sample_polls})")

        dt_s = sample_t1 - sample_t0
        if dt_s < 0.7 * sample_dur_target:
            raise RuntimeError(f"{run_id}: sample window too short: dt_s={dt_s:.3f} target={sample_dur_target:.3f}")

        proc_delta_ticks = max(0, proc_ticks_after - proc_ticks_before)
        proc_sample_cpu_pct = 100.0 * (proc_delta_ticks / CLK_TCK) / dt_s
        worker_cpu_pct = 100.0 * (worker_ticks / CLK_TCK) / dt_s
        tokio_cpu_pct = 100.0 * (tokio_ticks / CLK_TCK) / dt_s
        inc_seal_cpu_pct = 100.0 * (inc_seal_ticks / CLK_TCK) / dt_s
        other_cpu_pct = max(0.0, proc_sample_cpu_pct - worker_cpu_pct - tokio_cpu_pct - inc_seal_cpu_pct)

        if tokio_cpu_pct <= 0.0:
            raise RuntimeError(f"{run_id}: tokio_cpu_pct={tokio_cpu_pct} <= 0")

        fs_audit = audit_storage(
            lanes=lanes,
            db_path=db_path,
            repo_path=repo_path,
            lane0=lane0,
            lane1=lane1,
            ssd0_st_dev=ssd0_st_dev,
            ssd1_st_dev=ssd1_st_dev,
        )

        record = json.loads(stdout_path.read_text())
        params = record["params"]
        if params.get("v8_header_flags") != row["expected_flags"]:
            raise RuntimeError(
                f"{run_id}: v8_header_flags={params.get('v8_header_flags')} != expected {row['expected_flags']}"
            )
        if params.get("pitr_wal_lane_count") != lanes:
            raise RuntimeError(f"{run_id}: pitr_wal_lane_count={params.get('pitr_wal_lane_count')} != {lanes}")
        if params.get("v8_data_backend") != "worker":
            raise RuntimeError(f"{run_id}: v8_data_backend={params.get('v8_data_backend')} != 'worker'")

        deltas = diff_diskstats(disk_before, disk_after)
        m0 = device_metrics(deltas[ssd0_dev], dt_s)
        m1 = device_metrics(deltas[ssd1_dev], dt_s)
        agg_mib_s = round(m0["write_mib_s"] + m1["write_mib_s"], 2)
        agg_iops = round(m0["write_iops"] + m1["write_iops"], 1)

        res = record["result"]
        ops = int(res["ops"])
        ops_total_drain = int(res.get("ops_total_including_drain", ops))
        ops_in_drain = int(res.get("ops_completed_in_drain", max(0, ops_total_drain - ops)))
        tps = float(res["ops_per_sec"])
        proc_cpu_us_per_op = (res["process_cpu_user_ms"] + res["process_cpu_system_ms"]) * 1000.0 / ops if ops > 0 else None
        worker_cpu_us_per_op = (worker_cpu_pct / 100.0) * 1e6 / tps if tps > 0 else None
        tokio_cpu_us_per_op = (tokio_cpu_pct / 100.0) * 1e6 / tps if tps > 0 else None
        inc_seal_cpu_us_per_op = (inc_seal_cpu_pct / 100.0) * 1e6 / tps if tps > 0 else None
        other_cpu_us_per_op = (other_cpu_pct / 100.0) * 1e6 / tps if tps > 0 else None
        agg_bytes_per_op = round((agg_mib_s * 1024.0 * 1024.0) / tps, 1) if tps > 0 else None
        agg_iops_per_op = round(agg_iops / tps, 4) if tps > 0 else None
        device_wa = round(agg_bytes_per_op / LOGICAL_BYTES_PER_OP, 3) if agg_bytes_per_op is not None else None
        ru_maxrss_mib = round(ru_maxrss_kib / 1024.0, 2)
        lat = record["latency"]

        wp = res.get("wal_pipeline") or {}
        sync_count = int(wp.get("sync_count", 0))
        frontier_writes = int(wp.get("frontier_writes", 0))
        ops_for_wal = ops_total_drain if res.get("wal_pipeline_includes_drain") else ops
        rfs = res.get("rotation_flush_stall")
        diag_extra = {
            "sync_count": sync_count,
            "frontier_writes": frontier_writes,
            "tickets_per_fsync": round(ops_for_wal / sync_count, 3) if sync_count else None,
            "fsync_per_1k_ops": round(1000.0 * sync_count / ops_for_wal, 3) if ops_for_wal else None,
            **extract_stall_summary(rfs),
        }
        ev_rows = extract_rotation_events(row, rfs, measure_s)
        holder_rows, lock_ev_rows = extract_lock_rows(row, rfs)

        meta = {
            **row,
            "status": "ok",
            "rc": rc,
            "elapsed_s": round(elapsed, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_polls": sample_polls,
            "sample_start_utc": sample_start_utc,
            "sample_end_utc": sample_end_utc,
            "effective_cpus": sorted(os.sched_getaffinity(0)),
            "source_sha": build["sha"],
            "binary_sha256": build["sha256"],
            "thread_cpu": {
                "proc_sample_cpu_pct": round(proc_sample_cpu_pct, 2),
                "wal_io_worker_cpu_pct": round(worker_cpu_pct, 2),
                "tokio_worker_cpu_sum_pct": round(tokio_cpu_pct, 2),
                "inc_seal_cpu_pct": round(inc_seal_cpu_pct, 2),
                "other_cpu_pct": round(other_cpu_pct, 2),
                "max_workers_seen": max_workers_seen,
                "max_tokios_seen": max_tokios_seen,
                "inc_seal_threads_max": max_inc_seals_seen,
            },
            "disk_ssd0": m0,
            "disk_ssd1": m1,
            "fs_audit": fs_audit,
            "ru_maxrss_kib": ru_maxrss_kib,
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "ops": ops,
            "ops_total_including_drain": ops_total_drain,
            "ops_completed_in_drain": ops_in_drain,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(proc_cpu_us_per_op, 3) if proc_cpu_us_per_op is not None else None,
            "worker_cpu_us_per_op": round(worker_cpu_us_per_op, 4) if worker_cpu_us_per_op is not None else None,
            "tokio_cpu_us_per_op": round(tokio_cpu_us_per_op, 4) if tokio_cpu_us_per_op is not None else None,
            "inc_seal_cpu_us_per_op": round(inc_seal_cpu_us_per_op, 4) if inc_seal_cpu_us_per_op is not None else None,
            "inc_seal_threads_max": max_inc_seals_seen,
            "other_cpu_us_per_op": round(other_cpu_us_per_op, 4) if other_cpu_us_per_op is not None else None,
            "agg_write_mib_s": agg_mib_s,
            "agg_write_iops": agg_iops,
            "agg_bytes_per_op": agg_bytes_per_op,
            "agg_iops_per_op": agg_iops_per_op,
            "device_wa": device_wa,
            "pitr_barrier_retry_count": res.get("pitr_barrier_retry_count"),
            "pitr_barrier_retry_wait_ms": res.get("pitr_barrier_retry_wait_ms"),
            "wal_rotation_retry_count": res.get("wal_rotation_retry_count"),
            "wal_rotation_retry_wait_ms": res.get("wal_rotation_retry_wait_ms"),
            "diag_extra": diag_extra,
            "rotation_event_count": len(ev_rows),
            "lock_holder_stat_count": len(holder_rows),
            "lock_event_count": len(lock_ev_rows),
        }
        (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

        out_row = {
            "run_id": run_id,
            "phase": row["phase"],
            "kind": row["kind"],
            "variant": row["variant"],
            "profiled_bench": row["profiled_bench"],
            "build_key": row["build_key"],
            "source_sha": build["sha"],
            "round": row["round"],
            "arm": row["arm"],
            "label": row["label"],
            "lanes": lanes,
            "workers": row["workers"],
            "w_per_lane": row["w_per_lane"],
            "segment_bytes": row["segment_bytes"],
            "target_sst_size": row["target_sst_size"],
            "memtable_limit": row["memtable_limit"],
            "spool_bytes": row["spool_bytes"],
            "compaction": row["compaction"],
            "archive_disk": row["archive_disk"],
            "warmup_secs": warmup_s,
            "measure_secs": measure_s,
            "latency_sample_every": row["latency_sample_every"],
            "clients": row["clients"],
            "ops": ops,
            "ops_total_including_drain": ops_total_drain,
            "ops_completed_in_drain": ops_in_drain,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(proc_cpu_us_per_op, 3) if proc_cpu_us_per_op is not None else None,
            "worker_cpu_us_per_op": round(worker_cpu_us_per_op, 4) if worker_cpu_us_per_op is not None else None,
            "tokio_cpu_us_per_op": round(tokio_cpu_us_per_op, 4) if tokio_cpu_us_per_op is not None else None,
            "inc_seal_cpu_us_per_op": round(inc_seal_cpu_us_per_op, 4) if inc_seal_cpu_us_per_op is not None else None,
            "inc_seal_threads_max": max_inc_seals_seen,
            "other_cpu_us_per_op": round(other_cpu_us_per_op, 4) if other_cpu_us_per_op is not None else None,
            "p50_ms": lat["p50_ms"],
            "p99_ms": lat["p99_ms"],
            "p999_ms": lat["p999_ms"],
            "max_ms": lat.get("max_ms"),
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_polls": sample_polls,
            "pitr_barrier_retry_count": res.get("pitr_barrier_retry_count"),
            "pitr_barrier_retry_wait_ms": res.get("pitr_barrier_retry_wait_ms"),
            "wal_rotation_retry_count": res.get("wal_rotation_retry_count"),
            "wal_rotation_retry_wait_ms": res.get("wal_rotation_retry_wait_ms"),
            "ssd0_write_mib_s": m0["write_mib_s"],
            "ssd0_write_iops": m0["write_iops"],
            "ssd0_util_pct": m0["util_pct"],
            "ssd0_await_ms": m0["write_await_ms"],
            "ssd1_write_mib_s": m1["write_mib_s"],
            "ssd1_write_iops": m1["write_iops"],
            "ssd1_util_pct": m1["util_pct"],
            "ssd1_await_ms": m1["write_await_ms"],
            "agg_write_mib_s": agg_mib_s,
            "agg_write_iops": agg_iops,
            "agg_bytes_per_op": agg_bytes_per_op,
            "agg_iops_per_op": agg_iops_per_op,
            "device_wa": device_wa,
            "sst_count": fs_audit["sst_count"],
            "sst_bytes": fs_audit["sst_bytes"],
            "archived_wal_files": fs_audit["archived_wal_files"],
            "archived_wal_bytes": fs_audit["archived_wal_bytes"],
            "archived_seal_files": fs_audit["archived_seal_files"],
            "archived_seal_bytes": fs_audit["archived_seal_bytes"],
            "repo_total_bytes": fs_audit["repo_total_bytes"],
            "remaining_active_wal_count": fs_audit["remaining_active_wal_count"],
            "remaining_active_wal_bytes": fs_audit["remaining_active_wal_bytes"],
            **diag_extra,
        }
        return out_row, ev_rows, holder_rows, lock_ev_rows
    finally:
        stop_and_reap(proc)
        shutil.rmtree(run_dir0, ignore_errors=True)
        shutil.rmtree(run_dir1, ignore_errors=True)


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    fieldnames: list[str] = []
    for r in rows:
        for k in r:
            if k not in fieldnames:
                fieldnames.append(k)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-sha", required=True)
    parser.add_argument("--cand-sha", required=True)
    parser.add_argument("--patch-main-cli", type=Path, required=True)
    parser.add_argument("--patch-main-cli-sha256", required=True)
    args = parser.parse_args()

    if RESULTS_DIR.exists():
        raise RuntimeError(f"Refusing to overwrite existing RESULTS_DIR: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=False)

    machine_type_raw = gcp_metadata("instance/machine-type")
    zone_raw = gcp_metadata("instance/zone")
    machine_type = machine_type_raw.rsplit("/", 1)[-1]
    zone = zone_raw.rsplit("/", 1)[-1]
    if machine_type != EXPECTED_MACHINE_TYPE:
        raise RuntimeError(
            f"MACHINE TYPE GATE FAILED: actual={machine_type!r} != expected={EXPECTED_MACHINE_TYPE!r}"
        )

    aff = set(os.sched_getaffinity(0))
    if aff != EXPECTED_CPUS:
        raise RuntimeError(f"CPU AFFINITY GATE FAILED: {sorted(aff)} != {sorted(EXPECTED_CPUS)}")

    ssd0_src, ssd0_dev, ssd0_st_dev = verify_mount(SSD0_MOUNT)
    ssd1_src, ssd1_dev, ssd1_st_dev = verify_mount(SSD1_MOUNT)
    if ssd0_dev == ssd1_dev or ssd0_st_dev == ssd1_st_dev:
        raise RuntimeError(f"Expected two distinct NVMe devices, got {ssd0_dev} / {ssd1_dev}")

    rustc_ver = run_cmd(["rustc", "--version"], capture=True).stdout.strip()
    host_meta = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "machine_type": machine_type,
        "zone": zone,
        "cpu_model": read_cpu_model(),
        "cpu_count": os.cpu_count(),
        "effective_cpus": sorted(aff),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "rustc_version": rustc_ver,
        "ssd0": {"source": ssd0_src, "dev": ssd0_dev, "st_dev": ssd0_st_dev},
        "ssd1": {"source": ssd1_src, "dev": ssd1_dev, "st_dev": ssd1_st_dev},
        "base_sha": args.base_sha,
        "cand_sha": args.cand_sha,
        "patch_main_cli_sha256": args.patch_main_cli_sha256,
    }
    (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

    plan = build_plan()
    (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

    started = 0
    completed = 0
    export_complete = False
    fio_gate_passed = False
    err_msg = None
    rows_out: list[dict] = []
    events_out: list[dict] = []
    holder_stats_out: list[dict] = []
    lock_events_out: list[dict] = []

    try:
        print("=== Running upfront fio gate ===", flush=True)
        fio0 = run_fio("fio-ssd0", SSD0_MOUNT / "work" / "fio")
        fio1 = run_fio("fio-ssd1", SSD1_MOUNT / "work" / "fio")
        gate = check_fio_gate(fio0, fio1)
        fio_gate_passed = bool(gate["passed"])
        (RESULTS_DIR / "fio_summary.json").write_text(
            json.dumps({"ssd0": fio0, "ssd1": fio1, "gate": gate}, indent=2) + "\n"
        )
        print(f"fio ssd0={fio0['write_mib_s']} MiB/s fsync={fio0['fdatasync_mean_us']} us", flush=True)
        print(f"fio ssd1={fio1['write_mib_s']} MiB/s fsync={fio1['fdatasync_mean_us']} us", flush=True)
        print(f"fio gate={gate}", flush=True)
        if not fio_gate_passed:
            raise RuntimeError(f"FIO GATE FAILED: {gate['reasons']}")

        print("=== Building base + cand (release + bench) binaries ===", flush=True)
        builds = build_binaries(args)
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")
        print("=== Builds complete ===", flush=True)

        for idx, row in enumerate(plan, 1):
            started += 1
            print(f"[{idx}/{len(plan)}] {row['run_id']} ({row['build_key']})", flush=True)
            out_row, ev_rows, h_rows, l_rows = execute_run(
                row, builds[row["build_key"]], ssd0_dev, ssd1_dev, ssd0_st_dev, ssd1_st_dev
            )
            rows_out.append(out_row)
            events_out.extend(ev_rows)
            holder_stats_out.extend(h_rows)
            lock_events_out.extend(l_rows)
            completed += 1
            write_csv(RESULTS_DIR / "runs.partial.csv", rows_out)
            if ev_rows:
                write_csv(RESULTS_DIR / "rotation_events.partial.csv", events_out)
            if h_rows:
                write_csv(RESULTS_DIR / "lock_holder_stats.partial.csv", holder_stats_out)
            if l_rows:
                write_csv(RESULTS_DIR / "lock_events.partial.csv", lock_events_out)

        write_csv(RESULTS_DIR / "runs.csv", rows_out)
        write_csv(RESULTS_DIR / "rotation_events.csv", events_out)
        write_csv(RESULTS_DIR / "lock_holder_stats.csv", holder_stats_out)
        write_csv(RESULTS_DIR / "lock_events.csv", lock_events_out)
        export_complete = True
        print("=== ALL RUNS COMPLETE ===", flush=True)
    except BaseException as exc:
        err_msg = repr(exc)
        print(f"RUN_ERROR: {err_msg}", flush=True)
        raise
    finally:
        ok = fio_gate_passed and completed == len(plan) and export_complete and err_msg is None
        (RESULTS_DIR / "summary.json").write_text(
            json.dumps(
                {
                    "complete": ok,
                    "export_complete": export_complete,
                    "machine_type": machine_type,
                    "zone": zone,
                    "fio_gate_passed": fio_gate_passed,
                    "planned_runs": len(plan),
                    "completed_runs": completed,
                    "rotation_events_total": len(events_out),
                    "lock_holder_stats_total": len(holder_stats_out),
                    "lock_events_total": len(lock_events_out),
                    "base_sha": args.base_sha,
                    "cand_sha": args.cand_sha,
                    "error": err_msg,
                },
                indent=2,
            )
            + "\n"
        )
        (RESULTS_DIR / "remote-exit.json").write_text(
            json.dumps(
                {
                    "failed": not ok,
                    "runs_started": started,
                    "runs_completed": completed,
                    "export_complete": export_complete,
                    "fio_gate_passed": fio_gate_passed,
                    "error": err_msg,
                },
                indent=2,
            )
            + "\n"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
