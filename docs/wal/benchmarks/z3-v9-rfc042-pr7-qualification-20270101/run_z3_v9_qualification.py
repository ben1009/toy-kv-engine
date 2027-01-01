#!/usr/bin/env python3
"""Same-host Z3 Dual-SSD RFC 042 PR 7/8 V9 Lightweight Seal qualification.

Builds 2 binaries from one pinned main SHA + SHA-256-verified v9-bench-cli.patch:
- release: uninstrumented Release (--no-default-features) -> Phases 1-5 (34 scored runs)
- bench:   Release with bench feature (--features bench) -> Phase 6 ONLY (4 diagnostic runs)

Plan (38 runs total, 4L2W, W/lane=256, P=4, tokio=10, 1 KiB, H4 off):
- Phase 1 (8 Release runs, 0s+2s,  C=1024): E      (1g/2g/m8/20g/none, ssd0, sample=10), 4 pairs (v8_inc_on vs v9)
- Phase 2 (6 Release runs, 3s+20s, C=1024): E_20s  (1g/2g/m8/20g/none, ssd1, sample=16), 3 pairs (v8_inc_on vs v9)
- Phase 3 (6 Release runs, 3s+45s, C=1024): D_ext  (1g/2g/m8/20g/lev,  ssd1, sample=16), 3 pairs (v8_inc_on vs v9)
- Phase 4 (12 Release runs, 3s+10s):        Concurrency ladder (1g/2g/m8/20g/lev, ssd1):
                                              C=1   (sample=1),  2 pairs (v8_inc_on vs v9)
                                              C=16  (sample=1),  2 pairs (v8_inc_on vs v9)
                                              C=128 (sample=16), 2 pairs (v8_inc_on vs v9)
- Phase 5 (2 Release runs, 3s+15s, C=1024): V9_paused (256m/512m/m8/20g/lev, ssd1, sample=16,
                                              TOYKV_BENCH_V9_ARCHIVE_PAUSED=1), 2 runs
- Phase 6 (4 bench runs, C=1024, sample=16): Diagnostic rotation-pause breakdown
                                              E_20s (1 pair: v8_inc_on vs v9)
                                              D_ext (1 pair: v8_inc_on vs v9)
"""

from __future__ import annotations

import argparse
import csv
import errno
import hashlib
import json
import math
import os
import platform
import re
import shutil
import signal
import subprocess
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

EXPECTED_MACHINE_TYPE = "z3-highmem-16-highlssd"
EXPECTED_CPUS = frozenset(range(16))
EXPECTED_V8_FLAGS = 3  # PACKED_DATA | MULTI_LANE
EXPECTED_V9_FLAGS = 3  # PACKED_DATA | MULTI_LANE

FIO_MIN_BW_MIB_S = 1000.0
FIO_MAX_FSYNC_MEAN_US = 40.0
FIO_MAX_BW_DIFF_RATIO = 0.15

SSD0_MOUNT = Path("/mnt/ssd0")
SSD1_MOUNT = Path("/mnt/ssd1")

BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_MAIN = BOOT_WORK_DIR / "repo-main"
RESULTS_DIR = Path.home() / "bench-results" / "z3-v9-qualification"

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

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
THREAD_GROUPS = ("worker", "tokio", "inc_seal", "inc_aux", "v9_archive", "other")

ARMS = {
    "E": {
        "label": "973_parity_1g_2g_m8_20g_none_ssd0_2s",
        "segment_bytes": 1 * GIB,
        "target_sst_size": 2 * GIB,
        "memtable_limit": 8,
        "spool_bytes": 20 * GIB,
        "compaction": "none",
        "archive_disk": "ssd0",
        "warmup_secs": 0,
        "measure_secs": 2,
        "clients": 1024,
        "latency_sample_every": 10,
    },
    "E_20s": {
        "label": "hotpath_1g_2g_m8_20g_none_ssd1_20s",
        "segment_bytes": 1 * GIB,
        "target_sst_size": 2 * GIB,
        "memtable_limit": 8,
        "spool_bytes": 20 * GIB,
        "compaction": "none",
        "archive_disk": "ssd1",
        "warmup_secs": 3,
        "measure_secs": 20,
        "clients": 1024,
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
        "clients": 1024,
        "latency_sample_every": 16,
    },
    "C1": {
        "label": "1g_2g_m8_20g_lev_c1_10s",
        "segment_bytes": 1 * GIB,
        "target_sst_size": 2 * GIB,
        "memtable_limit": 8,
        "spool_bytes": 20 * GIB,
        "compaction": "leveled",
        "archive_disk": "ssd1",
        "warmup_secs": 3,
        "measure_secs": 10,
        "clients": 1,
        "latency_sample_every": 1,
    },
    "C16": {
        "label": "1g_2g_m8_20g_lev_c16_10s",
        "segment_bytes": 1 * GIB,
        "target_sst_size": 2 * GIB,
        "memtable_limit": 8,
        "spool_bytes": 20 * GIB,
        "compaction": "leveled",
        "archive_disk": "ssd1",
        "warmup_secs": 3,
        "measure_secs": 10,
        "clients": 16,
        "latency_sample_every": 1,
    },
    "C128": {
        "label": "1g_2g_m8_20g_lev_c128_10s",
        "segment_bytes": 1 * GIB,
        "target_sst_size": 2 * GIB,
        "memtable_limit": 8,
        "spool_bytes": 20 * GIB,
        "compaction": "leveled",
        "archive_disk": "ssd1",
        "warmup_secs": 3,
        "measure_secs": 10,
        "clients": 128,
        "latency_sample_every": 16,
    },
    "V9_paused": {
        "label": "256m_512m_m8_20g_lev_paused_15s",
        "segment_bytes": 256 * MIB,
        "target_sst_size": 512 * MIB,
        "memtable_limit": 8,
        "spool_bytes": 20 * GIB,
        "compaction": "leveled",
        "archive_disk": "ssd1",
        "warmup_secs": 3,
        "measure_secs": 15,
        "clients": 1024,
        "latency_sample_every": 16,
    },
}

PHASE1_ORDERS = (
    (1, ("v8_inc_on", "v9")),
    (2, ("v9", "v8_inc_on")),
    (3, ("v8_inc_on", "v9")),
    (4, ("v9", "v8_inc_on")),
)
PHASE23_ORDERS = (
    (1, ("v8_inc_on", "v9")),
    (2, ("v9", "v8_inc_on")),
    (3, ("v8_inc_on", "v9")),
)
PHASE4_ORDERS = (
    (1, ("v8_inc_on", "v9")),
    (2, ("v9", "v8_inc_on")),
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
    reads = delta["reads_completed"]
    writes = delta["writes_completed"]
    flushes = delta["flushes_completed"]
    return {
        "read_mib_s": round((delta["sectors_read"] * 512.0) / (1024.0 * 1024.0) / dt_s, 2),
        "read_iops": round(reads / dt_s, 1),
        "read_await_ms": round(delta["read_ticks"] / reads, 3) if reads > 0 else None,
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


def classify_comm(comm: str) -> str:
    if "wal-io-worker" in comm:
        return "worker"
    if any(comm.startswith(p) for p in TOKIO_PREFIXES):
        return "tokio"
    if comm.startswith("v8-inc-seal"):
        return "inc_seal"
    if comm.startswith("v8-inc-aux"):
        return "inc_aux"
    if comm.startswith("v8-pitr-archive") or comm.startswith("v9-verify"):
        return "v9_archive"
    return "other"


def read_thread_snapshot(pid: int, *, include_io_ctx: bool = False) -> dict[int, dict]:
    out: dict[int, dict] = {}
    task_dir = Path(f"/proc/{pid}/task")
    if not task_dir.is_dir():
        return out
    for entry in task_dir.iterdir():
        try:
            tid = int(entry.name)
            comm = (entry / "comm").read_text().strip()
            stat_text = (entry / "stat").read_text()
            rest = stat_text.rsplit(")", 1)[1].split()
            ticks = int(rest[11]) + int(rest[12])
            rec: dict = {"comm": comm, "group": classify_comm(comm), "ticks": ticks}
            if include_io_ctx:
                rchar = wchar = syscr = syscw = read_bytes = write_bytes = 0
                try:
                    for line in (entry / "io").read_text().splitlines():
                        k, v = line.split(":", 1)
                        val = int(v.strip())
                        if k == "rchar":
                            rchar = val
                        elif k == "wchar":
                            wchar = val
                        elif k == "syscr":
                            syscr = val
                        elif k == "syscw":
                            syscw = val
                        elif k == "read_bytes":
                            read_bytes = val
                        elif k == "write_bytes":
                            write_bytes = val
                except OSError:
                    pass
                vol_cs = nonvol_cs = 0
                try:
                    for line in (entry / "status").read_text().splitlines():
                        if line.startswith("voluntary_ctxt_switches:"):
                            vol_cs = int(line.split(":", 1)[1].strip())
                        elif line.startswith("nonvoluntary_ctxt_switches:"):
                            nonvol_cs = int(line.split(":", 1)[1].strip())
                except OSError:
                    pass
                rec.update(
                    rchar=rchar,
                    wchar=wchar,
                    syscr=syscr,
                    syscw=syscw,
                    read_bytes=read_bytes,
                    write_bytes=write_bytes,
                    vol_cs=vol_cs,
                    nonvol_cs=nonvol_cs,
                )
            out[tid] = rec
        except (OSError, IndexError, ValueError):
            continue
    return out


def count_groups(snap: dict[int, dict]) -> dict[str, int]:
    counts = {g: 0 for g in THREAD_GROUPS}
    for rec in snap.values():
        counts[rec["group"]] += 1
    return counts


def read_rss_mib(pid: int) -> float:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return 0.0


_ACTIVE_PROC: subprocess.Popen | None = None


def _signal_proc_group(proc: subprocess.Popen, sig: int) -> None:
    try:
        os.killpg(proc.pid, sig)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.send_signal(sig)
        except OSError:
            pass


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
                _signal_proc_group(proc, signal.SIGTERM)
                killed = True
                deadline = time.monotonic() + 10.0
            else:
                _signal_proc_group(proc, signal.SIGKILL)
                _, status, rusage = os.wait4(proc.pid, 0)
                rc = -os.WTERMSIG(status) if os.WIFSIGNALED(status) else os.WEXITSTATUS(status)
                proc.returncode = rc
                raise RuntimeError(f"process pid={proc.pid} timed out after {timeout_s}s (killed, rc={rc})")
        time.sleep(0.02)


def stop_and_reap(proc: subprocess.Popen | None, timeout_s: float = 10.0) -> None:
    if proc is None or proc.returncode is not None:
        return
    try:
        _signal_proc_group(proc, signal.SIGTERM)
        wait4_with_timeout(proc, timeout_s)
    except BaseException:
        try:
            _signal_proc_group(proc, signal.SIGKILL)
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


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    xs = sorted(values)
    if len(xs) == 1:
        return round(xs[0], 3)
    k = (len(xs) - 1) * (pct / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return round(xs[lo], 3)
    return round(xs[lo] + (xs[hi] - xs[lo]) * (k - lo), 3)


def make_run_row(
    *,
    run_id: str,
    phase: str,
    kind: str,
    build_key: str,
    mode: str,
    rnd: int,
    arm: str,
    spec: dict,
) -> dict:
    is_v9 = mode in ("v9", "v9_paused")
    archive_paused = mode == "v9_paused"
    return {
        "run_id": run_id,
        "phase": phase,
        "kind": kind,
        "build_key": build_key,
        "mode": mode,
        "pitr_format": "v9" if is_v9 else "v8",
        "expected_format_version": 9 if is_v9 else 8,
        "expected_flags": EXPECTED_V9_FLAGS if is_v9 else EXPECTED_V8_FLAGS,
        "inc_enabled": not is_v9,
        "archive_paused": archive_paused,
        "round": rnd,
        "arm": arm,
        "label": spec["label"],
        "lanes": LANES,
        "workers": WORKERS,
        "w_per_lane": W_PER_LANE,
        "segment_bytes": spec["segment_bytes"],
        "target_sst_size": spec["target_sst_size"],
        "memtable_limit": spec["memtable_limit"],
        "spool_bytes": spec["spool_bytes"],
        "compaction": spec["compaction"],
        "archive_disk": spec["archive_disk"],
        "clients": spec["clients"],
        "warmup_secs": spec["warmup_secs"],
        "measure_secs": spec["measure_secs"],
        "latency_sample_every": spec["latency_sample_every"],
        "quiet_s": 0.75,
        "tokio_threads": TOKIO_THREADS,
        "p_global": P_GLOBAL,
    }


def build_plan() -> list[dict]:
    plan: list[dict] = []
    # Phase 1: 8 Release runs (E, #973 parity, 0s+2s, C=1024)
    for rnd, order in PHASE1_ORDERS:
        for mode in order:
            spec = ARMS["E"]
            plan.append(
                make_run_row(
                    run_id=f"p1_r{rnd}_{mode}_E",
                    phase="release_E_2s",
                    kind="release",
                    build_key="release",
                    mode=mode,
                    rnd=rnd,
                    arm="E",
                    spec=spec,
                )
            )
    # Phase 2: 6 Release runs (E_20s, 1 GiB/lane segments, 3s+20s, C=1024)
    for rnd, order in PHASE23_ORDERS:
        for mode in order:
            spec = ARMS["E_20s"]
            plan.append(
                make_run_row(
                    run_id=f"p2_r{rnd}_{mode}_E_20s",
                    phase="release_E_20s",
                    kind="release",
                    build_key="release",
                    mode=mode,
                    rnd=rnd,
                    arm="E_20s",
                    spec=spec,
                )
            )
    # Phase 3: 6 Release runs (D_ext, full pipeline, 3s+45s, C=1024)
    for rnd, order in PHASE23_ORDERS:
        for mode in order:
            spec = ARMS["D_ext"]
            plan.append(
                make_run_row(
                    run_id=f"p3_r{rnd}_{mode}_D_ext",
                    phase="release_D_ext_45s",
                    kind="release",
                    build_key="release",
                    mode=mode,
                    rnd=rnd,
                    arm="D_ext",
                    spec=spec,
                )
            )
    # Phase 4: 12 Release runs (Concurrency ladder: C=1, C=16, C=128, 3s+10s)
    for arm in ("C1", "C16", "C128"):
        spec = ARMS[arm]
        for rnd, order in PHASE4_ORDERS:
            for mode in order:
                plan.append(
                    make_run_row(
                        run_id=f"p4_r{rnd}_{mode}_{arm}",
                        phase=f"release_{arm}_10s",
                        kind="release",
                        build_key="release",
                        mode=mode,
                        rnd=rnd,
                        arm=arm,
                        spec=spec,
                    )
                )
    # Phase 5: 2 Release runs (V9_paused, 256m/512m/m8/20g/lev, 3s+15s, C=1024)
    for rnd in (1, 2):
        spec = ARMS["V9_paused"]
        plan.append(
            make_run_row(
                run_id=f"p5_r{rnd}_v9_paused",
                phase="release_V9_paused_15s",
                kind="release",
                build_key="release",
                mode="v9_paused",
                rnd=rnd,
                arm="V9_paused",
                spec=spec,
            )
        )
    # Phase 6: 4 bench diagnostic runs (rotation-pause breakdown ONLY)
    for arm in ("E_20s", "D_ext"):
        spec = ARMS[arm]
        for mode in ("v8_inc_on", "v9"):
            plan.append(
                make_run_row(
                    run_id=f"p6_diag_{mode}_{arm}",
                    phase="bench_rotation_diag",
                    kind="bench_diag",
                    build_key="bench",
                    mode=mode,
                    rnd=1,
                    arm=arm,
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
    run_cmd(["git", "checkout", "--force", "--detach", args.main_sha], cwd=REPO_MAIN)
    rustc_ver = run_cmd(["rustc", "--version"], cwd=REPO_MAIN, capture=True).stdout.strip()
    run_cmd(["git", "apply", "--check", str(p_cli)], cwd=REPO_MAIN)
    run_cmd(["git", "apply", str(p_cli)], cwd=REPO_MAIN)

    builds: dict[str, dict] = {}
    for key, feature_args in (
        ("release", ["--no-default-features"]),
        ("bench", ["--features", "bench"]),
    ):
        t0 = time.monotonic()
        run_cmd(
            [
                "cargo",
                "build",
                "--locked",
                "--release",
                "--package",
                "kv-engine",
                *feature_args,
                "--bin",
                "write-perf",
            ],
            cwd=REPO_MAIN,
        )
        secs = round(time.monotonic() - t0, 2)
        src = REPO_MAIN / "target" / "release" / "write-perf"
        dst = BIN_DIR / f"write-perf-{key}-{args.main_sha[:8]}"
        shutil.copy2(src, dst)
        builds[key] = {
            "sha": args.main_sha,
            "key": key,
            "path": str(dst),
            "sha256": sha256_file(dst),
            "build_secs": secs,
            "feature_args": feature_args,
            "rustc_version": rustc_ver,
            "patches": [{"name": p_cli.name, "sha256": args.patch_main_cli_sha256}],
        }
        print(f"Built {key} ({args.main_sha[:8]}) in {secs}s", flush=True)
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
    arch_v9idx_files, arch_v9idx_bytes = dir_stats(
        repo_path / "wal",
        lambda p: ".tmp" not in p.name and p.suffix == ".v9idx",
    )
    repo_file_count, repo_total_bytes = dir_stats(repo_path)

    rem_wal_count = 0
    rem_wal_bytes = 0
    for lane_id in range(lanes):
        expected_dir = lane1 if (lane_id % 2 == 1) else lane0
        expected_st_dev = ssd1_st_dev if (lane_id % 2 == 1) else ssd0_st_dev
        for p in sorted(expected_dir.glob(f"pitr-l{lane_id:02d}-*.wal")):
            st = p.stat()
            if st.st_dev != expected_st_dev:
                raise RuntimeError(f"lane {lane_id} WAL {p} st_dev={st.st_dev} != {expected_st_dev}")
            rem_wal_count += 1
            rem_wal_bytes += st.st_size

    return {
        "sst_count": sst_count,
        "sst_bytes": sst_bytes,
        "archived_wal_files": arch_wal_files,
        "archived_wal_bytes": arch_wal_bytes,
        "archived_seal_files": arch_seal_files,
        "archived_seal_bytes": arch_seal_bytes,
        "archived_v9idx_files": arch_v9idx_files,
        "archived_v9idx_bytes": arch_v9idx_bytes,
        "repo_file_count": repo_file_count,
        "repo_total_bytes": repo_total_bytes,
        "remaining_active_wal_count": rem_wal_count,
        "remaining_active_wal_bytes": rem_wal_bytes,
    }


def extract_rotation_events(run_id: str, row: dict, record: dict) -> tuple[list[dict], dict]:
    rfs = record.get("result", {}).get("rotation_flush_stall")
    if not rfs:
        return [], {}
    measure_window_ms = float(record.get("result", {}).get("measure_window_ms") or (row["measure_secs"] * 1000.0))
    ev_rows: list[dict] = []
    in_window_adm: list[float] = []
    in_window_total: list[float] = []
    in_window_trunc: list[float] = []
    in_window_create: list[float] = []
    in_window_manifest: list[float] = []
    cross_window = 0

    for ev in rfs.get("rotation_events", []):
        started = float(ev.get("started_offset_ms", 0.0))
        total_full = float(ev.get("seal_total_full_ms", 0.0))
        adm_clipped = float(ev.get("admission_stopped_clipped_ms", 0.0))
        is_cross = (started + total_full) > measure_window_ms or started < 0.0
        if is_cross:
            cross_window += 1
        else:
            in_window_adm.append(adm_clipped)
            in_window_total.append(total_full)
            in_window_trunc.append(float(ev.get("seal_truncate_sync_wal_full_ms", 0.0)))
            in_window_create.append(float(ev.get("seal_create_successor_wal_full_ms", 0.0)))
            in_window_manifest.append(float(ev.get("seal_persist_manifest_full_ms", 0.0)))
        ev_rows.append(
            {
                "run_id": run_id,
                "mode": row["mode"],
                "arm": row["arm"],
                "cross_window": is_cross,
                **ev,
            }
        )

    summary = {
        "total_events": len(ev_rows),
        "cross_window_excluded": cross_window,
        "in_window_events": len(in_window_total),
        "adm_stopped_p50_ms": percentile(in_window_adm, 50),
        "adm_stopped_p95_ms": percentile(in_window_adm, 95),
        "adm_stopped_p99_ms": percentile(in_window_adm, 99),
        "adm_stopped_max_ms": percentile(in_window_adm, 100),
        "seal_total_p50_ms": percentile(in_window_total, 50),
        "seal_total_p95_ms": percentile(in_window_total, 95),
        "seal_total_p99_ms": percentile(in_window_total, 99),
        "seal_total_max_ms": percentile(in_window_total, 100),
        "truncate_sync_p50_ms": percentile(in_window_trunc, 50),
        "create_successor_p50_ms": percentile(in_window_create, 50),
        "persist_manifest_p50_ms": percentile(in_window_manifest, 50),
    }
    return ev_rows, summary


def execute_run(
    row: dict, build: dict, ssd0_dev: str, ssd1_dev: str, ssd0_st_dev: int, ssd1_st_dev: int
) -> tuple[dict, list[dict], list[dict], dict]:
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
        "--pitr-format", row["pitr_format"],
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
        TOYKV_PITR_V8_INCREMENTAL_SEAL="1" if row["inc_enabled"] else "0",
    )
    if row["archive_paused"]:
        env["TOYKV_BENCH_V9_ARCHIVE_PAUSED"] = "1"

    devs = [ssd0_dev, ssd1_dev]
    out_dir = RESULTS_DIR / "runs" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = out_dir / "result.json"
    stderr_path = out_dir / "stderr.log"

    peak_rss_mib = 0.0
    sample_polls = 0
    grp_ticks = {g: 0 for g in THREAD_GROUPS}
    grp_io = {
        g: {"rchar": 0, "wchar": 0, "syscr": 0, "syscw": 0, "read_bytes": 0, "write_bytes": 0, "vol_cs": 0, "nonvol_cs": 0}
        for g in THREAD_GROUPS
    }
    grp_max_threads = {g: 0 for g in THREAD_GROUPS}
    proc: subprocess.Popen | None = None

    global _ACTIVE_PROC
    try:
        wait_idle(devs, quiet_s=float(row["quiet_s"]), timeout_s=60.0)
        with stdout_path.open("w") as stdout_f, stderr_path.open("w") as stderr_f:
            t_start = time.monotonic()
            proc = subprocess.Popen(
                cmd,
                stdout=stdout_f,
                stderr=stderr_f,
                env=env,
                text=True,
                start_new_session=True,
            )
            _ACTIVE_PROC = proc

            t_spawn = None
            spawn_deadline = t_start + 30.0
            while proc.poll() is None:
                cand = read_thread_snapshot(proc.pid, include_io_ctx=False)
                gc = count_groups(cand)
                if gc["worker"] >= row["workers"] and gc["tokio"] >= row["tokio_threads"]:
                    t_spawn = time.monotonic()
                    for g in THREAD_GROUPS:
                        grp_max_threads[g] = max(grp_max_threads[g], gc[g])
                    break
                if time.monotonic() >= spawn_deadline:
                    raise RuntimeError(
                        f"{run_id}: expected >= {row['workers']} wal-io-workers and >= {row['tokio_threads']} tokio threads"
                    )
                time.sleep(0.02)

            if t_spawn is None:
                rc, _ = wait4_with_timeout(proc, 5.0)
                raise RuntimeError(f"{run_id}: exited early (rc={rc}): {stderr_path.read_text()[:500]}")

            warmup_pad = 0.5 if warmup_s > 0 else 0.1
            target_t0 = t_spawn + warmup_s + warmup_pad
            while proc.poll() is None and time.monotonic() < target_t0:
                peak_rss_mib = max(peak_rss_mib, read_rss_mib(proc.pid))
                time.sleep(0.02)

            sample_t0 = time.monotonic()
            sample_start_utc = datetime.now(timezone.utc).isoformat()
            disk_before = read_all_diskstats(devs)
            proc_ticks_before = read_proc_ticks(proc.pid)
            last_snap = read_thread_snapshot(proc.pid, include_io_ctx=True)
            gc0 = count_groups(last_snap)
            for g in THREAD_GROUPS:
                grp_max_threads[g] = max(grp_max_threads[g], gc0[g])

            tail_pad = 1.0 if measure_s >= 4 else 0.5
            sample_dur_target = max(1.0, float(measure_s) - tail_pad)
            target_t1 = sample_t0 + sample_dur_target
            while proc.poll() is None and time.monotonic() < target_t1:
                time.sleep(0.05)
                cur = read_thread_snapshot(proc.pid, include_io_ctx=True)
                gc = count_groups(cur)
                for g in THREAD_GROUPS:
                    grp_max_threads[g] = max(grp_max_threads[g], gc[g])
                for tid, rec in cur.items():
                    prev = last_snap.get(tid)
                    g = rec["group"]
                    dt = rec["ticks"] if prev is None else max(0, rec["ticks"] - prev["ticks"])
                    grp_ticks[g] += dt
                    for k in ("rchar", "wchar", "syscr", "syscw", "read_bytes", "write_bytes", "vol_cs", "nonvol_cs"):
                        dv = rec[k] if prev is None else max(0, rec[k] - prev[k])
                        grp_io[g][k] += dv
                last_snap = cur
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
            raise RuntimeError(f"{run_id}: incomplete telemetry (polls={sample_polls})")

        if row["mode"] == "v8_inc_on":
            if grp_max_threads["inc_seal"] == 0:
                raise RuntimeError(f"{run_id}: v8_inc_on run observed 0 v8-inc-seal threads!")
        else:
            if grp_max_threads["inc_seal"] != 0 or grp_max_threads["inc_aux"] != 0:
                raise RuntimeError(
                    f"{run_id}: V9 run observed unexpected seal threads: "
                    f"seal={grp_max_threads['inc_seal']} aux={grp_max_threads['inc_aux']}"
                )

        dt_s = sample_t1 - sample_t0
        if dt_s < 0.7 * sample_dur_target:
            raise RuntimeError(f"{run_id}: sample window too short: dt_s={dt_s:.3f} target={sample_dur_target:.3f}")

        proc_delta_ticks = max(0, proc_ticks_after - proc_ticks_before)
        proc_sample_cpu_pct = 100.0 * (proc_delta_ticks / CLK_TCK) / dt_s
        grp_cpu_pct = {g: 100.0 * (grp_ticks[g] / CLK_TCK) / dt_s for g in THREAD_GROUPS}
        if grp_cpu_pct["tokio"] <= 0.0:
            raise RuntimeError(f"{run_id}: tokio_cpu_pct={grp_cpu_pct['tokio']} <= 0")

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
        if params.get("wal_format_version") != row["expected_format_version"]:
            raise RuntimeError(
                f"{run_id}: wal_format_version={params.get('wal_format_version')} != {row['expected_format_version']}"
            )
        if params.get("v8_header_flags") != row["expected_flags"]:
            raise RuntimeError(f"{run_id}: v8_header_flags={params.get('v8_header_flags')} != {row['expected_flags']}")
        if params.get("pitr_wal_lane_count") != lanes:
            raise RuntimeError(f"{run_id}: pitr_wal_lane_count={params.get('pitr_wal_lane_count')} != {lanes}")
        if params.get("v8_data_backend") != "worker":
            raise RuntimeError(f"{run_id}: v8_data_backend={params.get('v8_data_backend')} != 'worker'")

        deltas = diff_diskstats(disk_before, disk_after)
        m0 = device_metrics(deltas[ssd0_dev], dt_s)
        m1 = device_metrics(deltas[ssd1_dev], dt_s)
        agg_read_mib_s = round(m0["read_mib_s"] + m1["read_mib_s"], 2)
        agg_read_iops = round(m0["read_iops"] + m1["read_iops"], 1)
        agg_write_mib_s = round(m0["write_mib_s"] + m1["write_mib_s"], 2)
        agg_write_iops = round(m0["write_iops"] + m1["write_iops"], 1)

        res = record["result"]
        ops = int(res["ops"])
        ops_total_drain = int(res.get("ops_total_including_drain", ops))
        ops_in_drain = int(res.get("ops_completed_in_drain", max(0, ops_total_drain - ops)))
        tps = float(res["ops_per_sec"])
        proc_cpu_us_per_op = (res["process_cpu_user_ms"] + res["process_cpu_system_ms"]) * 1000.0 / ops if ops > 0 else None

        def pct_to_us(pct: float) -> float | None:
            return (pct / 100.0) * 1e6 / tps if tps > 0 else None

        inc_total_pct = grp_cpu_pct["inc_seal"] + grp_cpu_pct["inc_aux"]
        agg_read_bytes_per_op = round((agg_read_mib_s * MIB) / tps, 1) if tps > 0 else None
        agg_bytes_per_op = round((agg_write_mib_s * MIB) / tps, 1) if tps > 0 else None
        agg_iops_per_op = round(agg_write_iops / tps, 4) if tps > 0 else None
        device_wa = round(agg_bytes_per_op / LOGICAL_BYTES_PER_OP, 3) if agg_bytes_per_op is not None else None
        ru_maxrss_mib = round(ru_maxrss_kib / 1024.0, 2)
        lat = record["latency"]
        pitr_st = res.get("pitr_status_summary") or {}
        v9_tel = pitr_st.get("archive_telemetry") or {}

        ev_rows, rot_summary = extract_rotation_events(run_id, row, record)

        telemetry_rows = []
        for g in THREAD_GROUPS:
            io = grp_io[g]
            telemetry_rows.append(
                {
                    "run_id": run_id,
                    "phase": row["phase"],
                    "arm": row["arm"],
                    "mode": row["mode"],
                    "round": row["round"],
                    "group": g,
                    "max_threads": grp_max_threads[g],
                    "sample_dt_s": round(dt_s, 4),
                    "cpu_pct": round(grp_cpu_pct[g], 2),
                    "cpu_us_per_op": round(pct_to_us(grp_cpu_pct[g]), 4) if tps > 0 else None,
                    "rchar_mib_s": round(io["rchar"] / MIB / dt_s, 2),
                    "wchar_mib_s": round(io["wchar"] / MIB / dt_s, 2),
                    "read_bytes_mib_s": round(io["read_bytes"] / MIB / dt_s, 2),
                    "write_bytes_mib_s": round(io["write_bytes"] / MIB / dt_s, 2),
                    "syscr_per_s": round(io["syscr"] / dt_s, 1),
                    "syscw_per_s": round(io["syscw"] / dt_s, 1),
                    "vol_cs_per_s": round(io["vol_cs"] / dt_s, 1),
                    "nonvol_cs_per_s": round(io["nonvol_cs"] / dt_s, 1),
                }
            )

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
            "grp_max_threads": grp_max_threads,
            "grp_cpu_pct": {g: round(grp_cpu_pct[g], 2) for g in THREAD_GROUPS},
            "proc_sample_cpu_pct": round(proc_sample_cpu_pct, 2),
            "disk_ssd0": m0,
            "disk_ssd1": m1,
            "fs_audit": fs_audit,
            "pitr_status_summary": pitr_st,
            "rotation_summary": rot_summary,
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "ops": ops,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(proc_cpu_us_per_op, 3) if proc_cpu_us_per_op is not None else None,
        }
        (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

        out_row = {
            "run_id": run_id,
            "phase": row["phase"],
            "kind": row["kind"],
            "build_key": row["build_key"],
            "mode": row["mode"],
            "pitr_format": row["pitr_format"],
            "wal_format_version": params.get("wal_format_version"),
            "archive_paused": row["archive_paused"],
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
            "clients": row["clients"],
            "ops": ops,
            "ops_total_including_drain": ops_total_drain,
            "ops_completed_in_drain": ops_in_drain,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(proc_cpu_us_per_op, 3) if proc_cpu_us_per_op is not None else None,
            "worker_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["worker"]), 4) if tps > 0 else None,
            "tokio_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["tokio"]), 4) if tps > 0 else None,
            "inc_seal_main_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["inc_seal"]), 4) if tps > 0 else None,
            "inc_aux_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["inc_aux"]), 4) if tps > 0 else None,
            "inc_total_cpu_us_per_op": round(pct_to_us(inc_total_pct), 4) if tps > 0 else None,
            "v9_archive_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["v9_archive"]), 4) if tps > 0 else None,
            "other_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["other"]), 4) if tps > 0 else None,
            "inc_seal_threads_max": grp_max_threads["inc_seal"],
            "inc_aux_threads_max": grp_max_threads["inc_aux"],
            "v9_archive_threads_max": grp_max_threads["v9_archive"],
            "inc_seal_read_bytes_mib_s": round(grp_io["inc_seal"]["read_bytes"] / MIB / dt_s, 2),
            "v9_archive_rchar_mib_s": round(grp_io["v9_archive"]["rchar"] / MIB / dt_s, 2),
            "v9_archive_read_bytes_mib_s": round(grp_io["v9_archive"]["read_bytes"] / MIB / dt_s, 2),
            "p50_ms": lat["p50_ms"],
            "p99_ms": lat["p99_ms"],
            "p999_ms": lat["p999_ms"],
            "max_ms": lat.get("max_ms"),
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_polls": sample_polls,
            "ssd0_read_mib_s": m0["read_mib_s"],
            "ssd1_read_mib_s": m1["read_mib_s"],
            "agg_read_mib_s": agg_read_mib_s,
            "agg_read_iops": agg_read_iops,
            "agg_read_bytes_per_op": agg_read_bytes_per_op,
            "ssd0_write_mib_s": m0["write_mib_s"],
            "ssd1_write_mib_s": m1["write_mib_s"],
            "agg_write_mib_s": agg_write_mib_s,
            "agg_write_iops": agg_write_iops,
            "agg_bytes_per_op": agg_bytes_per_op,
            "agg_iops_per_op": agg_iops_per_op,
            "device_wa": device_wa,
            "sst_count": fs_audit["sst_count"],
            "archived_wal_files": fs_audit["archived_wal_files"],
            "archived_wal_bytes": fs_audit["archived_wal_bytes"],
            "archived_seal_files": fs_audit["archived_seal_files"],
            "archived_v9idx_files": fs_audit["archived_v9idx_files"],
            "remaining_active_wal_count": fs_audit["remaining_active_wal_count"],
            "remaining_active_wal_bytes": fs_audit["remaining_active_wal_bytes"],
            "pitr_active_wal_bytes": pitr_st.get("active_wal_bytes"),
            "pitr_sealed_unarchived_wal_bytes": pitr_st.get("sealed_unarchived_wal_bytes"),
            "pitr_source_spool_bytes": pitr_st.get("source_spool_bytes"),
            "pitr_archive_lag_bytes": pitr_st.get("archive_lag_bytes"),
            "v9_archived_wal_bytes_total": v9_tel.get("archived_wal_bytes_total"),
            "v9_archived_generations_total": v9_tel.get("archived_generations_total"),
            "v9_archived_segments_total": v9_tel.get("archived_segments_total"),
            "v9_archive_throughput_mib_s": (
                round(v9_tel["archive_throughput_bytes_per_sec"] / MIB, 2)
                if "archive_throughput_bytes_per_sec" in v9_tel
                else None
            ),
            "v9_backlog_slope_mib_s": (
                round(v9_tel["backlog_slope_bytes_per_sec"] / MIB, 2)
                if "backlog_slope_bytes_per_sec" in v9_tel
                else None
            ),
            "v9_oldest_gen_age_ms": v9_tel.get("oldest_unarchived_generation_age_ms"),
            "v9_pending_generations": v9_tel.get("pending_generations"),
            "rot_in_window_events": rot_summary.get("in_window_events"),
            "rot_adm_stopped_p50_ms": rot_summary.get("adm_stopped_p50_ms"),
            "rot_adm_stopped_p95_ms": rot_summary.get("adm_stopped_p95_ms"),
            "rot_adm_stopped_p99_ms": rot_summary.get("adm_stopped_p99_ms"),
            "rot_adm_stopped_max_ms": rot_summary.get("adm_stopped_max_ms"),
            "rot_seal_total_p50_ms": rot_summary.get("seal_total_p50_ms"),
            "rot_seal_total_max_ms": rot_summary.get("seal_total_max_ms"),
        }
        return out_row, telemetry_rows, ev_rows, rot_summary
    finally:
        stop_and_reap(proc)
        if _ACTIVE_PROC is proc:
            _ACTIVE_PROC = None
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
    def _handle_termination(signum, _frame):
        if _ACTIVE_PROC is not None and _ACTIVE_PROC.returncode is None:
            _signal_proc_group(_ACTIVE_PROC, signal.SIGTERM)
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, _handle_termination)
    signal.signal(signal.SIGINT, _handle_termination)

    parser = argparse.ArgumentParser()
    parser.add_argument("--main-sha", required=True)
    parser.add_argument("--patch-main-cli", type=Path, required=True)
    parser.add_argument("--patch-main-cli-sha256", required=True)
    args = parser.parse_args()

    # Run all read-only preflight checks before creating RESULTS_DIR so a failed
    # preflight never blocks retries with a stale output directory.
    machine_type = gcp_metadata("instance/machine-type").rsplit("/", 1)[-1]
    zone = gcp_metadata("instance/zone").rsplit("/", 1)[-1]
    if machine_type != EXPECTED_MACHINE_TYPE:
        raise RuntimeError(f"MACHINE TYPE GATE FAILED: {machine_type!r} != {EXPECTED_MACHINE_TYPE!r}")

    aff = set(os.sched_getaffinity(0))
    if aff != EXPECTED_CPUS:
        raise RuntimeError(f"CPU AFFINITY GATE FAILED: {sorted(aff)} != {sorted(EXPECTED_CPUS)}")

    ssd0_src, ssd0_dev, ssd0_st_dev = verify_mount(SSD0_MOUNT)
    ssd1_src, ssd1_dev, ssd1_st_dev = verify_mount(SSD1_MOUNT)
    if ssd0_dev == ssd1_dev or ssd0_st_dev == ssd1_st_dev:
        raise RuntimeError(f"Expected distinct NVMe devices, got {ssd0_dev} / {ssd1_dev}")

    rustc_ver = run_cmd(["rustc", "--version"], capture=True).stdout.strip()

    if RESULTS_DIR.exists():
        raise RuntimeError(f"Refusing to overwrite existing RESULTS_DIR: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=False)

    try:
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
            "main_sha": args.main_sha,
            "patch_main_cli_sha256": args.patch_main_cli_sha256,
        }
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

        plan = build_plan()
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")
    except BaseException:
        shutil.rmtree(RESULTS_DIR, ignore_errors=True)
        raise

    started = 0
    completed = 0
    export_complete = False
    fio_gate_passed = False
    err_msg = None
    rows_out: list[dict] = []
    telemetry_out: list[dict] = []
    rot_events_out: list[dict] = []
    rot_summaries: dict[str, dict] = {}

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

        print("=== Building release + bench binaries ===", flush=True)
        builds = build_binaries(args)
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")
        print("=== Builds complete ===", flush=True)

        for idx, row in enumerate(plan, 1):
            started += 1
            print(f"[{idx}/{len(plan)}] {row['run_id']} ({row['build_key']}, {row['mode']})", flush=True)
            out_row, t_rows, ev_rows, rot_sum = execute_run(
                row, builds[row["build_key"]], ssd0_dev, ssd1_dev, ssd0_st_dev, ssd1_st_dev
            )
            rows_out.append(out_row)
            telemetry_out.extend(t_rows)
            rot_events_out.extend(ev_rows)
            if rot_sum:
                rot_summaries[row["run_id"]] = rot_sum
            completed += 1
            write_csv(RESULTS_DIR / "runs.partial.csv", rows_out)
            write_csv(RESULTS_DIR / "thread_telemetry.partial.csv", telemetry_out)
            if rot_events_out:
                write_csv(RESULTS_DIR / "rotation_events.partial.csv", rot_events_out)

        write_csv(RESULTS_DIR / "runs.csv", rows_out)
        write_csv(RESULTS_DIR / "thread_telemetry.csv", telemetry_out)
        write_csv(RESULTS_DIR / "rotation_events.csv", rot_events_out)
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
                    "rotation_diag_runs": sorted(rot_summaries.keys()),
                    "rotation_summaries": rot_summaries,
                    "main_sha": args.main_sha,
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
