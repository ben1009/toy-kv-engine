#!/usr/bin/env python3
"""Same-host Z3 22-vCPU 3-SSD V9 Experiment A: Foreground CPU attribution (T=10/16/20, 4L2W, C=3).

Builds 2 binaries from one pinned main SHA + SHA-256-verified v9-22vcpu-cli.patch:
- release: uninstrumented Release (--no-default-features) -> pure controls (12 runs)
- bench:   --features bench + debug=true + strip=false + frame pointers -> diagnostics & perf (12 runs)

Fixed parameters across all 24 runs:
  22 vCPU, 4L2W (W/lane=256, W_total=1024), P=4, C=1024, 1 KiB values,
  1 GiB/lane segment, 2 GiB target SST, memtable_limit=8, 20 GiB spool,
  H4 off, TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=3, archive_disk=ssd2,
  latency_sample_every=16.

Phases (24 total runs):
- Phase 1 (rel_hotpath_2s, 6 runs):    release, 0s+2s, none, T=10/16/20 x 2 counterbalanced rounds
- Phase 2 (rel_full_45s, 6 runs):      release, 3s+45s, leveled, T=10/16/20 x 2 counterbalanced rounds
- Phase 3 (bench_hotpath_2s, 3 runs):  bench + mutex/cpu/sync diag, 0s+2s, none, T=10/16/20
- Phase 4 (bench_full_45s, 3 runs):    bench + mutex/cpu/sync diag, 3s+45s, leveled, T=10/16/20
- Phase 5 (perf_hotpath_10s, 3 runs):  bench (diag flags off) + perf stat/record, 0s+10s, none, T=10/16/20
- Phase 6 (perf_full_30s, 3 runs):     bench (diag flags off) + perf stat/record, 3s+30s, leveled, T=10/16/20
"""

from __future__ import annotations

import argparse
import csv
import errno
import fcntl
import hashlib
import json
import math
import os
import platform
import re
import shutil
import signal
import stat
import subprocess
import tarfile
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

EXPECTED_MACHINE_TYPE = "z3-highmem-22-highlssd"
EXPECTED_CPUS = frozenset(range(22))
EXPECTED_V9_FLAGS = 3  # PACKED_DATA | MULTI_LANE
ARCHIVE_MAX_CONCURRENCY = 2

FIO_MIN_BW_MIB_S = 1000.0
FIO_MAX_FSYNC_MEAN_US = 40.0
FIO_MAX_BW_DIFF_RATIO = 0.15

SSD0_MOUNT = Path("/mnt/ssd0")
SSD1_MOUNT = Path("/mnt/ssd1")
SSD2_MOUNT = Path("/mnt/ssd2")
SSD_LOCK_DIR = Path("/run/toykv-bench")
SSD_LOCK_PATH = SSD_LOCK_DIR / "ssd.lock"

BOOT_WORK_DIR = Path.home() / "bench-work"
BIN_DIR = BOOT_WORK_DIR / "bins"
REPO_MAIN = BOOT_WORK_DIR / "repo-main"
RESULTS_ROOT = Path.home() / "bench-results"
RESULTS_DIR = RESULTS_ROOT / "z3-v9-pr1011-ab"
ARCHIVE_PATH = RESULTS_ROOT / "z3-v9-pr1011-ab.tgz"
ARCHIVE_SHA_PATH = RESULTS_ROOT / "z3-v9-pr1011-ab.tgz.sha256"
FIXED_ARCHIVE_CONCURRENCY = 3

REPO_URL = "https://github.com/ben1009/toy-kv-engine.git"

MIB = 1024 * 1024
GIB = 1024 * MIB

VALUE_SIZE = 1024
LOGICAL_BYTES_PER_OP = 21 + VALUE_SIZE
P_GLOBAL = 4
CLIENTS = 1024
SEGMENT_BYTES = 1 * GIB
TARGET_SST_SIZE = 2 * GIB
MEMTABLE_LIMIT = 8
SPOOL_BYTES = 20 * GIB

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
THREAD_GROUPS = ("worker", "tokio", "v9_archive", "bg_lsm", "inc_seal", "inc_aux", "other")

ARMS = {
    "A_T10": {"short": "A10", "variant": "A", "vcpus": 22, "lanes": 4, "workers": 2, "w_per_lane": 256, "tokio_threads": 10, "affinity_mode": "default", "archive_disk": "ssd2", "archive_max_concurrency": FIXED_ARCHIVE_CONCURRENCY},
    "B_T10": {"short": "B10", "variant": "B", "vcpus": 22, "lanes": 4, "workers": 2, "w_per_lane": 256, "tokio_threads": 10, "affinity_mode": "default", "archive_disk": "ssd2", "archive_max_concurrency": FIXED_ARCHIVE_CONCURRENCY},
    "A_T20": {"short": "A20", "variant": "A", "vcpus": 22, "lanes": 4, "workers": 2, "w_per_lane": 256, "tokio_threads": 20, "affinity_mode": "default", "archive_disk": "ssd2", "archive_max_concurrency": FIXED_ARCHIVE_CONCURRENCY},
    "B_T20": {"short": "B20", "variant": "B", "vcpus": 22, "lanes": 4, "workers": 2, "w_per_lane": 256, "tokio_threads": 20, "affinity_mode": "default", "archive_disk": "ssd2", "archive_max_concurrency": FIXED_ARCHIVE_CONCURRENCY},
}

ARM_LIST = ("A_T10", "B_T10", "A_T20", "B_T20")
ROUND_ORDERS_3 = (
    (1, ("A_T10", "B_T10", "A_T20", "B_T20")),
    (2, ("B_T10", "A_T10", "B_T20", "A_T20")),
    (3, ("A_T10", "B_T10", "A_T20", "B_T20")),
)
ROUND_ORDERS_1 = (
    (1, ("A_T10", "B_T10", "A_T20", "B_T20")),
)

PHASES = (
    {"phase": "rel_hotpath_2s",   "build": "release", "diag": False, "perf": False, "perf_stat": False, "warmup_secs": 0, "measure_secs": 2,  "compaction": "none",    "latency_sample_every": 16, "rounds": ROUND_ORDERS_3, "quiet_s": 0.75},
    {"phase": "rel_full_45s",     "build": "release", "diag": False, "perf": False, "perf_stat": False, "warmup_secs": 3, "measure_secs": 45, "compaction": "leveled", "latency_sample_every": 16, "rounds": ROUND_ORDERS_3, "quiet_s": 1.5},
    {"phase": "bench_hotpath_2s", "build": "bench",   "diag": True,  "perf": False, "perf_stat": True,  "warmup_secs": 0, "measure_secs": 2,  "compaction": "none",    "latency_sample_every": 16, "wal_cpu_attr_sample_every": 256,  "stage_probe_sample_every": 256,  "mvcc_pub_sample_every": 4096, "rounds": ROUND_ORDERS_1, "quiet_s": 0.75, "perf_delay_s": 0.3,  "perf_stat_s": 1.2},
    {"phase": "bench_full_45s",   "build": "bench",   "diag": True,  "perf": False, "perf_stat": True,  "warmup_secs": 3, "measure_secs": 45, "compaction": "leveled", "latency_sample_every": 16, "wal_cpu_attr_sample_every": 4096, "stage_probe_sample_every": 4096, "mvcc_pub_sample_every": 4096, "rounds": ROUND_ORDERS_1, "quiet_s": 1.5,  "perf_delay_s": 10.0, "perf_stat_s": 20.0},
)


def run_cmd(
    cmd,
    *,
    cwd=None,
    env=None,
    capture=False,
    check=True,
    timeout: float | None = 300.0,
):
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        env=env,
        text=True,
        capture_output=capture,
        check=check,
        timeout=timeout,
        shell=False,
    )


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_cpulist(text: str) -> list[int]:
    cpus: set[int] = set()
    for part in text.strip().split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.update(range(int(lo), int(hi) + 1))
        else:
            cpus.add(int(part))
    return sorted(cpus)


def discover_core_pairs() -> tuple[list[list[int]], dict[int, list[int]]]:
    seen: set[tuple[int, ...]] = set()
    cores: list[list[int]] = []
    for cpu in sorted(EXPECTED_CPUS):
        sib_path = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        if not sib_path.is_file():
            raise RuntimeError(f"Missing CPU topology file: {sib_path}")
        pair = tuple(parse_cpulist(sib_path.read_text()))
        if pair not in seen:
            seen.add(pair)
            cores.append(list(pair))
    cores.sort(key=lambda c: c[0])
    all_cpus = sorted(c for pair in cores for c in pair)
    if set(all_cpus) != EXPECTED_CPUS:
        raise RuntimeError(f"Unexpected CPU topology: cores={cores}")

    def pick_vcpus(target: int) -> list[int]:
        if target == 22:
            return list(all_cpus)
        picked: list[int] = []
        for pair in cores:
            if len(picked) + len(pair) <= target:
                picked.extend(pair)
        if len(picked) != target:
            raise RuntimeError(f"Could not select {target} whole-core vCPUs from topology {cores}")
        return sorted(picked)

    return cores, {16: pick_vcpus(16), 22: pick_vcpus(22)}


def read_proc_cpus_allowed(pid: int) -> list[int] | None:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("Cpus_allowed_list:"):
                return parse_cpulist(line.split(":", 1)[1].strip())
    except OSError:
        pass
    return None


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
    src = run_cmd(["findmnt", "-no", "SOURCE", str(mount)], capture=True, timeout=30.0).stdout.strip()
    fs, opts = run_cmd(["findmnt", "-no", "FSTYPE,OPTIONS", str(mount)], capture=True, timeout=30.0).stdout.split()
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
        "read_mib_s": round((delta["sectors_read"] * 512.0) / MIB / dt_s, 2),
        "read_iops": round(reads / dt_s, 1),
        "read_await_ms": round(delta["read_ticks"] / reads, 3) if reads > 0 else None,
        "write_mib_s": round((delta["sectors_written"] * 512.0) / MIB / dt_s, 2),
        "write_iops": round(writes / dt_s, 1),
        "avg_qd": round(delta["weighted_io_ms"] / dt_ms, 3),
        "write_await_ms": round(delta["write_ticks"] / writes, 3) if writes > 0 else None,
        "flush_iops": round(flushes / dt_s, 1),
        "util_pct": round(100.0 * delta["io_ms"] / dt_ms, 2),
    }


def flush_filesystems() -> None:
    mounts = [str(m) for m in (SSD0_MOUNT, SSD1_MOUNT, SSD2_MOUNT) if m.exists()]
    if mounts:
        run_cmd(["sync", "-f", *mounts], timeout=60.0)


def wait_idle(devs: list[str], quiet_s: float = 0.75, timeout_s: float = 60.0) -> None:
    # Flush delayed ext4 metadata writeback from prior-run directory removal before polling diskstats.
    flush_filesystems()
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
    if comm.startswith("v8-pitr-archive") or comm.startswith("v9-verify"):
        return "v9_archive"
    if comm.startswith("kv-background-r") or comm.startswith("memtable-drop"):
        return "bg_lsm"
    if comm.startswith("v8-inc-seal"):
        return "inc_seal"
    if comm.startswith("v8-inc-aux"):
        return "inc_aux"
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
            timeout=180.0,
        )
        data = json.loads(proc.stdout)
        job = data["jobs"][0]
        w = job["write"]
        sync = job.get("sync", {})
        return {
            "label": label,
            "write_mib_s": round(w["bw_bytes"] / MIB, 2),
            "write_iops": round(w["iops"], 1),
            "write_clat_mean_us": round(w["clat_ns"]["mean"] / 1000.0, 2),
            "write_clat_p99_us": round(w["clat_ns"]["percentile"]["99.000000"] / 1000.0, 2),
            "fdatasync_mean_us": round(sync["lat_ns"]["mean"] / 1000.0, 2) if "lat_ns" in sync else None,
            "fdatasync_p99_us": round(sync["lat_ns"]["percentile"]["99.000000"] / 1000.0, 2) if "lat_ns" in sync else None,
        }
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def check_fio_gate(fio0: dict, fio1: dict, fio2: dict) -> dict:
    items = [("ssd0", fio0), ("ssd1", fio1), ("ssd2", fio2)]
    bws = [float(f["write_mib_s"]) for _, f in items]
    bw_diff_ratio = (max(bws) - min(bws)) / max(bws) if max(bws) > 0 else 1.0
    reasons = []
    for name, f in items:
        bw = float(f["write_mib_s"])
        fs = f["fdatasync_mean_us"]
        if bw < FIO_MIN_BW_MIB_S:
            reasons.append(f"{name} write_mib_s={bw} < {FIO_MIN_BW_MIB_S}")
        if fs is None or float(fs) > FIO_MAX_FSYNC_MEAN_US:
            reasons.append(f"{name} fdatasync_mean_us={fs} > {FIO_MAX_FSYNC_MEAN_US}")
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


def mean_val(values: list[float]) -> float | None:
    if not values:
        return None
    return round(sum(values) / len(values), 3)


def safe_print(msg: str) -> None:
    try:
        print(msg, flush=True)
    except BrokenPipeError:
        pass


def build_affinity_layout(arm_spec: dict, cores: list[list[int]]) -> dict[str, list[list[int]] | list[int] | None]:
    if len(cores) != 11 or any(len(pair) != 2 for pair in cores):
        raise RuntimeError(f"Expected 11 SMT core pairs on Z3-22, got {cores}")
    mode = arm_spec["affinity_mode"]
    t_cnt = int(arm_spec["tokio_threads"])
    if mode == "default":
        return {"worker_slots": None, "tokio_slots": None, "bg_cpus": None}
    # Core 0 is dedicated to the 2 WAL I/O workers in all non-default arms.
    worker_slots = [[cores[0][0]], [cores[0][1]]]
    if mode == "separated" and t_cnt == 10:
        # 10 Tokio workers on primary siblings of cores 1..10 (zero SMT sharing among Tokio).
        tokio_slots = [[cores[i][0]] for i in range(1, 11)]
        bg_cpus = sorted(cores[i][1] for i in range(1, 11))
    elif mode == "separated" and t_cnt == 16:
        # 16 Tokio workers 1:1 on cores 1..8 (8 full cores); bg isolated on cores 9..10 (2 full cores).
        tokio_slots = [[c] for i in range(1, 9) for c in cores[i]]
        bg_cpus = sorted(c for i in range(9, 11) for c in cores[i])
    elif mode == "pinned_nomig" and t_cnt == 20:
        # 20 Tokio workers 1:1 on cores 1..10 (zero migration, zero overlap with core 0 WAL workers).
        tokio_slots = [[c] for i in range(1, 11) for c in cores[i]]
        bg_cpus = sorted(c for i in range(8, 11) for c in cores[i])
    else:
        raise RuntimeError(f"Unsupported affinity layout: mode={mode} tokio_threads={t_cnt}")
    return {"worker_slots": worker_slots, "tokio_slots": tokio_slots, "bg_cpus": bg_cpus}


class AffinityEnforcer:
    """Pins worker/tokio threads to deterministic CPU slots and bg threads to bg_cpus.

    Note: Linux `/proc/<tid>/comm` merges Tokio runtime workers and blocking-pool
    threads under the `tokio-rt-worker*` prefix, so future strict 1:1 pinning runs
    should distinguish them (e.g., via custom `thread_name_fn` in `write-perf`).
    """

    def __init__(self, layout: dict) -> None:
        self.worker_slots: list[list[int]] | None = layout.get("worker_slots")
        self.tokio_slots: list[list[int]] | None = layout.get("tokio_slots")
        self.bg_cpus: set[int] | None = set(layout["bg_cpus"]) if layout.get("bg_cpus") is not None else None
        self.enabled = self.worker_slots is not None and self.tokio_slots is not None
        self.worker_tid_slot: dict[int, int] = {}
        self.tokio_tid_slot: dict[int, int] = {}
        self.pin_events = 0
        self.mismatches = 0
        self.tokio_verified_ok = 0
        self.worker_verified_ok = 0
        self.worker_slot_overflow_events = 0
        self.tokio_slot_overflow_events = 0
        self.max_threads_per_cpu = 0
        self.peak_cpu_occupancy: dict[int, int] = {}

    def _assign_slots(self, active_tids: list[int], tid_map: dict[int, int], slots: list[list[int]]) -> int:
        active_set = set(active_tids)
        for old_tid in list(tid_map.keys()):
            if old_tid not in active_set:
                del tid_map[old_tid]
        slot_counts = [0] * len(slots)
        for s_idx in tid_map.values():
            slot_counts[s_idx] += 1
        overflow_events = 0
        for tid in sorted(active_tids):
            if tid in tid_map:
                continue
            free_slots = [i for i, c in enumerate(slot_counts) if c == 0]
            if free_slots:
                chosen = free_slots[0]
            else:
                # Spread overflow threads across the least-loaded slot and record the collision.
                chosen = min(range(len(slots)), key=lambda i: (slot_counts[i], i))
                overflow_events += 1
            tid_map[tid] = chosen
            slot_counts[chosen] += 1
        return overflow_events

    def apply(self, snap: dict[int, dict], *, verify: bool = False) -> None:
        if not self.enabled:
            return
        assert self.worker_slots is not None and self.tokio_slots is not None
        worker_tids = [tid for tid, rec in snap.items() if rec["group"] == "worker"]
        tokio_tids = [tid for tid, rec in snap.items() if rec["group"] == "tokio"]
        self.worker_slot_overflow_events += self._assign_slots(worker_tids, self.worker_tid_slot, self.worker_slots)
        self.tokio_slot_overflow_events += self._assign_slots(tokio_tids, self.tokio_tid_slot, self.tokio_slots)

        cpu_counts: dict[int, int] = {}
        for tid in worker_tids:
            target = set(self.worker_slots[self.worker_tid_slot[tid]])
            for c in target:
                cpu_counts[c] = cpu_counts.get(c, 0) + 1
            try:
                cur = os.sched_getaffinity(tid)
                if cur != target:
                    os.sched_setaffinity(tid, target)
                    self.pin_events += 1
                    cur = os.sched_getaffinity(tid)
                if verify:
                    if cur == target:
                        self.worker_verified_ok += 1
                    else:
                        self.mismatches += 1
            except (ProcessLookupError, FileNotFoundError):
                continue

        for tid in tokio_tids:
            target = set(self.tokio_slots[self.tokio_tid_slot[tid]])
            for c in target:
                cpu_counts[c] = cpu_counts.get(c, 0) + 1
            try:
                cur = os.sched_getaffinity(tid)
                if cur != target:
                    os.sched_setaffinity(tid, target)
                    self.pin_events += 1
                    cur = os.sched_getaffinity(tid)
                if verify:
                    if cur == target:
                        self.tokio_verified_ok += 1
                    else:
                        self.mismatches += 1
            except (ProcessLookupError, FileNotFoundError):
                continue

        for c, cnt in cpu_counts.items():
            if cnt > self.peak_cpu_occupancy.get(c, 0):
                self.peak_cpu_occupancy[c] = cnt
            if cnt > self.max_threads_per_cpu:
                self.max_threads_per_cpu = cnt

        if self.bg_cpus is not None:
            for tid, rec in snap.items():
                if rec["group"] in ("v9_archive", "bg_lsm", "other"):
                    try:
                        cur = os.sched_getaffinity(tid)
                        if cur != self.bg_cpus:
                            os.sched_setaffinity(tid, self.bg_cpus)
                            self.pin_events += 1
                    except (ProcessLookupError, FileNotFoundError):
                        continue

    def summary(self) -> dict:
        return {
            "enabled": self.enabled,
            "pin_events": self.pin_events,
            "mismatches": self.mismatches,
            "tokio_verified_ok": self.tokio_verified_ok,
            "worker_verified_ok": self.worker_verified_ok,
            "tokio_slot_overflow_events": self.tokio_slot_overflow_events,
            "worker_slot_overflow_events": self.worker_slot_overflow_events,
            "max_threads_per_cpu": self.max_threads_per_cpu,
            "peak_cpu_occupancy": {str(k): v for k, v in sorted(self.peak_cpu_occupancy.items())},
        }


def build_plan(vcpu_map: dict[int, list[int]], cores: list[list[int]] | None = None) -> list[dict]:
    plan: list[dict] = []
    for ph in PHASES:
        phase = ph["phase"]
        for rnd, order in ph["rounds"]:
            for arm_name in order:
                spec = ARMS[arm_name]
                pinned = vcpu_map[spec["vcpus"]]
                aff_layout = build_affinity_layout(spec, cores) if cores is not None else {"worker_slots": None, "tokio_slots": None, "bg_cpus": None}
                plan.append(
                    {
                        "run_id": f"{phase}_r{rnd}_{arm_name}",
                        "phase": phase,
                        "build": f"{ph['build']}_{spec['variant'].lower()}",
                        "variant": spec["variant"],
                        "diag": ph["diag"],
                        "perf": ph["perf"],
                        "perf_stat": ph.get("perf_stat", False),
                        "perf_delay_s": ph.get("perf_delay_s"),
                        "perf_stat_s": ph.get("perf_stat_s"),
                        "perf_rec_s": ph.get("perf_rec_s"),
                        "round": rnd,
                        "arm": arm_name,
                        "arm_short": spec["short"],
                        "affinity_mode": spec["affinity_mode"],
                        "affinity_layout": aff_layout,
                        "vcpus": spec["vcpus"],
                        "pinned_cpus": pinned,
                        "pinned_cpus_csv": ",".join(str(c) for c in pinned),
                        "lanes": spec["lanes"],
                        "workers": spec["workers"],
                        "w_per_lane": spec["w_per_lane"],
                        "w_total": spec["lanes"] * spec["w_per_lane"],
                        "tokio_threads": spec["tokio_threads"],
                        "p_global": P_GLOBAL,
                        "clients": CLIENTS,
                        "segment_bytes": SEGMENT_BYTES,
                        "target_sst_size": TARGET_SST_SIZE,
                        "memtable_limit": MEMTABLE_LIMIT,
                        "spool_bytes": SPOOL_BYTES,
                        "compaction": ph["compaction"],
                        "archive_disk": spec["archive_disk"],
                        "warmup_secs": ph["warmup_secs"],
                        "measure_secs": ph["measure_secs"],
                        "latency_sample_every": ph["latency_sample_every"],
                        "wal_cpu_attr_sample_every": ph.get("wal_cpu_attr_sample_every"),
                        "stage_probe_sample_every": ph.get("stage_probe_sample_every"),
                        "mvcc_pub_sample_every": ph.get("mvcc_pub_sample_every"),
                        "archive_max_concurrency": spec["archive_max_concurrency"],
                        "quiet_s": ph["quiet_s"],
                    }
                )
    return plan


def resolve_build_patches(args) -> dict[str, tuple[str, Path, str]]:
    specs = (
        ("release_a", args.sha_a, args.patch_a, args.patch_a_sha256),
        ("release_b", args.sha_b, args.patch_b, args.patch_b_sha256),
        ("bench_a",   args.sha_a, args.bench_patch_a, args.bench_patch_a_sha256),
        ("bench_b",   args.sha_b, args.bench_patch_b, args.bench_patch_b_sha256),
    )
    out: dict[str, tuple[str, Path, str]] = {}
    for key, sha, raw_path, expected_sha in specs:
        p = raw_path.resolve(strict=True)
        actual_sha = sha256_file(p)
        if actual_sha != expected_sha:
            raise RuntimeError(f"{key} patch SHA-256 mismatch: {actual_sha} != {expected_sha}")
        out[key] = (sha, p, actual_sha)
    return out


def build_binaries(args) -> dict:
    patches = resolve_build_patches(args)

    BIN_DIR.mkdir(parents=True, exist_ok=True)
    if REPO_MAIN.exists():
        shutil.rmtree(REPO_MAIN)
    run_cmd(["git", "clone", "--no-checkout", REPO_URL, str(REPO_MAIN)], timeout=300.0)
    run_cmd(["git", "checkout", "--force", "--detach", args.sha_a], cwd=REPO_MAIN, timeout=120.0)
    rustc_ver = run_cmd(["rustc", "--version"], cwd=REPO_MAIN, capture=True, timeout=30.0).stdout.strip()

    bench_env = {
        "CARGO_PROFILE_RELEASE_DEBUG": "true",
        "CARGO_PROFILE_RELEASE_STRIP": "false",
        "RUSTFLAGS": "-C force-frame-pointers=yes",
    }
    build_matrix = (
        ("release_a", ["--no-default-features"], {}),
        ("release_b", ["--no-default-features"], {}),
        ("bench_a",   ["--features", "bench"],   bench_env),
        ("bench_b",   ["--features", "bench"],   bench_env),
    )

    out: dict = {}
    for key, feature_args, extra_env in build_matrix:
        sha, p_cli, p_sha = patches[key]
        run_cmd(["git", "checkout", "--force", "--detach", sha], cwd=REPO_MAIN, timeout=120.0)
        run_cmd(["git", "reset", "--hard", sha], cwd=REPO_MAIN, timeout=60.0)
        run_cmd(["git", "clean", "-fdx", "-e", "target"], cwd=REPO_MAIN, timeout=60.0)
        run_cmd(["git", "apply", "--check", str(p_cli)], cwd=REPO_MAIN, timeout=60.0)
        run_cmd(["git", "apply", str(p_cli)], cwd=REPO_MAIN, timeout=60.0)
        env = dict(os.environ)
        env.update(extra_env)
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
            env=env,
            timeout=1200.0,
        )
        secs = round(time.monotonic() - t0, 2)
        src = REPO_MAIN / "target" / "release" / "write-perf"
        dst = BIN_DIR / f"write-perf-{key}-{sha[:8]}"
        shutil.copy2(src, dst)
        print(f"Built {key} ({sha[:8]}) in {secs}s", flush=True)
        out[key] = {
            "sha": sha,
            "key": key,
            "path": str(dst),
            "sha256": sha256_file(dst),
            "build_secs": secs,
            "feature_args": feature_args,
            "extra_env": extra_env,
            "rustc_version": rustc_ver,
            "patches": [{"name": p_cli.name, "sha256": p_sha}],
        }
    return out


def probe_perf_events() -> str:
    candidates = [
        "task-clock",
        "cpu-clock",
        "context-switches",
        "cpu-migrations",
        "page-faults",
        "cycles",
        "instructions",
        "cache-references",
        "cache-misses",
        "LLC-loads",
        "LLC-load-misses",
    ]
    supported: list[str] = []
    for ev in candidates:
        res = run_cmd(
            ["sudo", "-n", "perf", "stat", "-e", ev, "--", "true"],
            capture=True,
            check=False,
            timeout=15.0,
        )
        if res.returncode == 0 and "<not supported>" not in (res.stderr or ""):
            supported.append(ev)
    if not supported:
        raise RuntimeError("No supported perf stat events detected")
    print(f"PERF_SUPPORTED_EVENTS: {','.join(supported)}", flush=True)
    return ",".join(supported)


def classify_symbol_bucket(sym: str) -> str:
    s = sym.lower()
    if any(k in s for k in ("crossbeam_skiplist", "skipmap", "mem_table::memtable::put", "memtable::put", "inline_memtable", "insert_entry", "skiplist")):
        return "memtable_skiplist"
    if "blake3" in s:
        return "blake3"
    if any(k in s for k in ("parking_lot", "futex", "raw_mutex", "mutex_diagnostics", "pthread_mutex", "condvar")):
        return "locks_parking_lot"
    if any(k in s for k in ("sequencer", "mvcc", "watermark", "commit_ts", "publication")):
        return "mvcc_sequencer"
    if any(k in s for k in ("ledger", "reservation", "admission", "resource")):
        return "ledger_admission"
    if any(k in s for k in ("tokio", "epoll_wait", "eventfd")):
        return "tokio_runtime"
    if any(k in s for k in ("malloc", "free", "realloc", "calloc", "alloc::", "jemalloc", "__rdl_")):
        return "allocator"
    if any(k in s for k in ("io_uring", "pwrite", "pread", "fdatasync", "fsync", "syscall", "__entry_text", "ext4")):
        return "io_syscall"
    return "other"


def parse_perf_stat(text: str) -> dict:
    metrics: dict[str, float] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or line.startswith("Performance counter"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        val_s = parts[0].replace(",", "")
        ev = parts[1]
        if ev == "msec":
            ev = parts[2] if len(parts) > 2 else ev
        try:
            metrics[ev] = float(val_s)
        except ValueError:
            continue
    cycles = metrics.get("cycles")
    insns = metrics.get("instructions")
    if cycles and insns and cycles > 0:
        metrics["ipc"] = round(insns / cycles, 3)
    cref = metrics.get("cache-references")
    cmiss = metrics.get("cache-misses")
    if cref and cmiss and cref > 0:
        metrics["cache_miss_pct"] = round(100.0 * cmiss / cref, 2)
    llc = metrics.get("LLC-loads")
    llcm = metrics.get("LLC-load-misses")
    if llc and llcm and llc > 0:
        metrics["llc_miss_pct"] = round(100.0 * llcm / llc, 2)
    return metrics


def parse_perf_comm_buckets(text: str) -> tuple[dict[str, float], list[dict]]:
    tokio_buckets: dict[str, float] = {}
    top_tokio: list[dict] = []
    for line in text.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        m = re.match(r"^(\d+\.\d+)%\s+(\S+)\s+(\S+)\s+\[.\]\s+(.+)$", s)
        if not m:
            continue
        pct = float(m.group(1))
        comm = m.group(2)
        dso = m.group(3)
        sym = m.group(4).strip()
        if any(comm.startswith(p[:15]) or comm.startswith("tokio") for p in TOKIO_PREFIXES):
            b = classify_symbol_bucket(sym)
            tokio_buckets[b] = round(tokio_buckets.get(b, 0.0) + pct, 2)
            if len(top_tokio) < 30:
                top_tokio.append({"pct": pct, "comm": comm, "dso": dso, "bucket": b, "symbol": sym[:180]})
    return dict(sorted(tokio_buckets.items(), key=lambda kv: -kv[1])), top_tokio


def capture_perf_data(run_id: str, pid: int, events: str, stat_s: int, rec_s: int) -> dict:
    stat_path = RESULTS_DIR / f"perf_{run_id}_stat.txt"
    data_path = RESULTS_DIR / f"perf_{run_id}.data"
    st_res = run_cmd(
        ["sudo", "-n", "perf", "stat", "-p", str(pid), "-e", events, "--", "sleep", str(stat_s)],
        capture=True,
        check=False,
        timeout=stat_s + 30.0,
    )
    stat_text = (st_res.stdout or "") + (st_res.stderr or "")
    stat_path.write_text(stat_text)

    rec_res = run_cmd(
        [
            "sudo", "-n", "perf", "record",
            "-F", "499",
            "-e", "cpu-clock",
            "-p", str(pid),
            "-g", "--call-graph", "fp",
            "-o", str(data_path),
            "--", "sleep", str(rec_s),
        ],
        capture=True,
        check=False,
        timeout=rec_s + 60.0,
    )
    return {
        "stat_path": stat_path,
        "data_path": data_path,
        "stat_text": stat_text,
        "stat_s": stat_s,
        "rec_s": rec_s,
        "rec_rc": rec_res.returncode,
        "rec_stderr": (rec_res.stderr or "").strip()[-400:],
    }


def generate_perf_reports(run_id: str, cap: dict) -> dict:
    data_path: Path = cap["data_path"]
    self_path = RESULTS_DIR / f"perf_{run_id}_self.txt"
    children_path = RESULTS_DIR / f"perf_{run_id}_children.txt"
    comm_path = RESULTS_DIR / f"perf_{run_id}_comm.txt"
    try:
        if cap["rec_rc"] != 0 or not data_path.is_file() or data_path.stat().st_size == 0:
            raise RuntimeError(f"{run_id}: perf record failed rc={cap['rec_rc']}: {cap['rec_stderr']}")

        rep_self = run_cmd(
            ["sudo", "-n", "perf", "report", "--stdio", "--no-children", "--call-graph", "none", "--percent-limit", "0.2", "-i", str(data_path)],
            capture=True, check=False, timeout=240.0,
        )
        rep_children = run_cmd(
            ["sudo", "-n", "perf", "report", "--stdio", "--children", "--call-graph", "none", "--percent-limit", "1.0", "-i", str(data_path)],
            capture=True, check=False, timeout=240.0,
        )
        rep_comm = run_cmd(
            ["sudo", "-n", "perf", "report", "--stdio", "--no-children", "--call-graph", "none", "--sort", "comm,dso,symbol", "--percent-limit", "0.1", "-i", str(data_path)],
            capture=True, check=False, timeout=240.0,
        )
        if rep_self.returncode != 0 or rep_children.returncode != 0 or rep_comm.returncode != 0:
            raise RuntimeError(
                f"{run_id}: perf report failed self={rep_self.returncode} children={rep_children.returncode} comm={rep_comm.returncode}"
            )

        self_text = rep_self.stdout or ""
        children_text = rep_children.stdout or ""
        comm_text = rep_comm.stdout or ""
        self_path.write_text("\n".join(self_text.splitlines()[:400]) + "\n")
        children_path.write_text("\n".join(children_text.splitlines()[:400]) + "\n")
        comm_path.write_text("\n".join(comm_text.splitlines()[:800]) + "\n")

        sample_m = re.search(r"^#\s*Samples:\s+(\d+[KMG]?)", self_text, re.MULTILINE)
        samples_str = sample_m.group(1) if sample_m else "0"
        if samples_str == "0":
            raise RuntimeError(f"{run_id}: perf report recorded zero samples")
        buckets, top_tokio = parse_perf_comm_buckets(comm_text)
        return {
            "run_id": run_id,
            "stat_s": cap["stat_s"],
            "rec_s": cap["rec_s"],
            "samples": samples_str,
            "stat": parse_perf_stat(cap["stat_text"]),
            "tokio_buckets_pct": buckets,
            "top_tokio_symbols": top_tokio,
            "record_stderr": cap["rec_stderr"],
        }
    finally:
        if data_path.exists():
            run_cmd(["sudo", "-n", "rm", "-f", str(data_path)], check=False, timeout=15.0)


def extract_mutex_rows(row: dict, record: dict, ops: int) -> list[dict]:
    md = (record.get("result") or {}).get("mutex_lock_diagnostics") or record.get("mutex_lock_diagnostics")
    if not md:
        return []
    out: list[dict] = []
    for lk in md.get("locks") or []:
        acq = int(lk.get("acquisition_count") or 0)
        est_cont = int(lk.get("estimated_contended_count") or 0)
        est_wait_ns = int(lk.get("estimated_wait_ns_total") or 0)
        est_hold_ns = int(lk.get("estimated_hold_ns_total") or 0)
        out.append({
            "run_id": row["run_id"],
            "phase": row["phase"],
            "arm": row["arm"],
            "tokio_threads": row["tokio_threads"],
            "lock_name": lk.get("name"),
            "acquisition_count": acq,
            "acq_per_op": round(acq / ops, 3) if ops > 0 else None,
            "estimated_contended_count": est_cont,
            "contended_pct": round(100.0 * est_cont / acq, 2) if acq > 0 else 0.0,
            "est_wait_ns_per_op": round(est_wait_ns / ops, 1) if ops > 0 else None,
            "est_hold_ns_per_op": round(est_hold_ns / ops, 1) if ops > 0 else None,
            "wait_p50_ns": lk.get("wait_p50_ns"),
            "wait_p95_ns": lk.get("wait_p95_ns"),
            "wait_p99_ns": lk.get("wait_p99_ns"),
            "hold_p50_ns": lk.get("hold_p50_ns"),
            "hold_p95_ns": lk.get("hold_p95_ns"),
            "hold_p99_ns": lk.get("hold_p99_ns"),
            "condvar_reacquisitions": lk.get("condvar_reacquisitions"),
            "condvar_wait_p50_ns": lk.get("condvar_wait_p50_ns"),
            "condvar_wait_p99_ns": lk.get("condvar_wait_p99_ns"),
        })
    return out


def extract_wal_pipeline_row(row: dict, record: dict) -> dict | None:
    wp = (record.get("result") or {}).get("wal_pipeline")
    if not wp:
        return None
    wgs = wp.get("worker_group_sizes") or {}
    g_total = sum(int(wgs.get(k) or 0) for k in ("one_ticket", "two_tickets", "three_to_four_tickets", "five_to_eight_tickets", "nine_or_more_tickets"))
    be = wp.get("blocking_executor") or {}
    attr = wp.get("wal_cpu_attribution") or {}
    ps = [s for s in (attr.get("producer_samples") or []) if s.get("completed")]
    fields = (
        "input_build_cpu_ns",
        "preflight_cpu_ns",
        "point_buffer_preallocation_cpu_ns",
        "lane_admission_wait_wall_ns",
        "lane_admission_wait_cpu_ns",
        "sequencer_wait_wall_ns",
        "sequencer_wait_cpu_ns",
        "sequencer_hold_wall_ns",
        "sequencer_hold_cpu_ns",
        "commit_setup_cpu_ns",
        "admission_cpu_ns",
        "admit_reserve_resources_cpu_ns",
        "admit_data_buffer_acquire_cpu_ns",
        "admit_coordinator_enter_and_alloc_lock_cpu_ns",
        "admit_deferred_alloc_cpu_ns",
        "admit_register_callback_cpu_ns",
        "admit_ticket_publish_and_signal_cpu_ns",
        "admit_state_drop_cpu_ns",
        "admit_ticket_resources_cpu_ns",
        "admit_frame_job_construct_cpu_ns",
        "admit_wal_finish_cpu_ns",
        "frame_finish_cpu_ns",
        "v8_logical_encode_cpu_ns",
        "v8_digest_ready_cpu_ns",
        "v8_frame_encode_cpu_ns",
        "v8_frames_ready_submit_cpu_ns",
        "producer_total_cpu_ns",
    )
    out = {
        "run_id": row["run_id"],
        "phase": row["phase"],
        "arm": row["arm"],
        "tokio_threads": row["tokio_threads"],
        "commit_groups": wp.get("commit_groups"),
        "commit_buffers": wp.get("commit_buffers"),
        "avg_tickets_per_group": round(wp["commit_buffers"] / wp["commit_groups"], 2) if wp.get("commit_groups") else None,
        "wgs_one_pct": round(100.0 * int(wgs.get("one_ticket") or 0) / g_total, 2) if g_total else None,
        "wgs_two_pct": round(100.0 * int(wgs.get("two_tickets") or 0) / g_total, 2) if g_total else None,
        "wgs_3_4_pct": round(100.0 * int(wgs.get("three_to_four_tickets") or 0) / g_total, 2) if g_total else None,
        "wgs_5_8_pct": round(100.0 * int(wgs.get("five_to_eight_tickets") or 0) / g_total, 2) if g_total else None,
        "wgs_9p_pct": round(100.0 * int(wgs.get("nine_or_more_tickets") or 0) / g_total, 2) if g_total else None,
        "blocking_max": be.get("max_blocking"),
        "blocking_peak_active": be.get("peak_active"),
        "blocking_avg_active": round(float(be["avg_active_on_acquire"]), 2) if be.get("avg_active_on_acquire") is not None else None,
        "wal_cpu_attr_sample_every": row.get("wal_cpu_attr_sample_every"),
        "producer_samples_n": len(ps),
        "producer_samples_dropped": attr.get("dropped_producer_samples"),
        "producer_samples_retained_pct": (
            round(100.0 * len(ps) / (len(ps) + int(attr.get("dropped_producer_samples") or 0)), 2)
            if (len(ps) + int(attr.get("dropped_producer_samples") or 0)) > 0
            else None
        ),
        "combiner_delegate_pct": round(100.0 * sum(1 for s in ps if s.get("admitted_by_combiner_delegate")) / len(ps), 2) if ps else None,
    }
    if ps:
        for f in fields:
            out["mean_" + f] = round(sum(float(s.get(f) or 0) for s in ps) / len(ps), 1)
    return out


def _sorted_pct_u64(vals: list[int], num: int, den: int) -> int | None:
    if not vals:
        return None
    idx = max(1, math.ceil(len(vals) * num / den)) - 1
    return vals[min(idx, len(vals) - 1)]


def extract_mvcc_async_pub_row(row: dict, record: dict, ops: int, out_row: dict, mutex_rows: list[dict], wp_row: dict | None) -> dict:
    wp = (record.get("result") or {}).get("wal_pipeline") or {}
    probe = wp.get("producer_stage_probe") or {}
    samples = sorted(int(x) for x in (probe.get("samples_ns") or []))
    mvcc_diag = wp.get("mvcc_publication_diagnostics") or {}
    ac = mvcc_diag.get("async_counters")
    mvcc_lk = next((m for m in mutex_rows if m.get("lock_name") == "mvcc_publication"), {})

    out: dict = {
        "run_id": row["run_id"],
        "phase": row["phase"],
        "arm": row["arm"],
        "variant": row.get("variant"),
        "tokio_threads": row["tokio_threads"],
        "ops": ops,
        "ops_per_sec": out_row.get("ops_per_sec"),
        "p99_ms": out_row.get("p99_ms"),
        "tokio_cpu_us_per_op": out_row.get("tokio_cpu_us_per_op"),
        "process_cpu_us_per_op": out_row.get("process_cpu_us_per_op"),
        "producer_cpu_ns": (wp_row or {}).get("mean_producer_total_cpu_ns"),
        "producer_samples_dropped": (wp_row or {}).get("producer_samples_dropped"),
        "probe_stage": probe.get("stage"),
        "probe_sample_every": probe.get("sample_every"),
        "probe_ops_seen": probe.get("operations_seen"),
        "probe_selected": probe.get("selected_samples"),
        "probe_dropped": probe.get("dropped_samples"),
        "probe_n": len(samples),
        "probe_mean_ns": round(sum(samples) / len(samples), 1) if samples else None,
        "probe_p50_ns": _sorted_pct_u64(samples, 50, 100),
        "probe_p95_ns": _sorted_pct_u64(samples, 95, 100),
        "probe_p99_ns": _sorted_pct_u64(samples, 99, 100),
        "probe_max_ns": samples[-1] if samples else None,
        "mvcc_pub_acq": mvcc_lk.get("acquisition_count"),
        "mvcc_pub_acq_per_op": mvcc_lk.get("acq_per_op"),
        "mvcc_pub_contended_pct": mvcc_lk.get("contended_pct"),
        "mvcc_pub_wait_ns_per_op": mvcc_lk.get("est_wait_ns_per_op"),
        "mvcc_pub_hold_ns_per_op": mvcc_lk.get("est_hold_ns_per_op"),
        "mvcc_pub_wait_p99_ns": mvcc_lk.get("wait_p99_ns"),
        "mvcc_pub_hold_p99_ns": mvcc_lk.get("hold_p99_ns"),
    }
    if isinstance(ac, dict):
        calls = int(ac.get("calls") or 0)
        f_in = int(ac.get("fast_path_in_order") or 0)
        f_ap = int(ac.get("fast_path_already_published") or 0)
        slow = int(ac.get("slow_path_entries") or 0)
        locks = int(ac.get("lock_acquisitions") or 0)
        rep = int(ac.get("repeat_lock_acquisitions") or 0)
        nwait = int(ac.get("notification_waits") or 0)
        spur = int(ac.get("spurious_wakeups") or 0)
        out.update({
            "calls": calls,
            "fast_path_in_order": f_in,
            "fast_path_already_published": f_ap,
            "slow_path_entries": slow,
            "lock_acquisitions": locks,
            "repeat_lock_acquisitions": rep,
            "notification_waits": nwait,
            "spurious_wakeups": spur,
            "fast_path_in_order_ratio": round(f_in / calls, 4) if calls > 0 else None,
            "fast_path_already_published_ratio": round(f_ap / calls, 4) if calls > 0 else None,
            "slow_path_ratio": round(slow / calls, 4) if calls > 0 else None,
            "locks_per_call": round(locks / calls, 4) if calls > 0 else None,
            "repeat_lock_per_call": round(rep / calls, 4) if calls > 0 else None,
            "notification_waits_per_call": round(nwait / calls, 4) if calls > 0 else None,
            "spurious_wakeups_per_call": round(spur / calls, 4) if calls > 0 else None,
        })
    else:
        for k in (
            "calls", "fast_path_in_order", "fast_path_already_published",
            "slow_path_entries", "lock_acquisitions", "repeat_lock_acquisitions",
            "notification_waits", "spurious_wakeups",
            "fast_path_in_order_ratio", "fast_path_already_published_ratio",
            "slow_path_ratio", "locks_per_call", "repeat_lock_per_call",
            "notification_waits_per_call", "spurious_wakeups_per_call",
        ):
            out[k] = None
    return out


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
        "archived_v9idx_files": arch_v9idx_files,
        "archived_v9idx_bytes": arch_v9idx_bytes,
        "repo_file_count": repo_file_count,
        "repo_total_bytes": repo_total_bytes,
        "remaining_active_wal_count": rem_wal_count,
        "remaining_active_wal_bytes": rem_wal_bytes,
    }


def execute_run(
    row: dict,
    build: dict,
    ssd0_dev: str,
    ssd1_dev: str,
    ssd2_dev: str,
    ssd0_st_dev: int,
    ssd1_st_dev: int,
    ssd2_st_dev: int,
    *,
    backlog_csv_path: Path | None = None,
    perf_events: str | None = None,
) -> tuple[dict, list[dict], list[dict], dict | None, dict | None, dict | None]:
    run_id = row["run_id"]
    lanes = row["lanes"]
    warmup_s = int(row["warmup_secs"])
    measure_s = int(row["measure_secs"])
    wait_timeout_s = warmup_s + measure_s + 180

    run_dir0 = SSD0_MOUNT / "work" / run_id
    run_dir1 = SSD1_MOUNT / "work" / run_id
    run_dir2 = SSD2_MOUNT / "work" / run_id
    shutil.rmtree(run_dir0, ignore_errors=True)
    shutil.rmtree(run_dir1, ignore_errors=True)
    shutil.rmtree(run_dir2, ignore_errors=True)
    run_dir0.mkdir(parents=True, exist_ok=True)
    run_dir1.mkdir(parents=True, exist_ok=True)
    run_dir2.mkdir(parents=True, exist_ok=True)

    db_path = run_dir0 / "db"
    repo_root = {"ssd0": run_dir0, "ssd1": run_dir1, "ssd2": run_dir2}[row["archive_disk"]]
    repo_path = repo_root / "repo"
    lane0 = run_dir0 / "lane0"
    lane1 = run_dir1 / "lane1"
    lane0.mkdir(parents=True, exist_ok=True)
    lane1.mkdir(parents=True, exist_ok=True)

    out_dir = RESULTS_DIR / "runs" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = out_dir / "result.json"
    stderr_path = out_dir / "stderr.log"

    cmd = [
        "taskset",
        "-c",
        row["pinned_cpus_csv"],
        build["path"],
        "--bench", "wal_async_point",
        "--path", str(db_path),
        "--pitr",
        "--pitr-format", "v9",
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

    if row.get("diag"):
        sample_every = int(row.get("wal_cpu_attr_sample_every") or 64)
        probe_every = int(row.get("stage_probe_sample_every") or sample_every)
        mvcc_pub_every = int(row.get("mvcc_pub_sample_every") or 4096)
        cmd.extend([
            "--mutex-lock-sample-every", "64",
            "--wal-cpu-attribution-sample-every", str(sample_every),
            "--wal-sync-diagnostics",
            "--mvcc-publication-sample-every", str(mvcc_pub_every),
            "--producer-stage-probe", "mvcc_publish_commit_ts",
            "--producer-stage-probe-sample-every", str(probe_every),
        ])

    env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
    env.update(
        TOYKV_WAL_V8_LANES=str(lanes),
        TOYKV_WAL_V8_WORKERS=str(row["workers"]),
        TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=str(row["w_per_lane"]),
        TOYKV_WAL_V8_NATIVE_PREP_PERMITS=str(P_GLOBAL),
        TOYKV_WAL_V8_INLINE_PAGE_PACKING="0",
        TOYKV_PITR_V8_INCREMENTAL_SEAL="0",
        TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=str(row["archive_max_concurrency"]),
        TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT="0",
    )
    if backlog_csv_path is not None:
        env["TOYKV_BENCH_PITR_BACKLOG_TIMELINE_PATH"] = str(backlog_csv_path)

    devs = [ssd0_dev, ssd1_dev, ssd2_dev]
    peak_rss_mib = 0.0
    sample_polls = 0
    grp_ticks = {g: 0 for g in THREAD_GROUPS}
    grp_io = {
        g: {"rchar": 0, "wchar": 0, "syscr": 0, "syscw": 0, "read_bytes": 0, "write_bytes": 0, "vol_cs": 0, "nonvol_cs": 0}
        for g in THREAD_GROUPS
    }
    grp_max_threads = {g: 0 for g in THREAD_GROUPS}
    observed_cpus: list[int] | None = None
    enforcer = AffinityEnforcer(row.get("affinity_layout") or {})
    perf_stat_proc: subprocess.Popen | None = None
    perf_stat_path = RESULTS_DIR / f"perf_stat_{run_id}.txt"
    perf_stat_row: dict | None = None
    proc: subprocess.Popen | None = None

    global _ACTIVE_PROC
    try:
        wait_idle(devs, quiet_s=float(row["quiet_s"]), timeout_s=60.0)
        with stdout_path.open("w") as stdout_f, stderr_path.open("w") as stderr_f:
            t_start = time.monotonic()
            prev_mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM, signal.SIGINT})
            try:
                proc = subprocess.Popen(
                    cmd,
                    stdout=stdout_f,
                    stderr=stderr_f,
                    env=env,
                    text=True,
                    shell=False,
                    start_new_session=True,
                    preexec_fn=lambda: signal.pthread_sigmask(signal.SIG_SETMASK, prev_mask),
                )
                _ACTIVE_PROC = proc
            finally:
                signal.pthread_sigmask(signal.SIG_SETMASK, prev_mask)

            t_spawn = None
            spawn_deadline = t_start + 30.0
            while proc.poll() is None:
                cand = read_thread_snapshot(proc.pid, include_io_ctx=False)
                gc = count_groups(cand)
                if gc["worker"] >= row["workers"] and gc["tokio"] >= row["tokio_threads"]:
                    t_spawn = time.monotonic()
                    observed_cpus = read_proc_cpus_allowed(proc.pid)
                    if observed_cpus != row["pinned_cpus"]:
                        raise RuntimeError(
                            f"{run_id}: observed Cpus_allowed_list={observed_cpus} != pinned={row['pinned_cpus']}"
                        )
                    enforcer.apply(cand, verify=False)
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
                stderr_text = stderr_path.read_text()
                if rc != 0 and "source spool limit exceeded" in stderr_text:
                    meta = {**row, "status": "spool_overflow", "rc": rc, "error": stderr_text.strip()}
                    (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")
                    return {
                        "run_id": run_id,
                        "status": "spool_overflow",
                        "phase": row["phase"],
                        "round": row["round"],
                        "arm": row["arm"],
                        "vcpus": row["vcpus"],
                        "lanes": lanes,
                        "workers": row["workers"],
                        "w_per_lane": row["w_per_lane"],
                        "ops_per_sec": None,
                        "p99_ms": None,
                    }, [], [], None, None, None
                raise RuntimeError(f"{run_id}: exited early (rc={rc}): {stderr_text[:500]}")

            warmup_pad = 0.5 if warmup_s > 0 else 0.1
            target_t0 = t_spawn + warmup_s + warmup_pad
            while proc.poll() is None and time.monotonic() < target_t0:
                if enforcer.enabled:
                    enforcer.apply(read_thread_snapshot(proc.pid, include_io_ctx=False), verify=False)
                peak_rss_mib = max(peak_rss_mib, read_rss_mib(proc.pid))
                time.sleep(0.02)

            sample_t0 = time.monotonic()
            sample_start_utc = datetime.now(timezone.utc).isoformat()
            disk_before = read_all_diskstats(devs)
            proc_ticks_before = read_proc_ticks(proc.pid)
            last_snap = read_thread_snapshot(proc.pid, include_io_ctx=True)
            enforcer.apply(last_snap, verify=True)
            gc0 = count_groups(last_snap)
            for g in THREAD_GROUPS:
                grp_max_threads[g] = max(grp_max_threads[g], gc0[g])

            tail_pad = 1.0 if measure_s >= 4 else 0.4
            sample_dur_target = max(1.0, float(measure_s) - tail_pad)
            target_t1 = sample_t0 + sample_dur_target
            perf_cap: dict | None = None
            perf_result: dict | None = None
            perf_started = False
            perf_stat_started = False
            while proc.poll() is None and time.monotonic() < target_t1:
                elapsed_sample = time.monotonic() - sample_t0
                if row.get("perf_stat") and perf_events and not perf_stat_started and elapsed_sample >= float(row["perf_delay_s"]):
                    perf_stat_started = True
                    perf_stat_proc = subprocess.Popen(
                        ["sudo", "-n", "perf", "stat", "-p", str(proc.pid), "-e", perf_events, "--", "sleep", str(row["perf_stat_s"])],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        shell=False,
                    )
                if row.get("perf") and perf_events and not perf_started and elapsed_sample >= float(row["perf_delay_s"]):
                    perf_started = True
                    perf_cap = capture_perf_data(run_id, proc.pid, perf_events, int(row["perf_stat_s"]), int(row["perf_rec_s"]))
                    if proc.poll() is not None:
                        break
                else:
                    time.sleep(0.05)
                cur = read_thread_snapshot(proc.pid, include_io_ctx=True)
                if enforcer.enabled:
                    enforcer.apply(cur, verify=True)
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

            if perf_stat_proc is not None:
                try:
                    ps_out, ps_err = perf_stat_proc.communicate(timeout=float(row["perf_stat_s"]) + 20.0)
                except subprocess.TimeoutExpired:
                    perf_stat_proc.kill()
                    ps_out, ps_err = perf_stat_proc.communicate(timeout=5.0)
                stat_text = (ps_out or "") + (ps_err or "")
                perf_stat_path.write_text(stat_text)
                parsed = parse_perf_stat(stat_text)
                perf_stat_rc = perf_stat_proc.returncode
                perf_stat_proc = None
                perf_stat_row = {
                    "run_id": run_id,
                    "phase": row["phase"],
                    "arm": row["arm"],
                    "affinity_mode": row["affinity_mode"],
                    "tokio_threads": row["tokio_threads"],
                    "stat_rc": perf_stat_rc,
                    "stat_s": parsed.get("seconds"),
                    "task_clock_ms": parsed.get("task-clock"),
                    "cpu_clock_ms": parsed.get("cpu-clock"),
                    "context_switches": parsed.get("context-switches"),
                    "cpu_migrations": parsed.get("cpu-migrations"),
                    "page_faults": parsed.get("page-faults"),
                }

            rc, ru_maxrss_kib = wait4_with_timeout(proc, wait_timeout_s)
            elapsed = time.monotonic() - t_start
            if perf_cap is not None:
                perf_result = generate_perf_reports(run_id, perf_cap)
                perf_cap = None

        if rc != 0:
            stderr_text = stderr_path.read_text()
            if "source spool limit exceeded" in stderr_text:
                print(f"  -> {run_id} hit spool overflow (rc={rc}, elapsed={elapsed:.2f}s)", flush=True)
                meta = {
                    **row,
                    "status": "spool_overflow",
                    "rc": rc,
                    "error": stderr_text.strip(),
                    "elapsed_s": round(elapsed, 2),
                    "observed_cpus": observed_cpus,
                    "grp_max_threads": grp_max_threads,
                }
                (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")
                return {
                    "run_id": run_id,
                    "status": "spool_overflow",
                    "phase": row["phase"],
                    "round": row["round"],
                    "arm": row["arm"],
                    "vcpus": row["vcpus"],
                    "lanes": lanes,
                    "workers": row["workers"],
                    "w_per_lane": row["w_per_lane"],
                    "ops_per_sec": None,
                    "p99_ms": None,
                }, [], [], None, None, None
            raise RuntimeError(f"{run_id} failed with rc={rc}: {stderr_text[:800]}")

        if proc_ticks_before is None or proc_ticks_after is None or sample_polls == 0:
            raise RuntimeError(f"{run_id}: incomplete telemetry (polls={sample_polls})")
        if grp_max_threads["inc_seal"] != 0 or grp_max_threads["inc_aux"] != 0:
            raise RuntimeError(
                f"{run_id}: unexpected V8 seal threads: seal={grp_max_threads['inc_seal']} aux={grp_max_threads['inc_aux']}"
            )

        dt_s = sample_t1 - sample_t0
        if dt_s < 0.7 * sample_dur_target:
            raise RuntimeError(f"{run_id}: sample window too short: dt_s={dt_s:.3f} target={sample_dur_target:.3f}")

        proc_delta_ticks = max(0, proc_ticks_after - proc_ticks_before)
        proc_sample_cpu_pct = 100.0 * (proc_delta_ticks / CLK_TCK) / dt_s
        cpu_util_pct_of_avail = proc_sample_cpu_pct / float(row["vcpus"])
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
        res = record["result"]
        pitr_st = res.get("pitr_status_summary") or {}
        v9_tel = pitr_st.get("archive_telemetry") or {}

        if params.get("wal_format_version") != 9:
            raise RuntimeError(f"{run_id}: wal_format_version={params.get('wal_format_version')} != 9")
        if params.get("v8_header_flags") != EXPECTED_V9_FLAGS:
            raise RuntimeError(f"{run_id}: v8_header_flags={params.get('v8_header_flags')} != {EXPECTED_V9_FLAGS}")
        if params.get("pitr_wal_lane_count") != lanes:
            raise RuntimeError(f"{run_id}: pitr_wal_lane_count={params.get('pitr_wal_lane_count')} != {lanes}")
        if params.get("v8_data_backend") != "worker":
            raise RuntimeError(f"{run_id}: v8_data_backend={params.get('v8_data_backend')} != 'worker'")
        if v9_tel.get("max_concurrency") != row["archive_max_concurrency"]:
            raise RuntimeError(
                f"{run_id}: archive_telemetry.max_concurrency={v9_tel.get('max_concurrency')} != {row['archive_max_concurrency']}"
            )

        deltas = diff_diskstats(disk_before, disk_after)
        m0 = device_metrics(deltas[ssd0_dev], dt_s)
        m1 = device_metrics(deltas[ssd1_dev], dt_s)
        m2 = device_metrics(deltas[ssd2_dev], dt_s)
        agg_read_mib_s = round(m0["read_mib_s"] + m1["read_mib_s"] + m2["read_mib_s"], 2)
        agg_read_iops = round(m0["read_iops"] + m1["read_iops"] + m2["read_iops"], 1)
        agg_write_mib_s = round(m0["write_mib_s"] + m1["write_mib_s"] + m2["write_mib_s"], 2)
        agg_write_iops = round(m0["write_iops"] + m1["write_iops"] + m2["write_iops"], 1)

        ops = int(res["ops"])
        ops_total_drain = int(res.get("ops_total_including_drain", ops))
        ops_in_drain = int(res.get("ops_completed_in_drain", max(0, ops_total_drain - ops)))
        tps = float(res["ops_per_sec"])
        proc_cpu_us_per_op = (res["process_cpu_user_ms"] + res["process_cpu_system_ms"]) * 1000.0 / ops if ops > 0 else None

        # Note: process_cpu_us_per_op uses write-perf's full measurement-window getrusage over full ops.
        # Per-group cpu_us_per_op and device_wa are interior-window rate estimates (sample_dt_s inside
        # measure_secs to exclude warmup/drain edges) normalized by full-window tps.
        sample_window_ratio = round(dt_s / float(measure_s), 4) if measure_s > 0 else None

        def pct_to_us(pct: float) -> float | None:
            return (pct / 100.0) * 1e6 / tps if tps > 0 else None

        agg_bytes_per_op = round((agg_write_mib_s * MIB) / tps, 1) if tps > 0 else None
        device_wa = round(agg_bytes_per_op / LOGICAL_BYTES_PER_OP, 3) if agg_bytes_per_op is not None else None
        ru_maxrss_mib = round(ru_maxrss_kib / 1024.0, 2)
        lat = record["latency"]

        telemetry_rows = []
        for g in THREAD_GROUPS:
            io = grp_io[g]
            telemetry_rows.append(
                {
                    "run_id": run_id,
                    "phase": row["phase"],
                    "round": row["round"],
                    "arm": row["arm"],
                    "vcpus": row["vcpus"],
                    "lanes": lanes,
                    "workers": row["workers"],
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

        aff_sum = enforcer.summary()
        if enforcer.enabled and aff_sum["mismatches"] > 0:
            raise RuntimeError(f"{run_id}: affinity mismatches detected: {aff_sum}")

        meta = {
            **row,
            "status": "ok",
            "rc": rc,
            "elapsed_s": round(elapsed, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_window_ratio": sample_window_ratio,
            "sample_polls": sample_polls,
            "sample_start_utc": sample_start_utc,
            "sample_end_utc": sample_end_utc,
            "observed_cpus": observed_cpus,
            "affinity_summary": aff_sum,
            "source_sha": build["sha"],
            "binary_sha256": build["sha256"],
            "grp_max_threads": grp_max_threads,
            "grp_cpu_pct": {g: round(grp_cpu_pct[g], 2) for g in THREAD_GROUPS},
            "proc_sample_cpu_pct": round(proc_sample_cpu_pct, 2),
            "cpu_util_pct_of_avail": round(cpu_util_pct_of_avail, 2),
            "disk_ssd0": m0,
            "disk_ssd1": m1,
            "disk_ssd2": m2,
            "fs_audit": fs_audit,
            "pitr_status_summary": pitr_st,
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "ops": ops,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(proc_cpu_us_per_op, 3) if proc_cpu_us_per_op is not None else None,
        }
        (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

        backlog_stats = compute_backlog_stats(backlog_csv_path) if backlog_csv_path is not None else {}
        out_row = {
            "run_id": run_id,
            "status": "ok",
            "phase": row["phase"],
            "round": row["round"],
            "arm": row["arm"],
            "arm_short": row["arm_short"],
            "affinity_mode": row["affinity_mode"],
            "affinity_pin_events": aff_sum["pin_events"],
            "affinity_mismatches": aff_sum["mismatches"],
            "affinity_pinned_tokio_ok": aff_sum["tokio_verified_ok"],
            "affinity_pinned_worker_ok": aff_sum["worker_verified_ok"],
            "affinity_tokio_slot_overflows": aff_sum["tokio_slot_overflow_events"],
            "affinity_worker_slot_overflows": aff_sum["worker_slot_overflow_events"],
            "affinity_max_threads_per_cpu": aff_sum["max_threads_per_cpu"],
            "vcpus": row["vcpus"],
            "lanes": lanes,
            "workers": row["workers"],
            "w_per_lane": row["w_per_lane"],
            "w_total": row["w_total"],
            "tokio_threads": row["tokio_threads"],
            "archive_max_concurrency": row["archive_max_concurrency"],
            "compaction": row["compaction"],
            "archive_disk": row["archive_disk"],
            "warmup_secs": warmup_s,
            "measure_secs": measure_s,
            "ops": ops,
            "ops_total_including_drain": ops_total_drain,
            "ops_completed_in_drain": ops_in_drain,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(proc_cpu_us_per_op, 3) if proc_cpu_us_per_op is not None else None,
            "proc_sample_cpu_pct": round(proc_sample_cpu_pct, 2),
            "cpu_util_pct_of_avail": round(cpu_util_pct_of_avail, 2),
            "worker_cpu_pct": round(grp_cpu_pct["worker"], 2),
            "tokio_cpu_pct": round(grp_cpu_pct["tokio"], 2),
            "v9_archive_cpu_pct": round(grp_cpu_pct["v9_archive"], 2),
            "bg_lsm_cpu_pct": round(grp_cpu_pct["bg_lsm"], 2),
            "other_cpu_pct": round(grp_cpu_pct["other"], 2),
            "worker_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["worker"]), 4) if tps > 0 else None,
            "tokio_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["tokio"]), 4) if tps > 0 else None,
            "v9_archive_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["v9_archive"]), 4) if tps > 0 else None,
            "bg_lsm_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["bg_lsm"]), 4) if tps > 0 else None,
            "other_cpu_us_per_op": round(pct_to_us(grp_cpu_pct["other"]), 4) if tps > 0 else None,
            "worker_threads_max": grp_max_threads["worker"],
            "tokio_threads_max": grp_max_threads["tokio"],
            "v9_archive_threads_max": grp_max_threads["v9_archive"],
            "bg_lsm_threads_max": grp_max_threads["bg_lsm"],
            "p50_ms": lat["p50_ms"],
            "p99_ms": lat["p99_ms"],
            "p999_ms": lat["p999_ms"],
            "max_ms": lat.get("max_ms"),
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "sample_dt_s": round(dt_s, 4),
            "sample_window_ratio": sample_window_ratio,
            "sample_polls": sample_polls,
            "ssd0_read_mib_s": m0["read_mib_s"],
            "ssd0_write_mib_s": m0["write_mib_s"],
            "ssd0_write_iops": m0["write_iops"],
            "ssd0_util_pct": m0["util_pct"],
            "ssd1_read_mib_s": m1["read_mib_s"],
            "ssd1_write_mib_s": m1["write_mib_s"],
            "ssd1_write_iops": m1["write_iops"],
            "ssd1_util_pct": m1["util_pct"],
            "ssd2_read_mib_s": m2["read_mib_s"],
            "ssd2_write_mib_s": m2["write_mib_s"],
            "ssd2_write_iops": m2["write_iops"],
            "ssd2_util_pct": m2["util_pct"],
            "agg_read_mib_s": agg_read_mib_s,
            "agg_read_iops": agg_read_iops,
            "agg_write_mib_s": agg_write_mib_s,
            "agg_write_iops": agg_write_iops,
            "device_wa": device_wa,
            "sst_count": fs_audit["sst_count"],
            "archived_wal_files": fs_audit["archived_wal_files"],
            "archived_wal_bytes": fs_audit["archived_wal_bytes"],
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
            "v9_observed_max_concurrency": v9_tel.get("max_concurrency"),
            **backlog_stats,
        }
        if row.get("perf_stat"):
            if perf_stat_row is None:
                raise RuntimeError(f"{run_id}: perf_stat=True but perf_stat_row is missing")
            if perf_stat_row.get("stat_rc") != 0:
                raise RuntimeError(f"{run_id}: perf stat exited with rc={perf_stat_row.get('stat_rc')}: {perf_stat_row}")
            required_perf_fields = (
                "task_clock_ms",
                "cpu_clock_ms",
                "context_switches",
                "cpu_migrations",
                "page_faults",
            )
            missing_perf_fields = [k for k in required_perf_fields if perf_stat_row.get(k) is None]
            if missing_perf_fields:
                raise RuntimeError(
                    f"{run_id}: perf_stat=True but required fields missing {missing_perf_fields}: {perf_stat_row}"
                )
            stat_s = perf_stat_row.get("stat_s")
            if stat_s is None or float(stat_s) <= 0.0:
                raise RuntimeError(f"{run_id}: perf_stat=True but stat_s invalid: {perf_stat_row}")
            if tps <= 0.0:
                raise RuntimeError(f"{run_id}: perf_stat=True but tps <= 0: {tps}")
            secs = float(stat_s)
            perf_stat_row["cs_per_s"] = round(float(perf_stat_row["context_switches"]) / secs, 1)
            perf_stat_row["cs_per_op"] = round(float(perf_stat_row["context_switches"]) / secs / tps, 4)
            perf_stat_row["mig_per_s"] = round(float(perf_stat_row["cpu_migrations"]) / secs, 1)
            perf_stat_row["mig_per_op"] = round(float(perf_stat_row["cpu_migrations"]) / secs / tps, 5)
            perf_stat_row.pop("stat_rc", None)
            (out_dir / "perf-stat.json").write_text(json.dumps(perf_stat_row, indent=2) + "\n")
            perf_result = perf_stat_row
        if row.get("perf"):
            if perf_result is None:
                raise RuntimeError(f"{run_id}: perf capture never ran")
            (out_dir / "perf-result.json").write_text(json.dumps(perf_result, indent=2) + "\n")
        mutex_rows = extract_mutex_rows(row, record, ops) if row.get("diag") else []
        if row.get("diag") and not mutex_rows:
            raise RuntimeError(f"{run_id}: diag=True but mutex_lock_diagnostics was empty")
        wp_row = extract_wal_pipeline_row(row, record) if row.get("diag") else None
        if row.get("diag") and wp_row is None:
            raise RuntimeError(f"{run_id}: diag=True but wal_pipeline was missing")
        mvcc_pub_row = None
        if row.get("diag"):
            mvcc_pub_row = extract_mvcc_async_pub_row(row, record, ops, out_row, mutex_rows, wp_row)
            if mvcc_pub_row.get("probe_stage") != "mvcc_publish_commit_ts":
                raise RuntimeError(f"{run_id}: diag=True but producer_stage_probe missing: {mvcc_pub_row.get('probe_stage')}")
            if not (mvcc_pub_row.get("calls") or 0):
                raise RuntimeError(f"{run_id}: diag=True but async_counters.calls missing/zero")
        return out_row, telemetry_rows, mutex_rows, wp_row, perf_result, mvcc_pub_row
    finally:
        stop_and_reap(proc)
        if _ACTIVE_PROC is proc:
            _ACTIVE_PROC = None
        if locals().get("perf_stat_proc") is not None:
            psp = locals()["perf_stat_proc"]
            if psp.poll() is None:
                psp.kill()
                try:
                    psp.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    pass
        if locals().get("perf_cap") is not None:
            dp = locals()["perf_cap"]["data_path"]
            if dp.exists():
                run_cmd(["sudo", "-n", "rm", "-f", str(dp)], check=False, timeout=15.0)
        shutil.rmtree(run_dir0, ignore_errors=True)
        shutil.rmtree(run_dir1, ignore_errors=True)
        shutil.rmtree(run_dir2, ignore_errors=True)
        try:
            flush_filesystems()
        except Exception as exc:
            print(f"WARN: post-run sync failed: {exc!r}", flush=True)


def compute_backlog_stats(csv_path: Path) -> dict:
    if not csv_path.exists():
        return {"backlog_samples": 0}
    with csv_path.open("r", newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        return {"backlog_samples": 0}

    def ols_mib_s(col: str, tmin_s: float) -> float | None:
        pts = [
            (float(r["elapsed_ms"]) / 1000.0, float(r[col]) / MIB)
            for r in rows
            if float(r["elapsed_ms"]) / 1000.0 >= tmin_s
        ]
        if len(pts) < 2:
            return None
        mx = sum(x for x, _ in pts) / len(pts)
        my = sum(y for _, y in pts) / len(pts)
        den = sum((x - mx) ** 2 for x, _ in pts)
        if den <= 0.0:
            return None
        num = sum((x - mx) * (y - my) for x, y in pts)
        return round(num / den, 2)

    spools = [float(r["source_spool_bytes"]) / MIB for r in rows]
    lags = [float(r["archive_lag_bytes"]) / MIB for r in rows]
    pending_counts = [int(r["pending_generations"]) for r in rows]
    spool_limit_mib = SPOOL_BYTES / MIB
    return {
        "backlog_samples": len(rows),
        "lag_min_mib": round(min(lags), 2),
        "lag_max_mib": round(max(lags), 2),
        "lag_end_mib": round(lags[-1], 2),
        "spool_peak_mib": round(max(spools), 2),
        "spool_peak_pct": round(100.0 * max(spools) / spool_limit_mib, 2),
        "spool_end_mib": round(spools[-1], 2),
        "pending_gens_min": min(pending_counts),
        "pending_gens_max": max(pending_counts),
        "pending_gens_end": pending_counts[-1],
        "lag_ols_0_180_mib_s": ols_mib_s("archive_lag_bytes", 0.0),
        "lag_ols_60_180_mib_s": ols_mib_s("archive_lag_bytes", 60.0),
        "lag_ols_120_180_mib_s": ols_mib_s("archive_lag_bytes", 120.0),
        "sealed_ols_0_180_mib_s": ols_mib_s("sealed_unarchived_wal_bytes", 0.0),
        "sealed_ols_60_180_mib_s": ols_mib_s("sealed_unarchived_wal_bytes", 60.0),
        "sealed_ols_120_180_mib_s": ols_mib_s("sealed_unarchived_wal_bytes", 120.0),
    }


def compute_scaling_summary(rows: list[dict]) -> dict:
    out: dict = {}
    for ph in PHASES:
        phase = ph["phase"]
        by_arm: dict[str, dict] = {}
        for arm_name in ARM_LIST:
            rs = [r for r in rows if r["phase"] == phase and r["arm"] == arm_name]
            ok_rs = [r for r in rs if r["status"] == "ok"]
            by_arm[arm_name] = {
                "runs": len(rs),
                "ok_runs": len(ok_rs),
                "mean_tps": mean_val([float(r["ops_per_sec"]) for r in ok_rs]),
                "mean_p50_ms": mean_val([float(r["p50_ms"]) for r in ok_rs]),
                "mean_p99_ms": mean_val([float(r["p99_ms"]) for r in ok_rs]),
                "mean_p999_ms": mean_val([float(r["p999_ms"]) for r in ok_rs]),
                "mean_max_ms": mean_val([float(r["max_ms"]) for r in ok_rs if r.get("max_ms") is not None]),
                "mean_cpu_us_per_op": mean_val([float(r["process_cpu_us_per_op"]) for r in ok_rs if r.get("process_cpu_us_per_op") is not None]),
                "mean_proc_sample_cpu_pct": mean_val([float(r["proc_sample_cpu_pct"]) for r in ok_rs]),
                "mean_cpu_util_pct_of_avail": mean_val([float(r["cpu_util_pct_of_avail"]) for r in ok_rs]),
                "mean_worker_cpu_us_per_op": mean_val([float(r["worker_cpu_us_per_op"]) for r in ok_rs]),
                "mean_tokio_cpu_us_per_op": mean_val([float(r["tokio_cpu_us_per_op"]) for r in ok_rs]),
                "mean_v9_archive_cpu_us_per_op": mean_val([float(r["v9_archive_cpu_us_per_op"]) for r in ok_rs]),
                "mean_bg_lsm_cpu_us_per_op": mean_val([float(r["bg_lsm_cpu_us_per_op"]) for r in ok_rs]),
                "mean_other_cpu_us_per_op": mean_val([float(r["other_cpu_us_per_op"]) for r in ok_rs]),
                "mean_device_wa": mean_val([float(r["device_wa"]) for r in ok_rs if r.get("device_wa") is not None]),
            }
        out[phase] = {"arms": by_arm}
    return out


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    fieldnames: list[str] = []
    for r in rows:
        for k in r:
            if k not in fieldnames:
                fieldnames.append(k)
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    try:
        with tmp_path.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def acquire_ssd_exclusive_lock(
    lock_dir: Path = SSD_LOCK_DIR,
    lock_path: Path = SSD_LOCK_PATH,
    *,
    require_root_owner: bool = True,
) -> int:
    try:
        dir_st = os.lstat(lock_dir)
    except FileNotFoundError as exc:
        raise RuntimeError(
            f"Missing SSD lock directory {lock_dir}; run split_ssds_3.sh first to initialize disks and lock."
        ) from exc
    if not stat.S_ISDIR(dir_st.st_mode):
        raise RuntimeError(f"SSD lock directory {lock_dir} is not a real directory")
    if dir_st.st_mode & 0o002:
        raise RuntimeError(f"SSD lock directory {lock_dir} must not be world-writable")
    if require_root_owner and dir_st.st_uid != 0:
        raise RuntimeError(f"SSD lock directory {lock_dir} must be owned by root (uid=0), got uid={dir_st.st_uid}")

    try:
        fd = os.open(str(lock_path), os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except FileNotFoundError as exc:
        raise RuntimeError(
            f"Missing SSD lock file {lock_path}; run split_ssds_3.sh first to initialize disks and lock."
        ) from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise RuntimeError(f"SSD lock path {lock_path} is not a regular file")
        if require_root_owner and st.st_uid != 0:
            raise RuntimeError(f"SSD lock path {lock_path} must be owned by root (uid=0), got uid={st.st_uid}")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EWOULDBLOCK, errno.EAGAIN):
                raise RuntimeError(
                    f"Cannot acquire exclusive lock on {lock_path}; another benchmark runner or split_ssds_3.sh currently holds the SSD lock."
                ) from exc
            raise
    except BaseException:
        os.close(fd)
        raise
    return fd


def create_archive() -> str:
    if ARCHIVE_PATH.exists():
        ARCHIVE_PATH.unlink()
    with tarfile.open(ARCHIVE_PATH, "w:gz") as tf:
        tf.add(RESULTS_DIR, arcname=RESULTS_DIR.name)
    digest = sha256_file(ARCHIVE_PATH)
    ARCHIVE_SHA_PATH.write_text(f"{digest}  {ARCHIVE_PATH.name}\n")
    return digest


def main() -> int:
    def _handle_termination(signum, _frame):
        if _ACTIVE_PROC is not None and _ACTIVE_PROC.returncode is None:
            _signal_proc_group(_ACTIVE_PROC, signal.SIGTERM)
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, _handle_termination)
    signal.signal(signal.SIGINT, _handle_termination)

    parser = argparse.ArgumentParser()
    parser.add_argument("--sha-a", required=True)
    parser.add_argument("--sha-b", required=True)
    parser.add_argument("--patch-a", type=Path, required=True)
    parser.add_argument("--patch-a-sha256", required=True)
    parser.add_argument("--bench-patch-a", type=Path, required=True)
    parser.add_argument("--bench-patch-a-sha256", required=True)
    parser.add_argument("--patch-b", type=Path, required=True)
    parser.add_argument("--patch-b-sha256", required=True)
    parser.add_argument("--bench-patch-b", type=Path, required=True)
    parser.add_argument("--bench-patch-b-sha256", required=True)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()

    # All read-only preflight checks run before creating RESULTS_DIR.
    machine_type = gcp_metadata("instance/machine-type").rsplit("/", 1)[-1]
    zone = gcp_metadata("instance/zone").rsplit("/", 1)[-1]
    if machine_type != EXPECTED_MACHINE_TYPE:
        raise RuntimeError(f"MACHINE TYPE GATE FAILED: {machine_type!r} != {EXPECTED_MACHINE_TYPE!r}")

    aff = set(os.sched_getaffinity(0))
    if aff != EXPECTED_CPUS:
        raise RuntimeError(f"CPU AFFINITY GATE FAILED: {sorted(aff)} != {sorted(EXPECTED_CPUS)}")

    cores, vcpu_map = discover_core_pairs()
    ssd_lock_fd = acquire_ssd_exclusive_lock()
    try:
        return _run_with_ssd_lock(args, machine_type, zone, aff, cores, vcpu_map)
    finally:
        os.close(ssd_lock_fd)


def replace_run_rows(rows: list[dict], run_id: str, new_rows: list[dict]) -> list[dict]:
    return [r for r in rows if r.get("run_id") != run_id] + new_rows


def validate_perf_summary(plan: list[dict], done_ids: set[str], perf_out: dict[str, dict]) -> None:
    missing = [r["run_id"] for r in plan if r.get("perf") and r["run_id"] in done_ids and r["run_id"] not in perf_out]
    if missing:
        raise RuntimeError(f"Completed perf runs missing from perf_summary.json: {missing}")


def validate_resume_provenance(
    args: argparse.Namespace,
    host_meta: dict,
    builds: dict,
) -> dict:
    expected = {
        "sha_a": args.sha_a,
        "sha_b": args.sha_b,
        "patch_a_sha256": args.patch_a_sha256,
        "bench_patch_a_sha256": args.bench_patch_a_sha256,
        "patch_b_sha256": args.patch_b_sha256,
        "bench_patch_b_sha256": args.bench_patch_b_sha256,
    }
    for k, exp_v in expected.items():
        if host_meta.get(k) != exp_v:
            raise RuntimeError(f"Resume provenance mismatch for {k}: saved={host_meta.get(k)!r} != arg={exp_v!r}")
    for bkey, exp_sha, exp_patch in (
        ("release_a", args.sha_a, args.patch_a_sha256),
        ("release_b", args.sha_b, args.patch_b_sha256),
        ("bench_a",   args.sha_a, args.bench_patch_a_sha256),
        ("bench_b",   args.sha_b, args.bench_patch_b_sha256),
    ):
        be = builds.get(bkey)
        if not isinstance(be, dict) or be.get("sha") != exp_sha:
            raise RuntimeError(f"Resume provenance mismatch for builds[{bkey!r}].sha")
        patches = be.get("patches")
        if not isinstance(patches, list) or not patches or patches[0].get("sha256") != exp_patch:
            raise RuntimeError(f"Resume provenance mismatch for builds[{bkey!r}].patches[0].sha256")
        bin_path_raw = be.get("path")
        exp_bin_sha = be.get("sha256")
        if not isinstance(bin_path_raw, str) or not bin_path_raw:
            raise RuntimeError(f"Resume provenance missing builds[{bkey!r}].path")
        if not isinstance(exp_bin_sha, str) or not exp_bin_sha:
            raise RuntimeError(f"Resume provenance missing builds[{bkey!r}].sha256")
        bin_path = Path(bin_path_raw)
        if not bin_path.is_file():
            raise RuntimeError(f"Resume provenance binary missing for builds[{bkey!r}]: {bin_path}")
        actual_bin_sha = sha256_file(bin_path)
        if actual_bin_sha != exp_bin_sha:
            raise RuntimeError(
                f"Resume provenance mismatch for builds[{bkey!r}].sha256: "
                f"actual={actual_bin_sha!r} != saved={exp_bin_sha!r}"
            )
    return expected


def _run_with_ssd_lock(
    args: argparse.Namespace,
    machine_type: str,
    zone: str,
    aff: set[int],
    cores: list[list[int]],
    vcpu_map: dict[int, list[int]],
) -> int:
    ssd0_src, ssd0_dev, ssd0_st_dev = verify_mount(SSD0_MOUNT)
    ssd1_src, ssd1_dev, ssd1_st_dev = verify_mount(SSD1_MOUNT)
    ssd2_src, ssd2_dev, ssd2_st_dev = verify_mount(SSD2_MOUNT)
    if len({ssd0_dev, ssd1_dev, ssd2_dev}) != 3 or len({ssd0_st_dev, ssd1_st_dev, ssd2_st_dev}) != 3:
        raise RuntimeError(f"Expected 3 distinct NVMe devices, got {ssd0_dev} / {ssd1_dev} / {ssd2_dev}")

    rustc_ver = run_cmd(["rustc", "--version"], capture=True, timeout=30.0).stdout.strip()

    if args.resume:
        if not RESULTS_DIR.is_dir():
            raise RuntimeError(f"--resume requested but RESULTS_DIR missing: {RESULTS_DIR}")
        plan = json.loads((RESULTS_DIR / "plan.json").read_text())
        # Keep perf_rec_s synced with current PHASES definition for unrun perf_hotpath_10s.
        phase_rec_override = {ph["phase"]: ph.get("perf_rec_s") for ph in PHASES}
        for r in plan:
            if r.get("perf") and r["phase"] in phase_rec_override:
                r["perf_rec_s"] = phase_rec_override[r["phase"]]
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")
        builds = json.loads((RESULTS_DIR / "builds.json").read_text())
        host_meta = json.loads((RESULTS_DIR / "host-metadata.json").read_text())
        validated_prov = validate_resume_provenance(args, host_meta, builds)
        fio_data = json.loads((RESULTS_DIR / "fio_summary.json").read_text())
        fio_gate_passed = bool(fio_data["gate"]["passed"])
        if not fio_gate_passed:
            raise RuntimeError("Cannot resume: existing fio gate did not pass")
        partial_csv = RESULTS_DIR / "runs.partial.csv"
        tel_partial_csv = RESULTS_DIR / "thread_telemetry.partial.csv"
        rows_out = list(csv.DictReader(partial_csv.open())) if partial_csv.is_file() else []
        telemetry_out = list(csv.DictReader(tel_partial_csv.open())) if tel_partial_csv.is_file() else []
        telemetry_run_ids = {r.get("run_id") for r in telemetry_out if r.get("run_id")}
        done_ids: set[str] = set()
        for r in rows_out:
            rid = r["run_id"]
            if r.get("status") != "ok":
                continue
            rj = RESULTS_DIR / "runs" / rid / "result.json"
            mj = RESULTS_DIR / "runs" / rid / "run-metadata.json"
            if not (rj.is_file() and mj.is_file()):
                raise RuntimeError(f"Resume integrity check failed for {rid}: missing result.json or run-metadata.json")
            meta_j = json.loads(mj.read_text())
            if meta_j.get("status") != "ok":
                raise RuntimeError(f"Resume integrity check failed for {rid}: metadata status={meta_j.get('status')}")
            if rid not in telemetry_run_ids:
                raise RuntimeError(
                    f"Resume integrity check failed for {rid}: missing thread telemetry checkpoint rows"
                )
            done_ids.add(rid)
        planned_total = len(plan)
        started = len(done_ids)
        completed = len(done_ids)
        export_complete = False
        err_msg = None
        scaling_summary: dict | None = None
        print(f"=== RESUMING: {completed}/{planned_total} runs already ok ===", flush=True)
    else:
        if RESULTS_DIR.exists():
            raise RuntimeError(f"Refusing to overwrite existing RESULTS_DIR: {RESULTS_DIR}")
        RESULTS_DIR.mkdir(parents=True, exist_ok=False)
        plan = build_plan(vcpu_map, cores)
        planned_total = len(plan)
        started = 0
        completed = 0
        export_complete = False
        fio_gate_passed = False
        err_msg = None
        rows_out = []
        telemetry_out = []
        done_ids = set()
        scaling_summary = None
        validated_prov = {
            "sha_a": args.sha_a,
            "sha_b": args.sha_b,
            "patch_a_sha256": args.patch_a_sha256,
            "bench_patch_a_sha256": args.bench_patch_a_sha256,
            "patch_b_sha256": args.patch_b_sha256,
            "bench_patch_b_sha256": args.bench_patch_b_sha256,
        }

    try:
        if not args.resume:
            host_meta = {
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "machine_type": machine_type,
                "zone": zone,
                "cpu_model": read_cpu_model(),
                "cpu_count": os.cpu_count(),
                "effective_cpus": sorted(aff),
                "physical_core_pairs": cores,
                "affinity_vcpu_map": {str(k): v for k, v in vcpu_map.items()},
                "kernel": platform.release(),
                "arch": platform.machine(),
                "rustc_version": rustc_ver,
                "ssd0": {"source": ssd0_src, "dev": ssd0_dev, "st_dev": ssd0_st_dev},
                "ssd1": {"source": ssd1_src, "dev": ssd1_dev, "st_dev": ssd1_st_dev},
                "ssd2": {"source": ssd2_src, "dev": ssd2_dev, "st_dev": ssd2_st_dev},
                **validated_prov,
            }
            (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")
            (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

            print("=== Running upfront fio gate (3 SSDs) ===", flush=True)
            fio0 = run_fio("fio-ssd0", SSD0_MOUNT / "work" / "fio")
            fio1 = run_fio("fio-ssd1", SSD1_MOUNT / "work" / "fio")
            fio2 = run_fio("fio-ssd2", SSD2_MOUNT / "work" / "fio")
            gate = check_fio_gate(fio0, fio1, fio2)
            fio_gate_passed = bool(gate["passed"])
            (RESULTS_DIR / "fio_summary.json").write_text(
                json.dumps({"ssd0": fio0, "ssd1": fio1, "ssd2": fio2, "gate": gate}, indent=2) + "\n"
            )
            print(f"fio ssd0={fio0['write_mib_s']} MiB/s fsync={fio0['fdatasync_mean_us']} us", flush=True)
            print(f"fio ssd1={fio1['write_mib_s']} MiB/s fsync={fio1['fdatasync_mean_us']} us", flush=True)
            print(f"fio ssd2={fio2['write_mib_s']} MiB/s fsync={fio2['fdatasync_mean_us']} us", flush=True)
            print(f"fio gate={gate}", flush=True)
            if not fio_gate_passed:
                raise RuntimeError(f"FIO GATE FAILED: {gate['reasons']}")

            print("=== Probing perf events ===", flush=True)
            perf_events = probe_perf_events()

            print("=== Building release + bench binaries ===", flush=True)
            builds = build_binaries(args)
            (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")
            print("=== Build complete ===", flush=True)
        else:
            print("=== Probing perf events (resume) ===", flush=True)
            perf_events = probe_perf_events()

        mutex_out: list[dict] = []
        wal_pipeline_out: list[dict] = []
        mvcc_async_pub_out: list[dict] = []
        perf_stat_out: list[dict] = []
        perf_out: dict[str, dict] = {}
        for row in plan:
            if row["run_id"] in done_ids:
                if row.get("diag"):
                    saved_rec = json.loads((RESULTS_DIR / "runs" / row["run_id"] / "result.json").read_text())
                    saved_ops = int(saved_rec["result"]["ops"])
                    m_rows = extract_mutex_rows(row, saved_rec, saved_ops)
                    if not m_rows:
                        raise RuntimeError(f"Resume: {row['run_id']} diag=True but mutex_lock_diagnostics empty")
                    wp_row = extract_wal_pipeline_row(row, saved_rec)
                    if wp_row is None:
                        raise RuntimeError(f"Resume: {row['run_id']} diag=True but wal_pipeline missing")
                    mutex_out.extend(m_rows)
                    wal_pipeline_out.append(wp_row)
                    saved_out_row = next((x for x in rows_out if x.get("run_id") == row["run_id"]), {})
                    mvcc_async_pub_out.append(extract_mvcc_async_pub_row(row, saved_rec, saved_ops, saved_out_row, m_rows, wp_row))
                if row.get("perf_stat"):
                    ps_path = RESULTS_DIR / "runs" / row["run_id"] / "perf-stat.json"
                    if not ps_path.is_file():
                        raise RuntimeError(f"Resume: {row['run_id']} perf_stat=True but perf-stat.json missing")
                    perf_stat_out.append(json.loads(ps_path.read_text()))
                if row.get("perf"):
                    perf_res_path = RESULTS_DIR / "runs" / row["run_id"] / "perf-result.json"
                    if not perf_res_path.is_file():
                        raise RuntimeError(f"Resume: {row['run_id']} perf=True but perf-result.json missing: {perf_res_path}")
                    perf_out[row["run_id"]] = json.loads(perf_res_path.read_text())
                safe_print(f"[SKIP] {row['run_id']} (already ok)")
                continue
            started += 1
            safe_print(
                f"[{started}/{planned_total}] {row['run_id']} (build={row['build']}, diag={row['diag']}, aff={row['affinity_mode']}, T={row['tokio_threads']}, C={row['archive_max_concurrency']})"
            )
            out_row, t_rows, m_rows, wp_row, perf_res, mvcc_pub_row = execute_run(
                row,
                builds[row["build"]],
                ssd0_dev,
                ssd1_dev,
                ssd2_dev,
                ssd0_st_dev,
                ssd1_st_dev,
                ssd2_st_dev,
                perf_events=perf_events if (row.get("perf") or row.get("perf_stat")) else None,
            )
            rows_out = replace_run_rows(rows_out, row["run_id"], [out_row])
            telemetry_out = replace_run_rows(telemetry_out, row["run_id"], t_rows)
            mutex_out = replace_run_rows(mutex_out, row["run_id"], m_rows)
            if wp_row is not None:
                wal_pipeline_out = replace_run_rows(wal_pipeline_out, row["run_id"], [wp_row])
            if mvcc_pub_row is not None:
                mvcc_async_pub_out = replace_run_rows(mvcc_async_pub_out, row["run_id"], [mvcc_pub_row])
            if row.get("perf_stat") and perf_res is not None:
                perf_stat_out = replace_run_rows(perf_stat_out, row["run_id"], [perf_res])
            if row.get("perf") and perf_res is not None:
                perf_out[row["run_id"]] = perf_res
            if out_row.get("status") == "ok":
                done_ids.add(row["run_id"])
                completed += 1
            else:
                safe_print(f"RUN_NON_OK: {row['run_id']} status={out_row.get('status')}")
            # Commit telemetry before runs so resume never treats a run row as
            # recoverably complete without its corresponding telemetry rows.
            write_csv(RESULTS_DIR / "thread_telemetry.partial.csv", telemetry_out)
            write_csv(RESULTS_DIR / "runs.partial.csv", rows_out)

        validate_perf_summary(plan, done_ids, perf_out)
        scaling_summary = compute_scaling_summary(rows_out)
        write_csv(RESULTS_DIR / "runs.csv", rows_out)
        write_csv(RESULTS_DIR / "thread_telemetry.csv", telemetry_out)
        write_csv(RESULTS_DIR / "mutex_lock_summary.csv", mutex_out)
        write_csv(RESULTS_DIR / "wal_pipeline_summary.csv", wal_pipeline_out)
        write_csv(RESULTS_DIR / "mvcc_async_pub_summary.csv", mvcc_async_pub_out)
        write_csv(RESULTS_DIR / "perf_stat_summary.csv", perf_stat_out)
        (RESULTS_DIR / "perf_summary.json").write_text(json.dumps(perf_out, indent=2) + "\n")
        export_complete = True
        non_ok_ids = [r["run_id"] for r in rows_out if r.get("status") != "ok"]
        if non_ok_ids:
            err_msg = f"non-ok runs recorded: {non_ok_ids}"
            safe_print(f"RUN_INCOMPLETE: {err_msg}")
        else:
            safe_print("=== ALL RUNS COMPLETE ===")
    except BaseException as exc:
        err_msg = repr(exc)
        safe_print(f"RUN_ERROR: {err_msg}")
        raise
    finally:
        def write_status_files(is_ok: bool, error_text: str | None) -> None:
            (RESULTS_DIR / "summary.json").write_text(
                json.dumps(
                    {
                        "complete": is_ok,
                        "export_complete": export_complete,
                        "machine_type": machine_type,
                        "zone": zone,
                        "fio_gate_passed": fio_gate_passed,
                        "planned_runs": planned_total,
                        "completed_runs": completed,
                        "non_ok_runs": [r["run_id"] for r in rows_out if r.get("status") != "ok"],
                        "scaling_summary": scaling_summary,
                        **validated_prov,
                        "error": error_text,
                    },
                    indent=2,
                )
                + "\n"
            )
            (RESULTS_DIR / "remote-exit.json").write_text(
                json.dumps(
                    {
                        "failed": not is_ok,
                        "runs_started": started,
                        "runs_completed": completed,
                        "export_complete": export_complete,
                        "fio_gate_passed": fio_gate_passed,
                        "error": error_text,
                    },
                    indent=2,
                )
                + "\n"
            )

        ok_runs = sum(1 for r in rows_out if r.get("status") == "ok")
        ok = (
            fio_gate_passed
            and completed == planned_total
            and ok_runs == planned_total
            and export_complete
            and err_msg is None
        )
        write_status_files(ok, err_msg)
        if ok:
            try:
                digest = create_archive()
            except BaseException as arch_exc:
                err_msg = f"archive creation failed: {arch_exc!r}"
                safe_print(f"RUN_ERROR: {err_msg}")
                write_status_files(False, err_msg)
                raise
            safe_print(f"ARCHIVE_READY: {ARCHIVE_PATH} sha256={digest}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
