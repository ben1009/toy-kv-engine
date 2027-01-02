#!/usr/bin/env python3
"""Same-host Z3 22-vCPU 3-SSD V9 hardware scaling benchmark (49 uninstrumented Release runs).

Builds 1 binary from one pinned main SHA + SHA-256-verified v9-22vcpu-cli.patch:
- release: uninstrumented Release (--no-default-features) -> 49 runs on z3-highmem-22-highlssd

Fixed parameters across all runs (matching PR #1002):
  V9, TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=2, H4 off, P=4, C=1024,
  1 KiB values, 1 GiB/lane segment, 2 GiB target SST, memtable_limit=8, 20 GiB spool.

Arms (8):
- Same-host 16-vCPU controls (4L2W, T=10):
    C16_4L2W_T10_ssd1  (16 vCPUs = 8 physical cores, archive=ssd1)
    C16_4L2W_T10_ssd2  (16 vCPUs = 8 physical cores, archive=ssd2)
- 22-vCPU full-host sweep (archive=ssd2):
    F22_4L2W_T10, F22_4L2W_T16, F22_4L2W_T20
    F22_4L4W_T10, F22_4L4W_T16, F22_4L4W_T20

Phases (49 total runs):
- Phase 1 (hotpath_2s, 24 runs): 8 arms x 3 cyclic-balanced rounds, 0s warmup + 2s measure,
  compaction=none, sample=10 (short-window no-compaction write-path diagnostic)
- Phase 2 (full_45s, 24 runs): 8 arms x 3 cyclic-balanced rounds, 3s warmup + 45s measure,
  compaction=leveled, sample=16
- Phase 3 (sustained_180s, 1 run): best 22-vCPU full_45s arm, 3s warmup + 180s measure,
  compaction=leveled, sample=32, 1 Hz backlog CSV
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
RESULTS_DIR = RESULTS_ROOT / "z3-v9-22vcpu-scale"
ARCHIVE_PATH = RESULTS_ROOT / "z3-v9-22vcpu-scale.tgz"
ARCHIVE_SHA_PATH = RESULTS_ROOT / "z3-v9-22vcpu-scale.tgz.sha256"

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
    "C16_4L2W_T10_ssd1": {"short": "C1", "vcpus": 16, "lanes": 4, "workers": 2, "w_per_lane": 256, "tokio_threads": 10, "archive_disk": "ssd1"},
    "C16_4L2W_T10_ssd2": {"short": "C2", "vcpus": 16, "lanes": 4, "workers": 2, "w_per_lane": 256, "tokio_threads": 10, "archive_disk": "ssd2"},
    "F22_4L2W_T10":      {"short": "L2T10", "vcpus": 22, "lanes": 4, "workers": 2, "w_per_lane": 256, "tokio_threads": 10, "archive_disk": "ssd2"},
    "F22_4L2W_T16":      {"short": "L2T16", "vcpus": 22, "lanes": 4, "workers": 2, "w_per_lane": 256, "tokio_threads": 16, "archive_disk": "ssd2"},
    "F22_4L2W_T20":      {"short": "L2T20", "vcpus": 22, "lanes": 4, "workers": 2, "w_per_lane": 256, "tokio_threads": 20, "archive_disk": "ssd2"},
    "F22_4L4W_T10":      {"short": "L4T10", "vcpus": 22, "lanes": 4, "workers": 4, "w_per_lane": 256, "tokio_threads": 10, "archive_disk": "ssd2"},
    "F22_4L4W_T16":      {"short": "L4T16", "vcpus": 22, "lanes": 4, "workers": 4, "w_per_lane": 256, "tokio_threads": 16, "archive_disk": "ssd2"},
    "F22_4L4W_T20":      {"short": "L4T20", "vcpus": 22, "lanes": 4, "workers": 4, "w_per_lane": 256, "tokio_threads": 20, "archive_disk": "ssd2"},
}

ARM_LIST = tuple(ARMS.keys())
ROUND_ORDERS = (
    (1, ARM_LIST),
    (2, ARM_LIST[3:] + ARM_LIST[:3]),
    (3, ARM_LIST[6:] + ARM_LIST[:6]),
)

WORKLOADS = (
    {
        "phase": "hotpath_2s",
        "warmup_secs": 0,
        "measure_secs": 2,
        "compaction": "none",
        "latency_sample_every": 10,
    },
    {
        "phase": "full_45s",
        "warmup_secs": 3,
        "measure_secs": 45,
        "compaction": "leveled",
        "latency_sample_every": 16,
    },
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


def build_plan(vcpu_map: dict[int, list[int]]) -> list[dict]:
    plan: list[dict] = []
    for wl in WORKLOADS:
        phase = wl["phase"]
        for rnd, order in ROUND_ORDERS:
            for arm_name in order:
                spec = ARMS[arm_name]
                pinned = vcpu_map[spec["vcpus"]]
                plan.append(
                    {
                        "run_id": f"{phase}_r{rnd}_{arm_name}",
                        "phase": phase,
                        "round": rnd,
                        "arm": arm_name,
                        "arm_short": spec["short"],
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
                        "compaction": wl["compaction"],
                        "archive_disk": spec["archive_disk"],
                        "warmup_secs": wl["warmup_secs"],
                        "measure_secs": wl["measure_secs"],
                        "latency_sample_every": wl["latency_sample_every"],
                        "archive_max_concurrency": ARCHIVE_MAX_CONCURRENCY,
                        "quiet_s": 0.75,
                    }
                )
    return plan


def build_release_binary(args) -> dict:
    p_cli = args.patch_path.resolve(strict=True)
    actual = sha256_file(p_cli)
    if actual != args.patch_sha256:
        raise RuntimeError(f"patch SHA-256 mismatch: {actual} != {args.patch_sha256}")

    BIN_DIR.mkdir(parents=True, exist_ok=True)
    if REPO_MAIN.exists():
        shutil.rmtree(REPO_MAIN)
    run_cmd(["git", "clone", "--no-checkout", REPO_URL, str(REPO_MAIN)], timeout=300.0)
    run_cmd(["git", "checkout", "--force", "--detach", args.main_sha], cwd=REPO_MAIN, timeout=120.0)
    rustc_ver = run_cmd(["rustc", "--version"], cwd=REPO_MAIN, capture=True, timeout=30.0).stdout.strip()
    run_cmd(["git", "apply", "--check", str(p_cli)], cwd=REPO_MAIN, timeout=60.0)
    run_cmd(["git", "apply", str(p_cli)], cwd=REPO_MAIN, timeout=60.0)

    t0 = time.monotonic()
    run_cmd(
        [
            "cargo",
            "build",
            "--locked",
            "--release",
            "--package",
            "kv-engine",
            "--no-default-features",
            "--bin",
            "write-perf",
        ],
        cwd=REPO_MAIN,
        timeout=1200.0,
    )
    secs = round(time.monotonic() - t0, 2)
    src = REPO_MAIN / "target" / "release" / "write-perf"
    dst = BIN_DIR / f"write-perf-release-{args.main_sha[:8]}"
    shutil.copy2(src, dst)
    print(f"Built release ({args.main_sha[:8]}) in {secs}s", flush=True)
    return {
        "release": {
            "sha": args.main_sha,
            "key": "release",
            "path": str(dst),
            "sha256": sha256_file(dst),
            "build_secs": secs,
            "feature_args": ["--no-default-features"],
            "rustc_version": rustc_ver,
            "patches": [{"name": p_cli.name, "sha256": args.patch_sha256}],
        }
    }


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
) -> tuple[dict, list[dict]]:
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

    env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
    env.update(
        TOYKV_WAL_V8_LANES=str(lanes),
        TOYKV_WAL_V8_WORKERS=str(row["workers"]),
        TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS=str(row["w_per_lane"]),
        TOYKV_WAL_V8_NATIVE_PREP_PERMITS=str(P_GLOBAL),
        TOYKV_WAL_V8_INLINE_PAGE_PACKING="0",
        TOYKV_PITR_V8_INCREMENTAL_SEAL="0",
        TOYKV_PITR_V9_ARCHIVE_MAX_CONCURRENCY=str(ARCHIVE_MAX_CONCURRENCY),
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
                    }, []
                raise RuntimeError(f"{run_id}: exited early (rc={rc}): {stderr_text[:500]}")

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
                }, []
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
        if v9_tel.get("max_concurrency") != ARCHIVE_MAX_CONCURRENCY:
            raise RuntimeError(
                f"{run_id}: archive_telemetry.max_concurrency={v9_tel.get('max_concurrency')} != {ARCHIVE_MAX_CONCURRENCY}"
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
            "source_sha": build["sha"],
            "binary_sha256": build["sha256"],
            "grp_max_threads": grp_max_threads,
            "grp_cpu_pct": {g: round(grp_cpu_pct[g], 2) for g in THREAD_GROUPS},
            "proc_sample_cpu_pct": round(proc_sample_cpu_pct, 2),
            "cpu_util_pct_of_avail": round(cpu_util_pct_of_avail, 2),
            "disk_ssd0": m0,
            "disk_ssd1": m1,
            "fs_audit": fs_audit,
            "pitr_status_summary": pitr_st,
            "ru_maxrss_mib": ru_maxrss_mib,
            "peak_rss_mib": round(peak_rss_mib, 2),
            "ops": ops,
            "ops_per_sec": round(tps, 2),
            "process_cpu_us_per_op": round(proc_cpu_us_per_op, 3) if proc_cpu_us_per_op is not None else None,
        }
        (out_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

        out_row = {
            "run_id": run_id,
            "status": "ok",
            "phase": row["phase"],
            "round": row["round"],
            "arm": row["arm"],
            "arm_short": row["arm_short"],
            "vcpus": row["vcpus"],
            "lanes": lanes,
            "workers": row["workers"],
            "w_per_lane": row["w_per_lane"],
            "w_total": row["w_total"],
            "tokio_threads": row["tokio_threads"],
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
        }
        return out_row, telemetry_rows
    finally:
        stop_and_reap(proc)
        if _ACTIVE_PROC is proc:
            _ACTIVE_PROC = None
        shutil.rmtree(run_dir0, ignore_errors=True)
        shutil.rmtree(run_dir1, ignore_errors=True)
        shutil.rmtree(run_dir2, ignore_errors=True)
        try:
            flush_filesystems()
        except Exception as exc:
            print(f"WARN: post-run sync failed: {exc!r}", flush=True)


def compute_scaling_summary(rows: list[dict]) -> dict:
    out: dict = {}
    for phase in ("hotpath_2s", "full_45s"):
        by_arm: dict[str, dict] = {}
        for arm_name in ARMS:
            rs = [r for r in rows if r["phase"] == phase and r["arm"] == arm_name]
            ok_rs = [r for r in rs if r["status"] == "ok"]
            by_arm[arm_name] = {
                "runs": len(rs),
                "ok_runs": len(ok_rs),
                "spool_overflow_runs": len(rs) - len(ok_rs),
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
                "mean_agg_read_mib_s": mean_val([float(r["agg_read_mib_s"]) for r in ok_rs]),
                "mean_agg_write_mib_s": mean_val([float(r["agg_write_mib_s"]) for r in ok_rs]),
                "mean_device_wa": mean_val([float(r["device_wa"]) for r in ok_rs if r.get("device_wa") is not None]),
            }

        def ratio(num_arm: str, den_arm: str) -> float | None:
            a = by_arm[num_arm]["mean_tps"]
            b = by_arm[den_arm]["mean_tps"]
            return round(a / b, 4) if (a is not None and b is not None and b > 0) else None

        f22_arms = [a for a in ARMS if a.startswith("F22_") and by_arm[a]["mean_tps"] is not None]
        best_22 = max(f22_arms, key=lambda a: by_arm[a]["mean_tps"]) if f22_arms else None
        out[phase] = {
            "arms": by_arm,
            "best_22vcpu_arm": best_22,
            "comparisons": {
                "ssd2_vs_ssd1_at_16vcpu": ratio("C16_4L2W_T10_ssd2", "C16_4L2W_T10_ssd1"),
                "best_22_over_c16_ssd1": ratio(best_22, "C16_4L2W_T10_ssd1") if best_22 else None,
                "best_22_over_c16_ssd2": ratio(best_22, "C16_4L2W_T10_ssd2") if best_22 else None,
                "f22_4L4W_over_4L2W_T10": ratio("F22_4L4W_T10", "F22_4L2W_T10"),
                "f22_4L4W_over_4L2W_T16": ratio("F22_4L4W_T16", "F22_4L2W_T16"),
                "f22_4L4W_over_4L2W_T20": ratio("F22_4L4W_T20", "F22_4L2W_T20"),
            },
        }
    return out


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


def acquire_ssd_shared_lock(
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
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EWOULDBLOCK, errno.EAGAIN):
                raise RuntimeError(
                    f"Cannot acquire shared lock on {lock_path}; split_ssds_3.sh currently holds the exclusive SSD lock."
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
    parser.add_argument("--main-sha", required=True)
    parser.add_argument("--patch-path", type=Path, required=True)
    parser.add_argument("--patch-sha256", required=True)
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
    ssd_lock_fd = acquire_ssd_shared_lock()
    try:
        return _run_with_ssd_lock(args, machine_type, zone, aff, cores, vcpu_map)
    finally:
        os.close(ssd_lock_fd)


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

    if RESULTS_DIR.exists():
        raise RuntimeError(f"Refusing to overwrite existing RESULTS_DIR: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=False)

    plan = build_plan(vcpu_map)
    planned_total = len(plan) + 1  # +1 for sustained_180s on best 22-vCPU full_45s arm
    sustained_selected_arm: str | None = None
    started = 0
    completed = 0
    export_complete = False
    fio_gate_passed = False
    err_msg = None
    rows_out: list[dict] = []
    telemetry_out: list[dict] = []
    scaling_summary: dict | None = None

    try:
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
            "main_sha": args.main_sha,
            "patch_sha256": args.patch_sha256,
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

        print("=== Building release binary ===", flush=True)
        builds = build_release_binary(args)
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")
        print("=== Build complete ===", flush=True)

        for row in plan:
            started += 1
            print(
                f"[{started}/{planned_total}] {row['run_id']} (cpus={row['vcpus']}, {row['lanes']}L{row['workers']}W, T={row['tokio_threads']}, arch={row['archive_disk']}, {row['phase']})",
                flush=True,
            )
            out_row, t_rows = execute_run(
                row,
                builds["release"],
                ssd0_dev,
                ssd1_dev,
                ssd2_dev,
                ssd0_st_dev,
                ssd1_st_dev,
                ssd2_st_dev,
            )
            rows_out.append(out_row)
            telemetry_out.extend(t_rows)
            if out_row.get("status") == "ok":
                completed += 1
            else:
                print(
                    f"RUN_NON_OK: {row['run_id']} status={out_row.get('status')}",
                    flush=True,
                )
            write_csv(RESULTS_DIR / "runs.partial.csv", rows_out)
            write_csv(RESULTS_DIR / "thread_telemetry.partial.csv", telemetry_out)

        # Select the best 22-vCPU arm from full_45s for the 180s sustained validation run.
        phase2_summary = compute_scaling_summary(rows_out)["full_45s"]
        sustained_selected_arm = phase2_summary.get("best_22vcpu_arm") or "F22_4L2W_T16"
        spec = ARMS[sustained_selected_arm]
        pinned = vcpu_map[spec["vcpus"]]
        sustained_row = {
            "run_id": f"sustained_180s_{sustained_selected_arm}",
            "phase": "sustained_180s",
            "round": 1,
            "arm": sustained_selected_arm,
            "arm_short": spec["short"],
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
            "compaction": "leveled",
            "archive_disk": spec["archive_disk"],
            "warmup_secs": 3,
            "measure_secs": 180,
            "latency_sample_every": 32,
            "archive_max_concurrency": ARCHIVE_MAX_CONCURRENCY,
            "quiet_s": 0.75,
        }
        plan.append(sustained_row)
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")
        started += 1
        print(
            f"[{started}/{planned_total}] {sustained_row['run_id']} (BEST 22-vCPU ARM, 180s + 1 Hz backlog)",
            flush=True,
        )
        out_row, t_rows = execute_run(
            sustained_row,
            builds["release"],
            ssd0_dev,
            ssd1_dev,
            ssd2_dev,
            ssd0_st_dev,
            ssd1_st_dev,
            ssd2_st_dev,
            backlog_csv_path=RESULTS_DIR / "sustained_180s_backlog.csv",
        )
        rows_out.append(out_row)
        telemetry_out.extend(t_rows)
        if out_row.get("status") == "ok":
            completed += 1
        else:
            print(
                f"RUN_NON_OK: {sustained_row['run_id']} status={out_row.get('status')}",
                flush=True,
            )

        scaling_summary = compute_scaling_summary(rows_out)
        scaling_summary["sustained_180s"] = {
            "selected_arm": sustained_selected_arm,
            "row": out_row,
        }
        write_csv(RESULTS_DIR / "runs.csv", rows_out)
        write_csv(RESULTS_DIR / "thread_telemetry.csv", telemetry_out)
        export_complete = True
        non_ok_ids = [r["run_id"] for r in rows_out if r.get("status") != "ok"]
        if non_ok_ids:
            err_msg = f"non-ok runs recorded: {non_ok_ids}"
            print(f"RUN_INCOMPLETE: {err_msg}", flush=True)
        else:
            print("=== ALL RUNS COMPLETE ===", flush=True)
    except BaseException as exc:
        err_msg = repr(exc)
        print(f"RUN_ERROR: {err_msg}", flush=True)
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
                        "sustained_selected_arm": sustained_selected_arm,
                        "non_ok_runs": [r["run_id"] for r in rows_out if r.get("status") != "ok"],
                        "scaling_summary": scaling_summary,
                        "main_sha": args.main_sha,
                        "patch_sha256": args.patch_sha256,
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
                print(f"RUN_ERROR: {err_msg}", flush=True)
                write_status_files(False, err_msg)
                raise
            print(f"ARCHIVE_READY: {ARCHIVE_PATH} sha256={digest}", flush=True)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
