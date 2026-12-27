#!/usr/bin/env python3
"""Run 38-run R6a Z3 single-SSD A/B (#891/f85eda40 Arm A vs #892/639ee459 Arm B)."""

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
RESULTS_DIR = MOUNT_POINT / "results" / "p2-ab-z3"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

PURE_WAL_SEGMENT_BYTES = 1024 * 1024 * 1024  # 1 GiB
PURE_WAL_TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
PITR_SEGMENT_BYTES = 512 * 1024 * 1024  # 512 MiB
PITR_TARGET_SST_SIZE = 512 * 1024 * 1024  # 512 MiB

CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
EXPECTED_CPUS = frozenset(range(16))
SAMPLE_ENV = "TOYKV_WAL_V8_WORKER_CPU_SAMPLE_EVERY"

R1_COUNTER_KEYS = [
    "retire_durable_fast_path_count",
    "retire_durable_pinned_fallback_count",
    "retire_owner_batch_count",
    "retire_extracted_spills",
    "retire_batch_ops_spills",
    "retire_extracted_grows",
    "retire_batch_ops_grows",
    "retire_items_spills",
    "retire_pinned_fallback",
    "retire_owner_switches",
    "retire_ledger_entries",
]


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
    fs, opts = run_cmd(["findmnt", "-no", "FSTYPE,OPTIONS", str(MOUNT_POINT)], capture=True).stdout.split()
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


def collect_host_metadata(mount_src: str, dev: str, arm_a: str, arm_b: str) -> dict:
    def cmd_out(cmd):
        return run_cmd(cmd, capture=True, check=False).stdout.strip()

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpu_count": os.cpu_count(),
        "cpu_model": cmd_out(["bash", "-c", "lscpu | sed -n 's/^Model name:[[:space:]]*//p' | head -n1"]),
        "mem_total_kib": cmd_out(["bash", "-c", "awk '/MemTotal/ {print $2}' /proc/meminfo"]),
        "mount_point": str(MOUNT_POINT),
        "mount_source": mount_src,
        "block_device": dev,
        "mount_opts": cmd_out(["findmnt", "-no", "SOURCE,FSTYPE,OPTIONS", str(MOUNT_POINT)]),
        "arm_a_sha": arm_a,
        "arm_b_sha": arm_b,
        "source_patch_sha256": None,
    }


def prepare_checkout_and_build(
    repo_dir: Path,
    sha: str,
    label: str,
    feature_args: list[str],
    target_dir: Path,
    cargo_env: dict[str, str],
):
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
    bin_path = BIN_DIR / f"write-perf-{sha[:8]}-{label}"
    t0 = time.time()
    print(f"Building {bin_path.name} ({' '.join(feature_args)})...", flush=True)
    run_cmd(
        ["cargo", "build", "--locked", "--release", *feature_args, "--bin", "write-perf"],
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
        "tokio_worker_cpu_sum_pct": round(sum(tokio_pcts), 2),
        "tokio_worker_cpu_max_pct": round(max(tokio_pcts), 2) if tokio_pcts else 0.0,
        "tokio_worker_count": len(tokio_pcts),
        "all_threads_cpu_sum_pct": round(total_pct, 2),
        "exited_thread_count": len(exited),
        "exited_wal_io_worker_count": exited_wal_worker_count,
        "cpu_sample_incomplete": len(exited) > 0 or not any("wal-io-worker" in v[0] for v in d1.values()),
        "top_threads": per_tid[:10],
    }


def pin_cpus() -> list[int]:
    os.sched_setaffinity(0, EXPECTED_CPUS)
    actual = os.sched_getaffinity(0)
    if actual != EXPECTED_CPUS:
        raise RuntimeError(
            f"Unexpected CPU affinity: expected {sorted(EXPECTED_CPUS)}, got {sorted(actual)}"
        )
    return sorted(actual)


def run_cmd_with_rusage(cmd, *, env, stdout_path: Path, stderr_path: Path, sample_start_s: float, sample_end_s: float, perf_attach=None):
    t_start = time.monotonic()
    perf_rc = None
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
                elif s0 is not None and now >= t_start + sample_end_s:
                    cand = snapshot_proc_threads(proc.pid)
                    if cand[1]:
                        s1 = cand
                    break
                time.sleep(0.05)
        else:
            perf_prefix, perf_data_path, perf_log_path, delay_s, dur_s = perf_attach
            time.sleep(delay_s)
            if proc_alive_not_zombie(proc.pid):
                with perf_data_path.open("wb") as pdata_f, perf_log_path.open("w") as plog_f:
                    rec = subprocess.Popen(
                        [
                            *perf_prefix,
                            "perf", "record",
                            "-e", "cpu-clock:u",
                            "-F", "397",
                            "--call-graph", "dwarf,8192",
                            "-o", "-",
                            "-p", str(proc.pid),
                            "--", "sleep", str(dur_s),
                        ],
                        stdout=pdata_f,
                        stderr=plog_f,
                    )
                    perf_rc = rec.wait(timeout=30)
        t_stats = (
            compute_thread_stats(s0, s1)
            if (perf_attach is None and s0 is not None and s1 is not None)
            else {"sample_ok": False, "cpu_sample_incomplete": True}
        )
        _, status, rusage = os.wait4(proc.pid, 0)
        rc = os.waitstatus_to_exitcode(status)
    return rc, int(rusage.ru_maxrss), round(time.monotonic() - t_start, 4), t_stats, perf_rc


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    if start < 0:
        raise RuntimeError(f"No JSON object found in stdout: {text[-400:]!r}")
    return json.loads(text[start:])


def probe_perf_prefix() -> list[str] | None:
    if not shutil.which("perf"):
        return None
    for prefix in ([], ["sudo", "-n"]):
        with tempfile.TemporaryDirectory(prefix="perf-probe-", dir="/tmp") as td:
            data = Path(td) / "probe.data"
            with data.open("wb") as out_f:
                cp = subprocess.run(
                    [
                        *prefix,
                        "perf", "record",
                        "-e", "cpu-clock:u",
                        "-F", "397",
                        "--call-graph", "dwarf,8192",
                        "-o", "-",
                        "--", "python3", "-c", "x=0\nfor i in range(500000):\n x+=i",
                    ],
                    stdout=out_f,
                    stderr=subprocess.PIPE,
                )
            if cp.returncode == 0 and data.exists() and data.stat().st_size > 0:
                return prefix
    return None


def summarize_worker_cpu_stages(wal: dict) -> dict:
    if not wal.get("wal_io_stable"):
        return {}
    start = (wal.get("wal_io_start") or {}).get("worker_cpu")
    end = (wal.get("wal_io_end") or {}).get("worker_cpu")
    if not isinstance(start, dict) or not isinstance(end, dict):
        return {}
    total_cpu = end["cpu_ns"] - start["cpu_ns"]
    if total_cpu <= 0:
        return {}
    out = {"worker_cpu_total_ns": total_cpu}

    retired = end["work"]["retired_tickets"] - start["work"]["retired_tickets"]
    if retired > 0:
        s_ret = start["stages"]["retirement"]
        e_ret = end["stages"]["retirement"]
        ret_ns = e_ret["cpu_ns"] - s_ret["cpu_ns"]
        ret_calls = e_ret["calls"] - s_ret["calls"]
        out.update(
            {
                "worker_cpu_retired_tickets": retired,
                "retire_cpu_ns": ret_ns,
                "retire_cpu_pct": round(100.0 * ret_ns / total_cpu, 3),
                "retire_ns_per_ticket": round(ret_ns / retired, 2),
                "retire_calls_per_ticket": round(ret_calls / retired, 4),
            }
        )

    cqes = end["work"]["cqes"] - start["work"]["cqes"]
    if cqes > 0:
        s_cmp = start["stages"]["completion"]
        e_cmp = end["stages"]["completion"]
        cmp_ns = e_cmp["cpu_ns"] - s_cmp["cpu_ns"]
        out.update(
            {
                "worker_cpu_cqes": cqes,
                "completion_cpu_ns": cmp_ns,
                "completion_cpu_pct": round(100.0 * cmp_ns / total_cpu, 3),
                "completion_ns_per_cqe": round(cmp_ns / cqes, 2),
            }
        )
    return out


def summarize_wal_batching_deltas(wal: dict, ops: int | float | None = None) -> dict:
    if not wal.get("wal_io_stable"):
        return {}
    s = wal.get("wal_io_start")
    e = wal.get("wal_io_end")
    if not isinstance(s, dict) or not isinstance(e, dict):
        return {}

    def delta(key: str):
        sv = s.get(key)
        ev = e.get(key)
        if isinstance(sv, (int, float)) and isinstance(ev, (int, float)) and ev >= sv:
            return int(ev - sv)
        return None

    data_sqes = delta("worker_data_sqes_submitted")
    packed_frames = delta("worker_packed_data_frames")
    solo_frames = delta("worker_solo_deferred_data_frames")
    placed_tickets = delta("worker_placed_tickets")
    fsync_sqes = delta("worker_fsync_sqe_count")

    frames_per_sqe = None
    if data_sqes and data_sqes > 0 and packed_frames is not None and solo_frames is not None:
        frames_per_sqe = round((packed_frames + solo_frames) / data_sqes, 4)

    # worker_packed_tickets omits solo-path tickets, so prefer an un-sampled
    # placed-ticket counter when available and otherwise fall back to ops / fsync
    # (which also avoids assuming solo_frames == solo_tickets on multi-frame batches).
    tickets_per_group = None
    if fsync_sqes and fsync_sqes > 0:
        if placed_tickets is not None:
            tickets_per_group = round(placed_tickets / fsync_sqes, 4)
        elif isinstance(ops, (int, float)) and ops > 0:
            tickets_per_group = round(ops / fsync_sqes, 4)

    return {
        "data_sqes_submitted": data_sqes,
        "frames_per_sqe": frames_per_sqe,
        "fsync_sqe_count": fsync_sqes,
        "tickets_per_group": tickets_per_group,
    }


def extract_mutex_stats(raw: dict) -> dict:
    res = raw.get("record", {}).get("result") or raw.get("result") or raw
    md = (
        res.get("mutex_lock_diagnostics")
        or raw.get("record", {}).get("mutex_lock_diagnostics")
        or raw.get("mutex_lock_diagnostics")
        or {}
    )
    locks = md.get("locks") if isinstance(md, dict) else None
    out = {}
    if isinstance(locks, list):
        for entry in locks:
            if not isinstance(entry, dict):
                continue
            name = entry.get("name")
            if name in ("reservation_owner_retire", "resource_ledger_retire"):
                out[name] = entry
    return out


def summarize_run(entry, raw, disk_delta, peak_rss_kib, wall_s, t_stats):
    params = raw.get("params") or {}
    res = raw.get("record", {}).get("result") or raw.get("result") or raw
    wal = res.get("wal_pipeline") or {}
    lat = raw.get("record", {}).get("latency") or raw.get("latency") or {}
    tps = res.get("ops_per_sec")
    ops = res.get("ops")
    cpu_u = res.get("process_cpu_user_ms")
    cpu_s = res.get("process_cpu_system_ms")
    cpu_us_per_op = res.get("cpu_us_per_op")
    if cpu_us_per_op is None and isinstance(ops, (int, float)) and ops > 0:
        cpu_us_per_op = round(((cpu_u or 0.0) + (cpu_s or 0.0)) * 1000.0 / ops, 3)

    bytes_written = disk_delta["sectors_written"] * 512
    warmup_secs = entry["warmup_secs"]
    bytes_per_op = (
        round(bytes_written / ops, 2)
        if warmup_secs == 0 and isinstance(ops, (int, float)) and ops > 0
        else None
    )
    stage_stats = summarize_worker_cpu_stages(wal) if entry["suite"] == "diag" else {}
    batch_stats = summarize_wal_batching_deltas(wal, ops) if entry["suite"] == "diag" else {}
    cpu_ns_per = wal.get("worker_cpu_ns_per") or {}
    occ_samples = wal.get("v8_inflight_tickets_event_sampled_occupancy_samples")
    occ_sum = wal.get("v8_inflight_tickets_event_sampled_occupancy_sum")
    inflight_tickets_mean = (
        round(occ_sum / occ_samples, 2)
        if isinstance(occ_samples, (int, float)) and occ_samples > 0 and isinstance(occ_sum, (int, float))
        else None
    )
    grp_samples = wal.get("inflight_groups_event_sampled_occupancy_samples")
    grp_sum = wal.get("inflight_groups_event_sampled_occupancy_sum")
    inflight_groups_mean = (
        round(grp_sum / grp_samples, 2)
        if isinstance(grp_samples, (int, float)) and grp_samples > 0 and isinstance(grp_sum, (int, float))
        else None
    )
    wal_worker_pct = t_stats.get("wal_io_worker_cpu_pct")
    cpu_sample_incomplete = t_stats.get("cpu_sample_incomplete")
    worker_cpu_ns_per_op = (
        round((wal_worker_pct / 100.0) * 1e9 / tps, 2)
        if entry["suite"] != "perf"
        and isinstance(wal_worker_pct, (int, float))
        and not cpu_sample_incomplete
        and isinstance(tps, (int, float))
        and tps > 0
        else None
    )
    row = {
        "run_id": entry["run_id"],
        "suite": entry["suite"],
        "cell": entry["cell"],
        "arm": entry["arm"],
        "rep": entry["rep"],
        "source_sha": entry["source_sha"],
        "build": entry["build"],
        "v8_header_flags": params.get("v8_header_flags"),
        "v8_native_prep_permits": params.get("v8_native_prep_permits"),
        "wall_s": wall_s,
        "ops": ops,
        "tps": round(tps, 1) if isinstance(tps, (int, float)) else tps,
        "p50_ms": lat.get("p50_ms"),
        "p99_ms": lat.get("p99_ms"),
        "p999_ms": lat.get("p999_ms"),
        "max_ms": lat.get("max_ms"),
        "cpu_us_per_op": cpu_us_per_op,
        "peak_rss_mib": None if entry["suite"] == "perf" else round(peak_rss_kib / 1024.0, 2),
        "bytes_written": bytes_written,
        "bytes_per_op": bytes_per_op,
        "dev_bw_mib_s": round(bytes_written / (1024 * 1024) / wall_s, 2) if wall_s > 0 else None,
        "dev_avg_qd": round(disk_delta["weighted_io_ms"] / (wall_s * 1000.0), 4) if wall_s > 0 else None,
        "wal_io_worker_cpu_pct": wal_worker_pct,
        "worker_cpu_ns_per_op": worker_cpu_ns_per_op,
        "cpu_sample_incomplete": cpu_sample_incomplete,
        "completion_cpu_pct": stage_stats.get("completion_cpu_pct"),
        "completion_ns_per_cqe": stage_stats.get("completion_ns_per_cqe"),
        "worker_cpu_cqes": stage_stats.get("worker_cpu_cqes"),
        "retire_cpu_pct": stage_stats.get("retire_cpu_pct"),
        "retire_ns_per_ticket": stage_stats.get("retire_ns_per_ticket"),
        "retire_calls_per_ticket": stage_stats.get("retire_calls_per_ticket"),
        "worker_cpu_retired_tickets": stage_stats.get("worker_cpu_retired_tickets"),
        "worker_cpu_ns_per_ticket": (
            round(cpu_ns_per["ticket"], 2)
            if entry["suite"] == "diag" and isinstance(cpu_ns_per.get("ticket"), (int, float))
            else None
        ),
        "data_sqes_submitted": batch_stats.get("data_sqes_submitted"),
        "frames_per_sqe": batch_stats.get("frames_per_sqe"),
        "fsync_sqe_count": batch_stats.get("fsync_sqe_count"),
        "tickets_per_group": batch_stats.get("tickets_per_group"),
        "inflight_tickets_mean": inflight_tickets_mean,
        "inflight_tickets_max": wal.get("v8_inflight_tickets_max"),
        "inflight_groups_mean": inflight_groups_mean,
        "inflight_groups_max": wal.get("inflight_groups_max"),
        "outstanding_write_sqes_max": wal.get("outstanding_write_sqes_max"),
    }
    for k in R1_COUNTER_KEYS:
        row[k] = wal.get(k) if entry["suite"] == "diag" else None
    hist = wal.get("retire_owner_batch_len_hist") if entry["suite"] == "diag" else None
    row["retire_owner_batch_len_hist"] = json.dumps(hist) if isinstance(hist, list) else None
    return row


def build_plan(arm_a_sha: str, arm_b_sha: str) -> list[dict]:
    plan = []
    hl = {"TOYKV_PITR_ARCHIVE_TRANSFER_MODE": "hard_link"}

    def add(suite, cell, arm, rep, w, tt, win, val_size, build_kind, warmup_s, measure_s, seg_b, sst_b, extra_env=None):
        sha = arm_a_sha if arm == "a" else arm_b_sha
        plan.append({
            "index": len(plan) + 1,
            "run_id": f"{suite}_{cell}_{arm}_r{rep}",
            "suite": suite,
            "cell": cell,
            "arm": arm,
            "rep": rep,
            "writers": w,
            "tokio_threads": tt,
            "inflight_window": win,
            "value_size": val_size,
            "warmup_secs": warmup_s,
            "measurement_secs": measure_s,
            "segment_bytes": seg_b,
            "target_sst_size": sst_b,
            "build": f"{arm}_{build_kind}",
            "source_sha": sha,
            "toykv_env": dict(extra_env or {}),
        })

    # Suite 1: 30 release runs (5 cells x 3 interleaved A/B pairs)
    rel_cells = [
        ("c512_1k_t12", 512, 12, 512, 1024, 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE, {}),
        ("c512_256b_t12", 512, 12, 512, 256, 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE, {}),
        ("c1024_w512_1k_t12", 1024, 12, 512, 1024, 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE, {}),
        ("c16_1k", 16, 8, 512, 1024, 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE, {}),
        ("pitr_c512_1k_512m_t8", 512, 8, 512, 1024, 2, 10, PITR_SEGMENT_BYTES, PITR_TARGET_SST_SIZE, hl),
    ]
    for rep in (1, 2, 3):
        order = ("a", "b") if rep % 2 == 1 else ("b", "a")
        for cell, w, tt, win, vs, wu, ms, sb, sst, env in rel_cells:
            for arm in order:
                add("rel", cell, arm, rep, w, tt, win, vs, "release", wu, ms, sb, sst, env)

    # Suite 2: 4 bench diagnostic runs
    for cell, vs in (("c512_1k_t12", 1024), ("c1024_w512_1k_t12", 1024)):
        for arm in ("a", "b"):
            add("diag", cell, arm, 1, 1024 if "c1024" in cell else 512, 12, 512, vs, "bench", 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE, {SAMPLE_ENV: "64"})

    # Suite 3: 4 release perf runs
    for cell, vs in (("c512_1k_t12", 1024), ("c1024_w512_1k_t12", 1024)):
        for arm in ("a", "b"):
            add("perf", cell, arm, 1, 1024 if "c1024" in cell else 512, 12, 512, vs, "release", 0, 2, PURE_WAL_SEGMENT_BYTES, PURE_WAL_TARGET_SST_SIZE, {})

    return plan


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--arm-a-sha", required=True)
    parser.add_argument("--arm-b-sha", required=True)
    args = parser.parse_args()
    arm_a_sha = args.arm_a_sha.strip()
    arm_b_sha = args.arm_b_sha.strip()

    if RESULTS_DIR.exists() and any(RESULTS_DIR.iterdir()):
        raise RuntimeError(f"Refusing to reuse non-empty results directory: {RESULTS_DIR}")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    DB_ROOT.mkdir(parents=True, exist_ok=True)

    plan, builds, rows = [], {}, []
    runs_started = 0
    failed = False
    error_msg = None

    try:
        mount_src, dev = detect_single_nvme()
        effective_cpus = pin_cpus()
        perf_prefix = probe_perf_prefix()
        if perf_prefix is None:
            raise RuntimeError("perf record probe failed for both unprivileged and sudo -n")
        print(f"Perf probe OK using prefix={perf_prefix}", flush=True)

        host_meta = collect_host_metadata(mount_src, dev, arm_a_sha, arm_b_sha)
        host_meta["perf_prefix"] = perf_prefix
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

        plan = build_plan(arm_a_sha, arm_b_sha)
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

        cargo_env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
        cargo_env["CARGO_PROFILE_RELEASE_DEBUG"] = "1"
        cargo_env["CARGO_PROFILE_RELEASE_STRIP"] = "none"
        cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"

        build_specs = [
            ("a_release", arm_a_sha, "release", ["--no-default-features"]),
            ("b_release", arm_b_sha, "release", ["--no-default-features"]),
            ("a_bench", arm_a_sha, "bench", ["--features", "bench"]),
            ("b_bench", arm_b_sha, "bench", ["--features", "bench"]),
        ]
        for key, sha, label, feat_args in build_specs:
            repo_dir = WORK_DIR / f"repo-{key.split('_')[0]}"
            target_dir = WORK_DIR / f"target-{key}"
            bpath, bsha, bsecs = prepare_checkout_and_build(repo_dir, sha, key, feat_args, target_dir, cargo_env)
            builds[key] = {
                "sha": sha,
                "path": str(bpath),
                "sha256": bsha,
                "build_secs": bsecs,
                "feature_args": feat_args,
            }
        (RESULTS_DIR / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")

        base_env = {k: v for k, v in cargo_env.items() if not k.startswith("TOYKV_")}
        for entry in plan:
            run_id = entry["run_id"]
            run_dir = RESULTS_DIR / "runs" / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            db_dir = DB_ROOT / run_id
            if db_dir.exists():
                shutil.rmtree(db_dir)
            db_dir.mkdir(parents=True, exist_ok=True)

            binfo = builds[entry["build"]]
            cmd = [
                binfo["path"],
                "--path", str(db_dir),
                "--threads", str(entry["writers"]),
                "--value-size", str(entry["value_size"]),
                "--pitr",
                "--pitr-format", "v8",
                "--wal",
                "--wal-io-mode", "parallel",
                "--compaction", "none",
                "--memtable-limit", "8",
                "--pitr-max-segment-bytes", str(entry["segment_bytes"]),
                "--target-sst-size", str(entry["target_sst_size"]),
                "--latency-sample-every", "10",
                "--output", "json",
                "--bench", "wal_async_point",
                "--tokio-threads", str(entry["tokio_threads"]),
                "--timed-steady",
                "--warmup-secs", str(entry["warmup_secs"]),
                "--measurement-secs", str(entry["measurement_secs"]),
            ]
            if entry["suite"] == "diag":
                cmd.extend(["--profile", "--mutex-lock-sample-every", "64"])

            perf_root = None
            perf_attach = None
            is_perf = entry["suite"] == "perf"
            if is_perf:
                perf_root = Path(tempfile.mkdtemp(prefix="p1ab-perf-", dir="/tmp"))
                perf_attach = (perf_prefix, perf_root / "perf.data", run_dir / "perf.log", 0.25, 1.4)

            s_start, s_end = (0.25, 1.85) if entry["measurement_secs"] <= 2 else (3.0, 10.5)
            os.sync()
            verify_device_idle(dev)
            ds_before = read_diskstats(dev)
            runs_started += 1
            print(f"[{entry['index']}/{len(plan)}] Starting {run_id} (env={entry['toykv_env']})...", flush=True)
            rc, peak_rss_kib, wall_s, t_stats, perf_rc = run_cmd_with_rusage(
                cmd,
                env={**base_env, **entry["toykv_env"]},
                stdout_path=run_dir / "stdout.json",
                stderr_path=run_dir / "stderr.log",
                sample_start_s=s_start,
                sample_end_s=s_end,
                perf_attach=perf_attach,
            )
            ds_after = read_diskstats(dev)
            disk_delta = diff_diskstats(ds_before, ds_after)

            perf_self_bytes = 0
            perf_children_bytes = 0
            perf_report_rcs: dict[str, int] = {}
            perf_ok = True
            perf_data_preserved_path = None
            if is_perf and perf_root is not None:
                perf_ok = False
                pdata = perf_root / "perf.data"
                pdata_has_bytes = pdata.exists() and pdata.stat().st_size > 0
                if perf_rc == 0 and pdata_has_bytes:
                    for fname, extra_args in (
                        ("perf-process-self.txt", ["--no-children"]),
                        ("perf-process-children.txt", ["--children", "--percent-limit", "0.5"]),
                    ):
                        out_rep = run_dir / fname
                        with out_rep.open("w") as rep_f, (run_dir / "perf-report.stderr").open("a") as rep_err_f:
                            rr = subprocess.run(
                                ["perf", "report", "--stdio", *extra_args, "--demangle", "-i", str(pdata)],
                                stdout=rep_f, stderr=rep_err_f, check=False,
                            )
                        final_rc = rr.returncode
                        if final_rc != 0 or out_rep.stat().st_size == 0:
                            with out_rep.open("w") as rep_f, (run_dir / "perf-report.stderr").open("a") as rep_err_f:
                                rr2 = subprocess.run(
                                    [*perf_prefix, "perf", "report", "-f", "--stdio", *extra_args, "--demangle", "-i", str(pdata)],
                                    stdout=rep_f, stderr=rep_err_f, check=False,
                                )
                            final_rc = rr2.returncode
                        perf_report_rcs[fname] = final_rc
                    self_path = run_dir / "perf-process-self.txt"
                    children_path = run_dir / "perf-process-children.txt"
                    perf_self_bytes = self_path.stat().st_size if self_path.exists() else 0
                    perf_children_bytes = children_path.stat().st_size if children_path.exists() else 0
                    perf_ok = (
                        perf_report_rcs.get("perf-process-self.txt") == 0
                        and perf_report_rcs.get("perf-process-children.txt") == 0
                        and perf_self_bytes > 0
                        and perf_children_bytes > 0
                    )
                if perf_ok:
                    shutil.rmtree(perf_root, ignore_errors=True)
                elif pdata_has_bytes:
                    preserved = run_dir / "perf.data"
                    shutil.move(str(pdata), str(preserved))
                    perf_data_preserved_path = str(preserved)
                    shutil.rmtree(perf_root, ignore_errors=True)
                else:
                    shutil.rmtree(perf_root, ignore_errors=True)

            meta = {
                "run_id": run_id,
                "suite": entry["suite"],
                "cell": entry["cell"],
                "arm": entry["arm"],
                "rep": entry["rep"],
                "cmd": cmd,
                "build": entry["build"],
                "binary_sha256": binfo["sha256"],
                "source_sha": binfo["sha"],
                "rc": rc,
                "perf_rc": perf_rc,
                "perf_ok": perf_ok,
                "perf_report_rcs": perf_report_rcs,
                "wall_s": wall_s,
                "peak_rss_kib": peak_rss_kib,
                "effective_cpus": effective_cpus,
                "diskstats_before": ds_before,
                "diskstats_after": ds_after,
                "diskstats_delta": disk_delta,
                "thread_stats": t_stats,
                "toykv_env": entry["toykv_env"],
                "perf_self_bytes": perf_self_bytes,
                "perf_children_bytes": perf_children_bytes,
                "perf_data_preserved_path": perf_data_preserved_path,
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")
            if rc != 0 or (is_perf and not perf_ok):
                stderr_tail = (run_dir / "stderr.log").read_text()[-1500:]
                failed = True
                reason = (
                    f"rc={rc}: {stderr_tail}"
                    if rc != 0
                    else (
                        f"perf failed (perf_rc={perf_rc}, report_rcs={perf_report_rcs}, "
                        f"self_b={perf_self_bytes}, children_b={perf_children_bytes}, "
                        f"preserved={perf_data_preserved_path})"
                    )
                )
                error_msg = f"Run {run_id} {reason}" if error_msg is None else f"{error_msg} | {run_id} {reason}"
                print(f"  -> {run_id}: FAILED ({reason[:200]})", flush=True)
                shutil.rmtree(db_dir, ignore_errors=True)
                continue
            raw = extract_json_stdout((run_dir / "stdout.json").read_text())
            (run_dir / "result.json").write_text(json.dumps(raw, indent=2) + "\n")
            if entry["suite"] == "diag":
                mstats = extract_mutex_stats(raw)
                (run_dir / "mutex-retire.json").write_text(json.dumps(mstats, indent=2) + "\n")
            row = summarize_run(entry, raw, disk_delta, peak_rss_kib, wall_s, t_stats)
            rows.append(row)
            print(
                f"  -> {run_id}: tps={row['tps']} w_ns_op={row['worker_cpu_ns_per_op']} "
                f"cmp_ns_cqe={row['completion_ns_per_cqe']} f_sqe={row['frames_per_sqe']} "
                f"t_grp={row['tickets_per_group']} fsync={row['fsync_sqe_count']} perf_b={perf_self_bytes}",
                flush=True,
            )
            shutil.rmtree(db_dir, ignore_errors=True)
    except Exception as exc:
        failed = True
        error_msg = str(exc)
        print(f"ERROR: {error_msg}", flush=True)

    if rows:
        with (RESULTS_DIR / "runs.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)

    (RESULTS_DIR / "summary.json").write_text(
        json.dumps(
            {
                "complete": (not failed and len(rows) == len(plan)),
                "planned_runs": len(plan),
                "completed_runs": len(rows),
                "arm_a_sha": arm_a_sha,
                "arm_b_sha": arm_b_sha,
                "builds": builds,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        )
        + "\n"
    )
    (RESULTS_DIR / "remote-exit.json").write_text(
        json.dumps(
            {
                "failed": failed,
                "runs_started": runs_started,
                "planned_runs": len(plan),
                "completed_runs": len(rows),
                "error": error_msg,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        )
        + "\n"
    )
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
