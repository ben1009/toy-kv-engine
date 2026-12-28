#!/usr/bin/env python3
"""16-run paired Z3 A/B for PR #920 (S3 parallel staging + deferred seal drop)."""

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
import time
from datetime import datetime, timezone
from pathlib import Path

MOUNT_POINT = Path("/mnt/test-ssd")
WORK_DIR = MOUNT_POINT / "work"
RESULTS_DIR = MOUNT_POINT / "results" / "rot920-ab"
BIN_DIR = WORK_DIR / "bins"
DB_ROOT = WORK_DIR / "dbs"

PURE_WAL_TARGET_SST_SIZE = 2 * 1024 * 1024 * 1024  # 2 GiB
CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
TOKIO_PREFIXES = ("tokio-rt-worker", "tokio-runtime-w")
EXPECTED_CPUS = frozenset(range(16))

PATCH_FILES = {
    "a": ("rot_a.patch", "67b177e4d3c5bf9163d0f10e4143a58ec202f5b616a9667439fb3fb1851e6cb1"),
    "b": ("rot_b.patch", "1ee0983b1f4f87486b3286d01e349d894d9177e6c0c77dd52d6740c87b149302"),
}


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
        "patch_a_sha256": PATCH_FILES["a"][1],
        "patch_b_sha256": PATCH_FILES["b"][1],
    }


def prepare_checkout_and_build(
    repo_dir: Path,
    sha: str,
    label: str,
    arm: str,
    feature_args: list[str],
    target_dir: Path,
    cargo_env: dict[str, str],
):
    patch_name, expected_patch_sha = PATCH_FILES[arm]
    patch_path = Path(__file__).resolve().parent / patch_name
    if sha256_file(patch_path) != expected_patch_sha:
        raise RuntimeError(f"Patch file {patch_name} SHA-256 mismatch")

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
    run_cmd(["git", "apply", str(patch_path)], cwd=repo_dir)
    try:
        diff = subprocess.check_output(
            ["git", "diff", "--no-ext-diff", "--no-textconv", "--full-index", "--binary"],
            cwd=repo_dir,
        )
        got_sha = hashlib.sha256(diff).hexdigest()
        if got_sha != expected_patch_sha:
            raise RuntimeError(f"Applied patch mismatch for {arm}: got {got_sha}, expected {expected_patch_sha}")
        print(f"Building {bin_path.name} ({' '.join(feature_args)})...", flush=True)
        run_cmd(
            ["cargo", "build", "--locked", "--release", *feature_args, "--bin", "write-perf"],
            cwd=repo_dir,
            env={**cargo_env, "CARGO_TARGET_DIR": str(target_dir)},
        )
        shutil.copy2(target_dir / "release" / "write-perf", bin_path)
    finally:
        run_cmd(["git", "apply", "-R", str(patch_path)], cwd=repo_dir, check=False)
    build_s = round(time.time() - t0, 2)
    digest = sha256_file(bin_path)
    print(f"Built {bin_path.name} in {build_s}s (sha256={digest[:12]})", flush=True)
    return bin_path, digest, build_s, expected_patch_sha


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


def run_cmd_with_rusage(cmd, *, env, stdout_path: Path, stderr_path: Path, sample_start_s: float, sample_end_s: float):
    t_start = time.monotonic()
    with stdout_path.open("w") as out_f, stderr_path.open("w") as err_f:
        proc = subprocess.Popen(cmd, env=env, stdout=out_f, stderr=err_f, preexec_fn=pin_cpus)
        s0 = s1 = None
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
        t_stats = (
            compute_thread_stats(s0, s1)
            if (s0 is not None and s1 is not None)
            else {"sample_ok": False, "cpu_sample_incomplete": True}
        )
        _, status, rusage = os.wait4(proc.pid, 0)
        rc = os.waitstatus_to_exitcode(status)
    return rc, int(rusage.ru_maxrss), round(time.monotonic() - t_start, 4), t_stats


def extract_json_stdout(text: str) -> dict:
    start = text.find("{")
    if start < 0:
        raise RuntimeError(f"No JSON object found in stdout: {text[-400:]!r}")
    return json.loads(text[start:])


def parse_stderr_summary(stderr_path: Path) -> dict:
    text = stderr_path.read_text()
    tail_n = tail_slow = 0
    tail_p9999_ns = 0
    inc_lines = []
    gates = []
    cur: dict[str, int] = {}
    for line in text.splitlines():
        if line.startswith("TAIL "):
            parts = line.split()
            tail_n, tail_slow, tail_p9999_ns = int(parts[1]), int(parts[2]), int(parts[3])
        elif line.startswith("INC "):
            d = {}
            for tok in line.split()[1:]:
                k, v = tok.split("=", 1)
                d[k] = v
            inc_lines.append(d)
        elif line.startswith("ROT "):
            _, ts_s, label = line.split()
            ts = int(ts_s)
            if label == "closed":
                if cur:
                    gates.append(cur)
                cur = {"closed": ts}
            elif label == "open" and cur:
                cur["open"] = ts
                gates.append(cur)
                cur = {}
            elif cur:
                cur[label] = ts
    if cur:
        gates.append(cur)
    rot_gates = [g for g in gates if "prepare" in g]
    return {
        "tail_n": tail_n,
        "tail_slow": tail_slow,
        "tail_p9999_ms": round(tail_p9999_ns / 1e6, 3),
        "rotations": len(rot_gates),
        "closed_to_open_mean_ms": (
            round(sum((g["open"] - g["closed"]) for g in rot_gates if "open" in g) / max(1, sum(1 for g in rot_gates if "open" in g)) / 1e6, 3)
            if any("open" in g for g in rot_gates)
            else None
        ),
        "inc_hits": sum(1 for x in inc_lines if x.get("inc") == "1"),
        "inc_fallbacks": sum(1 for x in inc_lines if x.get("inc") != "1"),
        "quota_pauses_sum": sum(int(x.get("quota_pauses", "0")) for x in inc_lines),
        "tail_bytes_mean": (
            round(sum(int(x.get("tail_bytes", "0")) for x in inc_lines) / len(inc_lines), 1)
            if inc_lines
            else None
        ),
        "est_mem_max": max((int(x.get("est_mem", "0")) for x in inc_lines), default=0),
        "seal_bytes_mean": (
            round(sum(int(x.get("seal_bytes", "0")) for x in inc_lines) / len(inc_lines), 1)
            if inc_lines
            else None
        ),
    }


def summarize_run(entry, raw, disk_delta, peak_rss_kib, wall_s, t_stats, err_summary):
    params = raw.get("params") or {}
    res = raw.get("record", {}).get("result") or raw.get("result") or raw
    lat = raw.get("record", {}).get("latency") or raw.get("latency") or {}
    tps = res.get("ops_per_sec")
    ops = res.get("ops")
    cpu_u = res.get("process_cpu_user_ms")
    cpu_s = res.get("process_cpu_system_ms")
    cpu_us_per_op = res.get("cpu_us_per_op")
    if cpu_us_per_op is None and isinstance(ops, (int, float)) and ops > 0:
        cpu_us_per_op = round(((cpu_u or 0.0) + (cpu_s or 0.0)) * 1000.0 / ops, 3)
    bytes_written = disk_delta["sectors_written"] * 512
    row = {
        "run_id": entry["run_id"],
        "cell": entry["cell"],
        "arm": entry["arm"],
        "rep": entry["rep"],
        "source_sha": entry["source_sha"],
        "build": entry["build"],
        "v8_header_flags": params.get("v8_header_flags"),
        "wall_s": wall_s,
        "ops": ops,
        "tps": round(tps, 1) if isinstance(tps, (int, float)) else tps,
        "p50_ms": lat.get("p50_ms"),
        "p99_ms": lat.get("p99_ms"),
        "p999_ms": lat.get("p999_ms"),
        "p9999_ms": err_summary["tail_p9999_ms"],
        "max_ms": lat.get("max_ms"),
        "slow_gt50ms": err_summary["tail_slow"],
        "tail_n": err_summary["tail_n"],
        "cpu_us_per_op": cpu_us_per_op,
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "bytes_written": bytes_written,
        "dev_bw_mib_s": round(bytes_written / (1024 * 1024) / wall_s, 2) if wall_s > 0 else None,
        "dev_avg_qd": round(disk_delta["weighted_io_ms"] / (wall_s * 1000.0), 4) if wall_s > 0 else None,
        "cpu_sample_incomplete": t_stats.get("cpu_sample_incomplete"),
        "rotations": err_summary["rotations"],
        "closed_to_open_mean_ms": err_summary["closed_to_open_mean_ms"],
        "inc_hits": err_summary["inc_hits"],
        "inc_fallbacks": err_summary["inc_fallbacks"],
        "quota_pauses_sum": err_summary["quota_pauses_sum"],
        "tail_bytes_mean": err_summary["tail_bytes_mean"],
        "est_mem_max": err_summary["est_mem_max"],
        "seal_bytes_mean": err_summary["seal_bytes_mean"],
    }
    return row


def build_plan(arm_a_sha: str, arm_b_sha: str) -> list[dict]:
    plan = []
    hl = {"TOYKV_PITR_ARCHIVE_TRANSFER_MODE": "hard_link"}

    def add(cell, arm, rep, seg_b):
        sha = arm_a_sha if arm == "a" else arm_b_sha
        plan.append({
            "index": len(plan) + 1,
            "run_id": f"rel_{cell}_{arm}_r{rep}",
            "cell": cell,
            "arm": arm,
            "rep": rep,
            "writers": 1024,
            "tokio_threads": 12,
            "inflight_window": 512,
            "value_size": 1024,
            "warmup_secs": 0,
            "measurement_secs": 6,
            "segment_bytes": seg_b,
            "target_sst_size": PURE_WAL_TARGET_SST_SIZE,
            "build": f"{arm}_release",
            "source_sha": sha,
            "toykv_env": dict(hl),
        })

    for rep, order in enumerate(("ab", "ba", "ab", "ba"), 1):
        for arm in order:
            add("seg1g", arm, rep, 1024 << 20)
        for arm in order:
            add("seg512m", arm, rep, 512 << 20)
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

        host_meta = collect_host_metadata(mount_src, dev, arm_a_sha, arm_b_sha)
        (RESULTS_DIR / "host-metadata.json").write_text(json.dumps(host_meta, indent=2) + "\n")

        plan = build_plan(arm_a_sha, arm_b_sha)
        (RESULTS_DIR / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")

        cargo_env = {k: v for k, v in os.environ.items() if not k.startswith("TOYKV_")}
        cargo_env["CARGO_PROFILE_RELEASE_DEBUG"] = "1"
        cargo_env["CARGO_PROFILE_RELEASE_STRIP"] = "none"
        cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"

        build_specs = [
            ("a_release", arm_a_sha, "a", ["--no-default-features"]),
            ("b_release", arm_b_sha, "b", ["--no-default-features"]),
        ]
        for key, sha, arm, feat_args in build_specs:
            repo_dir = WORK_DIR / f"repo-{arm}"
            target_dir = WORK_DIR / f"target-{key}"
            bpath, bsha, bsecs, psha = prepare_checkout_and_build(
                repo_dir, sha, key, arm, feat_args, target_dir, cargo_env
            )
            builds[key] = {
                "sha": sha,
                "path": str(bpath),
                "sha256": bsha,
                "build_secs": bsecs,
                "feature_args": feat_args,
                "source_patch_sha256": psha,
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
                "--no-cleanup",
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
                "--latency-sample-every", "1",
                "--output", "json",
                "--bench", "wal_async_point",
                "--tokio-threads", str(entry["tokio_threads"]),
                "--timed-steady",
                "--warmup-secs", str(entry["warmup_secs"]),
                "--measurement-secs", str(entry["measurement_secs"]),
            ]

            os.sync()
            verify_device_idle(dev)
            ds_before = read_diskstats(dev)
            runs_started += 1
            print(f"[{entry['index']}/{len(plan)}] Starting {run_id}...", flush=True)
            rc, peak_rss_kib, wall_s, t_stats = run_cmd_with_rusage(
                cmd,
                env={**base_env, **entry["toykv_env"]},
                stdout_path=run_dir / "stdout.json",
                stderr_path=run_dir / "stderr.log",
                sample_start_s=0.25,
                sample_end_s=5.75,
            )
            ds_after = read_diskstats(dev)
            disk_delta = diff_diskstats(ds_before, ds_after)
            err_summary = parse_stderr_summary(run_dir / "stderr.log")

            meta = {
                "run_id": run_id,
                "cell": entry["cell"],
                "arm": entry["arm"],
                "rep": entry["rep"],
                "cmd": cmd,
                "build": entry["build"],
                "binary_sha256": binfo["sha256"],
                "source_sha": binfo["sha"],
                "source_patch_sha256": binfo["source_patch_sha256"],
                "rc": rc,
                "wall_s": wall_s,
                "peak_rss_kib": peak_rss_kib,
                "effective_cpus": effective_cpus,
                "diskstats_before": ds_before,
                "diskstats_after": ds_after,
                "diskstats_delta": disk_delta,
                "thread_stats": t_stats,
                "toykv_env": entry["toykv_env"],
                "stderr_summary": err_summary,
            }
            meta["pitr_files"] = {
                str(f.relative_to(db_dir)): f.stat().st_size
                for f in db_dir.rglob("pitr-*.wal")
                if f.is_file()
            }
            (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2) + "\n")
            if rc != 0:
                stderr_tail = (run_dir / "stderr.log").read_text()[-1500:]
                failed = True
                reason = f"rc={rc}: {stderr_tail}"
                error_msg = f"Run {run_id} {reason}" if error_msg is None else f"{error_msg} | {run_id} {reason}"
                print(f"  -> {run_id}: FAILED ({reason[:200]})", flush=True)
                shutil.rmtree(db_dir, ignore_errors=True)
                continue
            raw = extract_json_stdout((run_dir / "stdout.json").read_text())
            (run_dir / "result.json").write_text(json.dumps(raw, indent=2) + "\n")
            row = summarize_run(entry, raw, disk_delta, peak_rss_kib, wall_s, t_stats, err_summary)
            rows.append(row)
            print(
                f"  -> {run_id}: tps={row['tps']} p999={row['p999_ms']} p9999={row['p9999_ms']} "
                f"rot={row['rotations']} c2o={row['closed_to_open_mean_ms']}ms "
                f"inc={row['inc_hits']}/{row['inc_fallbacks']} qp={row['quota_pauses_sum']} "
                f"rss={row['peak_rss_mib']}MiB",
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
