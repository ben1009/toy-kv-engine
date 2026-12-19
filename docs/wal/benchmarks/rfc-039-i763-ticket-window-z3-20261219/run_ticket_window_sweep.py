#!/usr/bin/env python3
import csv
import hashlib
import json
import os
import re
import shutil
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

WORK_ROOT = Path("/mnt/test-ssd/work")
BUILD_ROOT = Path("/mnt/test-ssd/build")
STAGE_ROOT = Path("/home/tester/stage")
FINAL_RESULTS = STAGE_ROOT / "results"
RUNS_DIR = FINAL_RESULTS / "runs"
DIAG_DIR = FINAL_RESULTS / "diag"
SCRIPTS_DIR = FINAL_RESULTS / "scripts"
BIN_DIR = STAGE_ROOT / "bin"
ARCHIVE_PATH = Path("/home/tester/rfc039-i763-ticket-window-z3-results.tar.gz")
DB_DIR = WORK_ROOT / "db"

COMMIT_SHA = "e75148f852cda214fe89557054184594b33bf58b"

V8_BASE_ENV = {
    "TOYKV_WAL_V8_DURABILITY_MODE": "native_async",
    "TOYKV_WAL_V8_BATCH_ADMISSION_MAX": "1",
    "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "16",
    "TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER": "0",
    "TOYKV_WAL_V8_EXTENT_LOOKAHEAD": "1",
    "TOYKV_WAL_V8_EXTENT_WINDOW_KIB": "1024",
}

CELLS = [
    {"name": "c128_w128", "threads": 128, "window": 128},
    {"name": "c128_w256", "threads": 128, "window": 256},
    {"name": "c256_w128", "threads": 256, "window": 128},
    {"name": "c256_w256", "threads": 256, "window": 256},
    {"name": "c512_w256", "threads": 512, "window": 256},
    {"name": "c512_w512", "threads": 512, "window": 512},
]

NUM_OPS = 100000
SAMPLE_EVERY = 10
REPS = 3


def run_cmd(cmd, cwd=None, env=None, capture=False, timeout=None, check=True):
    return subprocess.run(cmd, cwd=cwd, env=env, check=check, text=True, capture_output=capture, timeout=timeout)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def detect_ssd_devices() -> tuple[str, list[str]]:
    mount_src = run_cmd(["findmnt", "-n", "-o", "SOURCE", "/mnt/test-ssd"], capture=True).stdout.strip()
    base = Path(mount_src).name
    devs = set()
    if base.startswith("md"):
        mdstat = Path("/proc/mdstat").read_text(encoding="utf-8")
        for line in mdstat.splitlines():
            if line.startswith(f"{base} "):
                for tok in line.split():
                    m = re.match(r"^(nvme\d+n\d+)", tok)
                    if m:
                        devs.add(m.group(1))
    elif re.match(r"^nvme\d+n\d+$", base):
        devs.add(base)
    assert len(devs) >= 1, f"Expected NVMe SSD device(s), found {sorted(devs)} (mount={mount_src})"
    return mount_src, sorted(devs)


def verify_no_ext4lazyinit(timeout_s: int = 120):
    deadline = time.monotonic() + timeout_s
    while True:
        p = run_cmd(["pgrep", "-a", "ext4lazyinit"], capture=True, check=False)
        if p.returncode != 0 and not p.stdout.strip():
            return
        if time.monotonic() >= deadline:
            raise AssertionError(f"ext4lazyinit still running after {timeout_s}s: {p.stdout.strip()}")
        time.sleep(1.0)


def read_nvme_diskstats(devs: set[str]) -> dict[str, int]:
    totals = {
        "writes_completed": 0,
        "sectors_written": 0,
        "write_ticks_ms": 0,
        "io_ticks_ms": 0,
        "time_in_queue_ms": 0,
    }
    with open("/proc/diskstats", "r", encoding="utf-8") as fh:
        for line in fh:
            parts = line.split()
            if len(parts) < 14 or parts[2] not in devs:
                continue
            totals["writes_completed"] += int(parts[7])
            totals["sectors_written"] += int(parts[9])
            totals["write_ticks_ms"] += int(parts[10])
            totals["io_ticks_ms"] += int(parts[12])
            totals["time_in_queue_ms"] += int(parts[13])
    return totals


def diff_diskstats(before: dict[str, int], after: dict[str, int]) -> dict[str, float]:
    return {
        "nvme_writes_completed": after["writes_completed"] - before["writes_completed"],
        "nvme_write_mib": (after["sectors_written"] - before["sectors_written"]) * 512.0 / (1024.0 * 1024.0),
        "nvme_write_ticks_ms": after["write_ticks_ms"] - before["write_ticks_ms"],
        "nvme_io_ticks_ms": after["io_ticks_ms"] - before["io_ticks_ms"],
        "nvme_time_in_queue_ms": after["time_in_queue_ms"] - before["time_in_queue_ms"],
    }


def clean_db_paths():
    for p in (DB_DIR, DB_DIR.with_suffix(".pitr-repository")):
        if p.exists():
            shutil.rmtree(p)


def inspect_on_disk_files() -> dict:
    cats = {"wal": 0, "sst": 0, "manifest": 0, "pitr": 0, "other": 0}
    counts = {"wal": 0, "sst": 0, "manifest": 0, "pitr": 0, "other": 0}
    for root_dir, tag in ((DB_DIR, "db"), (DB_DIR.with_suffix(".pitr-repository"), "pitr_repo")):
        if not root_dir.exists():
            continue
        for f in sorted(root_dir.rglob("*")):
            if not f.is_file():
                continue
            sz = f.stat().st_size
            rel = f"{tag}/{f.relative_to(root_dir)}"
            name = f.name.lower()
            if tag == "pitr_repo" or "pitr" in rel.lower():
                cat = "pitr"
            elif name.endswith(".sst"):
                cat = "sst"
            elif "manifest" in name:
                cat = "manifest"
            elif name.endswith(".wal") or ".wal" in name or "wal" in name:
                cat = "wal"
            else:
                cat = "other"
            cats[cat] += sz
            counts[cat] += 1
    return {"bytes_by_category": cats, "counts_by_category": counts, "total_bytes": sum(cats.values())}


def invalidate_previous_status():
    for p in (FINAL_RESULTS / "summary.json", FINAL_RESULTS / "remote-exit.json"):
        if p.exists():
            p.unlink()


def setup_and_build() -> dict:
    prod_bin = BIN_DIR / "write-perf-prod"
    diag_bin = BIN_DIR / "write-perf-diag"
    meta_path = FINAL_RESULTS / "host-metadata.json"
    if prod_bin.exists() and diag_bin.exists() and meta_path.exists():
        existing_meta = json.loads(meta_path.read_text(encoding="utf-8"))
        if (
            existing_meta.get("commit_sha") == COMMIT_SHA
            and existing_meta.get("prod_bin_sha256") == sha256_file(prod_bin)
            and existing_meta.get("diag_bin_sha256") == sha256_file(diag_bin)
        ):
            print(f"[build] Reusing verified binaries for {COMMIT_SHA[:8]}.", flush=True)
            invalidate_previous_status()
            SCRIPTS_DIR.mkdir(parents=True, exist_ok=True)
            shutil.copy2("/home/tester/run_ticket_window_sweep.py", SCRIPTS_DIR / "run_ticket_window_sweep.py")
            return existing_meta

    BUILD_ROOT.mkdir(parents=True, exist_ok=True)
    STAGE_ROOT.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    FINAL_RESULTS.mkdir(parents=True, exist_ok=True)
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    DIAG_DIR.mkdir(parents=True, exist_ok=True)
    SCRIPTS_DIR.mkdir(parents=True, exist_ok=True)
    invalidate_previous_status()

    run_cmd(["sudo", "apt-get", "update", "-qq"])
    run_cmd(["sudo", "apt-get", "install", "-y", "-qq", "pkg-config", "mdadm"])

    cargo_env = os.environ.copy()
    cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"
    run_cmd(["rustup", "toolchain", "install", "nightly-2026-12-01", "--profile", "minimal"], env=cargo_env)

    repo_dir = BUILD_ROOT / "repo"
    if not repo_dir.exists():
        run_cmd(["git", "clone", "https://github.com/ben1009/toy-kv-engine.git", str(repo_dir)])
    run_cmd(["git", "fetch", "origin", COMMIT_SHA], cwd=repo_dir)
    run_cmd(["git", "checkout", "--force", COMMIT_SHA], cwd=repo_dir)

    print(f"[build] Building write-perf-prod ({COMMIT_SHA[:8]})...", flush=True)
    run_cmd(
        ["cargo", "+nightly-2026-12-01", "build", "--release", "--no-default-features", "--package", "kv-engine", "--bin", "write-perf"],
        cwd=repo_dir,
        env=cargo_env,
    )
    shutil.copy2(repo_dir / "target/release/write-perf", prod_bin)

    print(f"[build] Building write-perf-diag ({COMMIT_SHA[:8]})...", flush=True)
    run_cmd(
        ["cargo", "+nightly-2026-12-01", "build", "--release", "--features", "bench", "--package", "kv-engine", "--bin", "write-perf"],
        cwd=repo_dir,
        env=cargo_env,
    )
    shutil.copy2(repo_dir / "target/release/write-perf", diag_bin)

    mount_src, devs = detect_ssd_devices()
    shutil.copy2("/home/tester/run_ticket_window_sweep.py", SCRIPTS_DIR / "run_ticket_window_sweep.py")

    meta = {
        "commit_sha": COMMIT_SHA,
        "prod_bin_sha256": sha256_file(prod_bin),
        "diag_bin_sha256": sha256_file(diag_bin),
        "initial_mount_source": mount_src,
        "nvme_member_devices": devs,
        "v8_base_env": V8_BASE_ENV,
        "uname": run_cmd(["uname", "-a"], capture=True).stdout.strip(),
        "lscpu": run_cmd(["lscpu"], capture=True).stdout,
        "rustc": run_cmd(["rustup", "run", "nightly-2026-12-01", "rustc", "--version"], env=cargo_env, capture=True).stdout.strip(),
    }
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    shutil.rmtree(BUILD_ROOT)
    return meta


def switch_to_1ssd(mount_src: str, devs: list[str]) -> set[str]:
    dev0 = devs[0]
    dev0_path = f"/dev/{dev0}"
    print(f"[storage] Formatting 1ssd ({dev0_path}) with lazy_itable_init=0,lazy_journal_init=0...", flush=True)
    run_cmd(["sudo", "umount", "/mnt/test-ssd"])
    if mount_src.startswith("/dev/md"):
        run_cmd(["sudo", "mdadm", "--stop", mount_src])
        for d in devs:
            run_cmd(["sudo", "mdadm", "--zero-superblock", "--force", f"/dev/{d}"], check=False)
    run_cmd(["sudo", "wipefs", "-af", dev0_path])
    run_cmd(
        ["sudo", "mkfs.ext4", "-F", "-q", "-E", "lazy_itable_init=0,lazy_journal_init=0", dev0_path],
        timeout=600,
    )
    run_cmd(["sudo", "mount", dev0_path, "/mnt/test-ssd"])
    run_cmd(["sudo", "chown", "tester:tester", "/mnt/test-ssd"])
    verify_no_ext4lazyinit()
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    print(f"[storage] 1ssd ready ({dev0}), ext4lazyinit absent.", flush=True)
    return {dev0}


def build_cmd_and_env(cell: dict, bin_path: Path) -> tuple[list[str], dict[str, str]]:
    env = os.environ.copy()
    for k in (
        "TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS",
        "TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS",
        "TOYKV_BENCH_V8_EXTENT_PREP",
        "TOYKV_BENCH_V8_EXTENT_PREP_BYTES",
        "TOYKV_WAL_V8_EXTENT_LOOKAHEAD",
        "TOYKV_WAL_V8_EXTENT_FALLOCATE_ONLY",
        "TOYKV_WAL_V8_NATIVE_PREP_PERMITS",
        "TOYKV_BENCH_V8_NATIVE_PREP_PERMITS",
        "TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT",
        "TOYKV_WAL_V8_PROFILE",
        "TOYKV_BENCH_V8_POINT_DIRECT_FRAME",
        "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS",
    ):
        env.pop(k, None)
    env.update(V8_BASE_ENV)
    env["TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS"] = str(cell["window"])

    cmd = [
        "taskset", "-c", "0-15", str(bin_path),
        "--path", str(DB_DIR), "--bench", "wal_async_point",
        "--threads", str(cell["threads"]),
        "--tokio-threads", "8", "--pitr-format", "v8", "--wal", "--pitr",
        "--wal-io-mode", "parallel", "--compaction", "none",
        "--target-sst-size", "536870912", "--memtable-limit", "4",
        "--value-size", "1024", "--num", str(NUM_OPS),
        "--latency-sample-every", str(SAMPLE_EVERY), "--output", "json", "--no-cleanup",
    ]
    return cmd, env


def run_one(run_id: str, cell: dict, rep: int, devs: set[str], bin_path: Path, expect_bench: bool, save_dir: Path) -> tuple[dict, dict, dict]:
    clean_db_paths()
    DB_DIR.mkdir(parents=True, exist_ok=True)

    cmd, env = build_cmd_and_env(cell, bin_path)
    before_ds = read_nvme_diskstats(devs)
    with tempfile.TemporaryFile() as out_f, tempfile.TemporaryFile() as err_f:
        t0 = time.monotonic()
        proc = subprocess.Popen(cmd, env=env, stdout=out_f, stderr=err_f)
        _, status, ru = os.wait4(proc.pid, 0)
        elapsed_s = time.monotonic() - t0
        after_ds = read_nvme_diskstats(devs)
        out_f.seek(0)
        err_f.seek(0)
        stdout_txt = out_f.read().decode("utf-8", errors="replace")
        stderr_txt = err_f.read().decode("utf-8", errors="replace")

    exit_code = os.waitstatus_to_exitcode(status)
    if exit_code != 0:
        raise RuntimeError(f"{run_id} failed exit={exit_code}\nstderr:\n{stderr_txt}\nstdout:\n{stdout_txt}")

    parsed = json.loads(stdout_txt)
    res = parsed[0] if isinstance(parsed, list) else parsed
    assert int(res["result"]["ops"]) == NUM_OPS, f"{run_id}: ops mismatch ({res['result']['ops']} != {NUM_OPS})"
    assert res["params"]["wal_runtime_counters_available"] is expect_bench, f"{run_id}: bench flag mismatch"
    assert res["params"]["v8_native_direct_tokio_point"] is True, f"{run_id}: direct_tokio default mismatch"
    assert int(res["params"]["v8_max_inflight_tickets"]) == cell["window"], (
        f"{run_id}: v8_max_inflight_tickets mismatch ({res['params']['v8_max_inflight_tickets']} != {cell['window']})"
    )

    on_disk = inspect_on_disk_files()
    assert on_disk["counts_by_category"]["sst"] == 0, f"{run_id}: unexpected sst_cnt={on_disk['counts_by_category']['sst']}"

    diskstats = diff_diskstats(before_ds, after_ds)
    run_dir = save_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "result.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
    meta = {
        "run_id": run_id,
        "ssd_tier": "1ssd",
        "mode": "diagnostic" if expect_bench else "formal",
        "cell": cell["name"],
        "threads": cell["threads"],
        "window": cell["window"],
        "rep": rep,
        "sample_every": SAMPLE_EVERY,
        "num": NUM_OPS,
        "elapsed_s": elapsed_s,
        "wait4_cpu_user_ms": ru.ru_utime * 1000.0,
        "wait4_cpu_system_ms": ru.ru_stime * 1000.0,
        "nvme_devices": sorted(devs),
        "diskstats": diskstats,
        "on_disk": on_disk,
    }
    (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    clean_db_paths()
    return res, diskstats, meta


def extract_formal_row(run_id: str, cell: dict, rep: int, res: dict, diskstats: dict, process_elapsed_s: float) -> dict:
    r = res["result"]
    lat = res["latency"]
    ops = int(r["ops"])
    bench_s = float(r["measure_elapsed_ms"]) / 1000.0
    elapsed_s = float(process_elapsed_s)
    tps_elapsed = ops / elapsed_s if elapsed_s > 0 else 0.0
    cpu_ms = float(r["process_cpu_user_ms"]) + float(r["process_cpu_system_ms"])
    nvme_write_mib = float(diskstats["nvme_write_mib"])
    ssd_bw_bench_mibs = (nvme_write_mib / bench_s) if bench_s > 0 else 0.0
    ssd_bw_elapsed_mibs = (nvme_write_mib / elapsed_s) if elapsed_s > 0 else 0.0
    bytes_per_put = (nvme_write_mib * 1024.0 * 1024.0 / ops) if ops > 0 else 0.0
    return {
        "run_id": run_id,
        "cell": cell["name"],
        "threads": cell["threads"],
        "window": cell["window"],
        "rep": rep,
        "ops": ops,
        "tps": float(r["ops_per_sec"]),
        "bench_s": bench_s,
        "elapsed_s": elapsed_s,
        "tps_elapsed": tps_elapsed,
        "ssd_bw_bench_mibs": ssd_bw_bench_mibs,
        "ssd_bw_elapsed_mibs": ssd_bw_elapsed_mibs,
        "bytes_per_put": bytes_per_put,
        "p50_us": float(lat["p50_ms"]) * 1000.0,
        "p99_us": float(lat["p99_ms"]) * 1000.0,
        "p999_us": float(lat["p999_ms"]) * 1000.0,
        "cpu_per_put_us": (cpu_ms * 1000.0 / ops) if ops > 0 else 0.0,
        "nvme_writes_completed": int(diskstats["nvme_writes_completed"]),
        "nvme_write_mib": nvme_write_mib,
        "nvme_io_ticks_ms": int(diskstats["nvme_io_ticks_ms"]),
        "nvme_time_in_queue_ms": int(diskstats["nvme_time_in_queue_ms"]),
    }


def extract_diag_row(run_id: str, cell: dict, res: dict) -> dict:
    r = res["result"]
    wp = r.get("wal_pipeline", {})
    sync_count = float(wp.get("sync_count", 0) or 0)
    ops = int(r["ops"])
    elapsed_us = float(r["measure_elapsed_ms"]) * 1000.0
    frontier_ns = float(wp.get("frontier_write_ns", 0) or 0)
    fdatasync_ns = float(wp.get("fdatasync_ns", 0) or 0)
    return {
        "run_id": run_id,
        "cell": cell["name"],
        "threads": cell["threads"],
        "window": cell["window"],
        "tps": float(r["ops_per_sec"]),
        "avg_kv_per_group": (ops / sync_count) if sync_count > 0 else 0.0,
        "avg_group_commit_interval_us": (elapsed_us / sync_count) if sync_count > 0 else 0.0,
        "frontier_us": (frontier_ns / 1000.0 / sync_count) if sync_count > 0 else 0.0,
        "fdatasync_us": (fdatasync_ns / 1000.0 / sync_count) if sync_count > 0 else 0.0,
        "max_outstanding_write_sqe": wp.get("outstanding_write_sqes_max", ""),
        "max_inflight_tickets_observed": wp.get("v8_inflight_tickets_max", ""),
        "inflight_groups_max": wp.get("inflight_groups_max", ""),
        "out_of_order_fallbacks": wp.get("fallback_out_of_order_count", ""),
        "eventfd_writes": wp.get("worker_eventfd_writes", ""),
        "sync_count": int(sync_count),
    }


def write_csv(path: Path, rows: list[dict]):
    if not rows:
        if path.exists():
            path.unlink()
        return
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main():
    _ = setup_and_build()
    cur_mount_src, cur_devs = detect_ssd_devices()
    devs = switch_to_1ssd(cur_mount_src, cur_devs)

    formal_rows = []
    diag_rows = []
    errors = []
    planned_runs = len(CELLS) * REPS + len(CELLS)
    runs_started = 0

    try:
        for rep in range(1, REPS + 1):
            order = CELLS if rep % 2 == 1 else list(reversed(CELLS))
            for cell in order:
                run_id = f"formal_{cell['name']}_rep{rep}"
                runs_started += 1
                res, ds, meta = run_one(run_id, cell, rep, devs, BIN_DIR / "write-perf-prod", False, RUNS_DIR)
                row = extract_formal_row(run_id, cell, rep, res, ds, meta["elapsed_s"])
                formal_rows.append(row)
                print(
                    f"[formal] {run_id}: tps={row['tps']:.1f} p99={row['p99_us']:.0f}us "
                    f"p999={row['p999_us']:.0f}us cpu/put={row['cpu_per_put_us']:.2f}us bw={row['ssd_bw_bench_mibs']:.1f}MiB/s",
                    flush=True,
                )

        for cell in CELLS:
            run_id = f"diag_{cell['name']}_rep1"
            runs_started += 1
            res, _, _ = run_one(run_id, cell, 1, devs, BIN_DIR / "write-perf-diag", True, DIAG_DIR)
            row = extract_diag_row(run_id, cell, res)
            diag_rows.append(row)
            print(
                f"[diag] {run_id}: tps={row['tps']:.1f} kv/grp={row['avg_kv_per_group']:.2f} "
                f"int={row['avg_group_commit_interval_us']:.1f}us max_tickets={row['max_inflight_tickets_observed']} "
                f"max_sqe={row['max_outstanding_write_sqe']}",
                flush=True,
            )
    except Exception as exc:
        errors.append(str(exc))
        raise
    finally:
        write_csv(FINAL_RESULTS / "runs.csv", formal_rows)
        write_csv(FINAL_RESULTS / "diag.csv", diag_rows)
        completed_runs = len(formal_rows) + len(diag_rows)
        failed_runs = planned_runs - completed_runs if errors else 0
        cell_summaries = {}
        for cell in CELLS:
            cname = cell["name"]
            crows = [r for r in formal_rows if r["cell"] == cname]
            drows = [r for r in diag_rows if r["cell"] == cname]
            if crows:
                cell_summaries[cname] = {
                    "threads": cell["threads"],
                    "window": cell["window"],
                    "reps": len(crows),
                    "tps_mean": statistics.mean([r["tps"] for r in crows]),
                    "tps_min": min(r["tps"] for r in crows),
                    "tps_max": max(r["tps"] for r in crows),
                    "tps_elapsed_mean": statistics.mean([r["tps_elapsed"] for r in crows]),
                    "p50_us_mean": statistics.mean([r["p50_us"] for r in crows]),
                    "p99_us_mean": statistics.mean([r["p99_us"] for r in crows]),
                    "p999_us_mean": statistics.mean([r["p999_us"] for r in crows]),
                    "cpu_per_put_us_mean": statistics.mean([r["cpu_per_put_us"] for r in crows]),
                    "ssd_bw_bench_mibs_mean": statistics.mean([r["ssd_bw_bench_mibs"] for r in crows]),
                    "ssd_bw_elapsed_mibs_mean": statistics.mean([r["ssd_bw_elapsed_mibs"] for r in crows]),
                    "bytes_per_put_mean": statistics.mean([r["bytes_per_put"] for r in crows]),
                    "diag": drows[0] if drows else None,
                }
        summary = {
            "complete": (not errors) and (completed_runs == planned_runs),
            "planned_runs": planned_runs,
            "completed_runs": completed_runs,
            "failed_runs": failed_runs,
            "formal_runs": len(formal_rows),
            "diag_runs": len(diag_rows),
            "commit_sha": COMMIT_SHA,
            "cells": cell_summaries,
        }
        (FINAL_RESULTS / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        exit_marker = {
            "failed": bool(errors) or completed_runs != planned_runs,
            "runs_started": runs_started,
            "formal_runs": len(formal_rows),
            "diag_runs": len(diag_rows),
            "errors": errors,
            "status": "ok" if (not errors and completed_runs == planned_runs) else "failed",
        }
        (FINAL_RESULTS / "remote-exit.json").write_text(json.dumps(exit_marker, indent=2), encoding="utf-8")

    run_cmd(["tar", "-czf", str(ARCHIVE_PATH), "-C", str(FINAL_RESULTS), "."])
    digest = sha256_file(ARCHIVE_PATH)
    ARCHIVE_PATH.with_suffix(".gz.sha256").write_text(f"{digest}  {ARCHIVE_PATH.name}\n", encoding="utf-8")
    print(f"[done] Archive ready: {ARCHIVE_PATH} sha256={digest}", flush=True)


if __name__ == "__main__":
    main()
