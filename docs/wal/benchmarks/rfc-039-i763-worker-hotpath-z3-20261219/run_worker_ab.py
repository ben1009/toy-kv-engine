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
ARCHIVE_PATH = Path("/home/tester/rfc039-i763-worker-hotpath-z3-results.tar.gz")
DB_DIR = WORK_ROOT / "db"

BASE_COMMIT = "1b6bf48e9e465196bbf3e737b47e47bde66f53f9"
CUR_COMMIT = "98933131fa1102ef0fb9ea5f81edbcf52a30acf2"

V8_BASE_ENV = {
    "TOYKV_WAL_V8_DURABILITY_MODE": "native_async",
    "TOYKV_WAL_V8_BATCH_ADMISSION_MAX": "1",
    "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "128",
    "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "16",
    "TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER": "0",
    "TOYKV_WAL_V8_EXTENT_LOOKAHEAD": "1",
    "TOYKV_WAL_V8_EXTENT_WINDOW_KIB": "1024",
}

AB_WORKLOADS = [
    {"name": "point_c1_long", "kind": "point", "threads": 1, "num": 100000, "batch_size": None, "sample_every": 1},
    {"name": "point_c32", "kind": "point", "threads": 32, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c128", "kind": "point", "threads": 128, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "batch64_t16", "kind": "batch", "threads": 16, "num": 320000, "batch_size": 64, "sample_every": 10},
]

GUARDRAIL_WORKLOADS = [
    {"name": "point_c1_long", "kind": "point", "threads": 1, "num": 100000, "batch_size": None, "sample_every": 1},
    {"name": "batch16_t16", "kind": "batch", "threads": 16, "num": 320000, "batch_size": 16, "sample_every": 10},
    {"name": "batch64_t16", "kind": "batch", "threads": 16, "num": 320000, "batch_size": 64, "sample_every": 10},
    {"name": "mixed_t16", "kind": "mixed", "threads": 16, "num": 100000, "mixed_batch_threads": 4, "batch_size": 16, "sample_every": 10},
]

P2_WORKLOAD = {"name": "point_c128", "kind": "point", "threads": 128, "num": 100000, "batch_size": None, "sample_every": 10}


def run_cmd(cmd, cwd=None, env=None, capture=False, timeout=None, check=True):
    return subprocess.run(cmd, cwd=cwd, env=env, check=check, text=True, capture_output=capture, timeout=timeout)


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


def build_commit_bins(repo_dir: Path, commit: str, suffix: str, cargo_env: dict[str, str]):
    run_cmd(["git", "fetch", "origin", commit], cwd=repo_dir)
    run_cmd(["git", "checkout", "--force", commit], cwd=repo_dir)
    print(f"[build] Building write-perf-prod-{suffix} ({commit[:8]})...", flush=True)
    run_cmd(
        ["cargo", "+nightly-2026-12-01", "build", "--release", "--no-default-features", "--package", "kv-engine", "--bin", "write-perf"],
        cwd=repo_dir,
        env=cargo_env,
    )
    shutil.copy2(repo_dir / "target/release/write-perf", BIN_DIR / f"write-perf-prod-{suffix}")

    print(f"[build] Building write-perf-diag-{suffix} ({commit[:8]})...", flush=True)
    run_cmd(
        ["cargo", "+nightly-2026-12-01", "build", "--release", "--features", "bench", "--package", "kv-engine", "--bin", "write-perf"],
        cwd=repo_dir,
        env=cargo_env,
    )
    shutil.copy2(repo_dir / "target/release/write-perf", BIN_DIR / f"write-perf-diag-{suffix}")


def setup_and_build() -> dict:
    needed = [
        BIN_DIR / "write-perf-prod-base",
        BIN_DIR / "write-perf-diag-base",
        BIN_DIR / "write-perf-prod-cur",
        BIN_DIR / "write-perf-diag-cur",
        FINAL_RESULTS / "host-metadata.json",
    ]
    if all(p.exists() for p in needed):
        existing_meta = json.loads((FINAL_RESULTS / "host-metadata.json").read_text(encoding="utf-8"))
        if existing_meta.get("base_commit") == BASE_COMMIT and existing_meta.get("cur_commit") == CUR_COMMIT:
            print(f"[build] Reusing staged binaries for {BASE_COMMIT[:8]} vs {CUR_COMMIT[:8]}.", flush=True)
            invalidate_previous_status()
            SCRIPTS_DIR.mkdir(parents=True, exist_ok=True)
            shutil.copy2("/home/tester/run_worker_ab.py", SCRIPTS_DIR / "run_worker_ab.py")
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

    build_commit_bins(repo_dir, BASE_COMMIT, "base", cargo_env)
    build_commit_bins(repo_dir, CUR_COMMIT, "cur", cargo_env)

    mount_src, devs = detect_ssd_devices()
    shutil.copy2("/home/tester/run_worker_ab.py", SCRIPTS_DIR / "run_worker_ab.py")

    meta = {
        "base_commit": BASE_COMMIT,
        "cur_commit": CUR_COMMIT,
        "initial_mount_source": mount_src,
        "nvme_member_devices": devs,
        "v8_base_env": V8_BASE_ENV,
        "uname": run_cmd(["uname", "-a"], capture=True).stdout.strip(),
        "lscpu": run_cmd(["lscpu"], capture=True).stdout,
        "rustc_cur": run_cmd(["rustup", "run", "nightly-2026-12-01", "rustc", "--version"], env=cargo_env, capture=True).stdout.strip(),
    }
    (FINAL_RESULTS / "host-metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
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


def build_cmd_and_env(w: dict, bin_path: Path, direct_tokio: bool, extra_env: dict[str, str] | None) -> tuple[list[str], dict[str, str]]:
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
    ):
        env.pop(k, None)
    env.update(V8_BASE_ENV)
    env["TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT"] = "1" if direct_tokio else "0"
    if extra_env:
        env.update(extra_env)

    if w["kind"] == "point":
        wl = "wal_async_point"
    elif w["kind"] == "batch":
        wl = "wal_batch_concurrent"
    elif w["kind"] == "mixed":
        wl = "wal_mixed_point_batch"
    else:
        raise ValueError(f"Unknown workload kind: {w['kind']}")

    cmd = [
        "taskset", "-c", "0-15", str(bin_path),
        "--path", str(DB_DIR), "--bench", wl, "--threads", str(w["threads"]),
        "--tokio-threads", "8", "--pitr-format", "v8", "--wal", "--pitr",
        "--wal-io-mode", "parallel", "--compaction", "none",
        "--target-sst-size", "536870912", "--memtable-limit", "4",
        "--value-size", "1024", "--num", str(w["num"]),
        "--latency-sample-every", str(w["sample_every"]), "--output", "json", "--no-cleanup",
    ]
    if w.get("batch_size") is not None:
        cmd.extend(["--wal-batch-size", str(w["batch_size"])])
    if w.get("mixed_batch_threads") is not None:
        cmd.extend(["--mixed-batch-threads", str(w["mixed_batch_threads"])])
    return cmd, env


def run_one(
    suite: str,
    run_id: str,
    w: dict,
    arm: str,
    rep: int,
    devs: set[str],
    bin_path: Path,
    expect_bench: bool,
    expect_direct_tokio: bool,
    extra_env: dict[str, str] | None,
    save_dir: Path,
) -> dict:
    clean_db_paths()
    DB_DIR.mkdir(parents=True, exist_ok=True)

    cmd, env = build_cmd_and_env(w, bin_path, expect_direct_tokio, extra_env)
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
    if w["kind"] == "mixed":
        assert int(res["result"]["ops"]) > 0, f"{run_id}: ops <= 0"
    else:
        assert int(res["result"]["ops"]) == int(w["num"]), f"{run_id}: ops mismatch ({res['result']['ops']} != {w['num']})"
    assert res["params"]["wal_runtime_counters_available"] is expect_bench, f"{run_id}: bench flag mismatch"
    assert res["params"]["v8_native_direct_tokio_point"] is expect_direct_tokio, f"{run_id}: direct_tokio flag mismatch"
    if extra_env and "TOYKV_BENCH_V8_POINT_DIRECT_FRAME" in extra_env:
        expected_df = extra_env["TOYKV_BENCH_V8_POINT_DIRECT_FRAME"] == "1"
        wp = res["result"]["wal_pipeline"]
        assert wp["v8_point_direct_frame_enabled"] is expected_df, f"{run_id}: direct_frame flag mismatch"
        if expected_df:
            assert wp["v8_point_direct_frame_encoded_count"] > 0, f"{run_id}: direct_frame_encoded_count == 0"

    on_disk = inspect_on_disk_files()
    assert on_disk["counts_by_category"]["sst"] == 0, f"{run_id}: unexpected sst_cnt={on_disk['counts_by_category']['sst']}"

    run_dir = save_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "result.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
    meta = {
        "suite": suite,
        "run_id": run_id,
        "ssd_tier": "1ssd",
        "mode": "diagnostic" if expect_bench else "formal",
        "workload": w["name"],
        "kind": w["kind"],
        "arm": arm,
        "rep": rep,
        "threads": w["threads"],
        "batch_size": w.get("batch_size"),
        "mixed_batch_threads": w.get("mixed_batch_threads"),
        "sample_every": w["sample_every"],
        "num": w["num"],
        "elapsed_s": elapsed_s,
        "wait4_cpu_user_ms": ru.ru_utime * 1000.0,
        "wait4_cpu_system_ms": ru.ru_stime * 1000.0,
        "nvme_devices": sorted(devs),
        "diskstats": diff_diskstats(before_ds, after_ds),
        "on_disk": on_disk,
    }
    (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    clean_db_paths()
    return res


def extract_row(suite: str, run_id: str, w: dict, arm: str, rep: int, res: dict) -> dict:
    r = res["result"]
    lat = res["latency"]
    ops = int(r["ops"])
    cpu_ms = float(r["process_cpu_user_ms"]) + float(r["process_cpu_system_ms"])
    wp = r.get("wal_pipeline", {})
    row = {
        "suite": suite,
        "run_id": run_id,
        "workload": w["name"],
        "arm": arm,
        "rep": rep,
        "ops": ops,
        "tps": float(r["ops_per_sec"]),
        "bench_s": float(r["measure_elapsed_ms"]) / 1000.0,
        "p99_ms": float(lat["p99_ms"]),
        "p999_ms": float(lat["p999_ms"]),
        "cpu_ms": cpu_ms,
        "cpu_us_per_op": (cpu_ms * 1000.0 / ops) if ops > 0 else 0.0,
        "sync_count": wp.get("sync_count", ""),
        "cqe_count": wp.get("cqe_count", ""),
        "ooo_count": wp.get("fallback_out_of_order_count", ""),
        "fdatasync_ms": (float(wp["fdatasync_ns"]) / 1e6) if "fdatasync_ns" in wp else "",
        "direct_frame_count": wp.get("v8_point_direct_frame_encoded_count", ""),
    }
    return row


def write_csv(path: Path, rows: list[dict]):
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def summarize_pairs(rows: list[dict], suite: str, arm_a: str, arm_b: str) -> dict:
    out = {}
    suite_rows = [r for r in rows if r["suite"] == suite]
    workloads = sorted({r["workload"] for r in suite_rows}, key=lambda n: [r["workload"] for r in suite_rows].index(n))
    for wname in workloads:
        a_rows = sorted([r for r in suite_rows if r["workload"] == wname and r["arm"] == arm_a], key=lambda r: r["rep"])
        b_rows = sorted([r for r in suite_rows if r["workload"] == wname and r["arm"] == arm_b], key=lambda r: r["rep"])
        a_tps = statistics.mean([r["tps"] for r in a_rows])
        b_tps = statistics.mean([r["tps"] for r in b_rows])
        a_cpu = statistics.mean([r["cpu_us_per_op"] for r in a_rows])
        b_cpu = statistics.mean([r["cpu_us_per_op"] for r in b_rows])
        a_p99 = statistics.mean([r["p99_ms"] for r in a_rows])
        b_p99 = statistics.mean([r["p99_ms"] for r in b_rows])
        a_p999 = statistics.mean([r["p999_ms"] for r in a_rows])
        b_p999 = statistics.mean([r["p999_ms"] for r in b_rows])
        wins = sum(1 for a, b in zip(a_rows, b_rows) if b["tps"] > a["tps"])
        out[wname] = {
            f"{arm_a}_tps_mean": a_tps,
            f"{arm_b}_tps_mean": b_tps,
            "tps_delta_pct": ((b_tps - a_tps) / a_tps * 100.0) if a_tps else 0.0,
            "paired_wins": f"{wins}/{len(a_rows)}",
            f"{arm_a}_cpu_us": a_cpu,
            f"{arm_b}_cpu_us": b_cpu,
            "cpu_delta_pct": ((b_cpu - a_cpu) / a_cpu * 100.0) if a_cpu else 0.0,
            f"{arm_a}_p99_ms": a_p99,
            f"{arm_b}_p99_ms": b_p99,
            "p99_delta_pct": ((b_p99 - a_p99) / a_p99 * 100.0) if a_p99 else 0.0,
            f"{arm_a}_p999_ms": a_p999,
            f"{arm_b}_p999_ms": b_p999,
            "p999_delta_pct": ((b_p999 - a_p999) / a_p999 * 100.0) if a_p999 else 0.0,
        }
    return out


def main():
    _ = setup_and_build()
    cur_mount_src, cur_devs = detect_ssd_devices()
    devs = switch_to_1ssd(cur_mount_src, cur_devs)

    formal_rows = []
    diag_rows = []

    # Suite 1: PR #782 Worker Hotpath Formal A/B (base vs cur, direct_tokio=1)
    for w in AB_WORKLOADS:
        for rep in range(1, 4):
            pair = [("base", BIN_DIR / "write-perf-prod-base"), ("cur", BIN_DIR / "write-perf-prod-cur")]
            if rep % 2 == 0:
                pair.reverse()
            for arm, bin_path in pair:
                run_id = f"ab_worker_{w['name']}_{arm}_rep{rep}"
                res = run_one("ab_worker", run_id, w, arm, rep, devs, bin_path, False, True, None, RUNS_DIR)
                row = extract_row("ab_worker", run_id, w, arm, rep, res)
                formal_rows.append(row)
                print(f"[ab_worker] {run_id}: tps={row['tps']:.1f} cpu/op={row['cpu_us_per_op']:.2f}us p99={row['p99_ms']:.3f}ms", flush=True)

    # Suite 1D: PR #782 Diagnostic Pass (base vs cur, direct_tokio=1)
    for w in AB_WORKLOADS:
        for arm, bin_path in [("base", BIN_DIR / "write-perf-diag-base"), ("cur", BIN_DIR / "write-perf-diag-cur")]:
            run_id = f"ab_diag_{w['name']}_{arm}_rep1"
            res = run_one("ab_diag", run_id, w, arm, 1, devs, bin_path, True, True, None, DIAG_DIR)
            row = extract_row("ab_diag", run_id, w, arm, 1, res)
            diag_rows.append(row)
            print(f"[ab_diag] {run_id}: tps={row['tps']:.1f} cqe={row['cqe_count']} sync={row['sync_count']} ooo={row['ooo_count']}", flush=True)

    # Suite 2: Stage 1 Direct Tokio Guardrail (cur, blocking vs direct_tokio)
    for w in GUARDRAIL_WORKLOADS:
        for rep in range(1, 4):
            pair = [("blocking", False), ("direct_tokio", True)]
            if rep % 2 == 0:
                pair.reverse()
            for arm, dtokio in pair:
                run_id = f"guardrail_{w['name']}_{arm}_rep{rep}"
                res = run_one("guardrail", run_id, w, arm, rep, devs, BIN_DIR / "write-perf-prod-cur", False, dtokio, None, RUNS_DIR)
                row = extract_row("guardrail", run_id, w, arm, rep, res)
                formal_rows.append(row)
                print(f"[guardrail] {run_id}: tps={row['tps']:.1f} cpu/op={row['cpu_us_per_op']:.2f}us p99={row['p99_ms']:.3f}ms", flush=True)

    # Suite 3: Stage 2 P2 POINT_DIRECT_FRAME A/B (cur diag, point_c128, direct_tokio=1)
    for rep in range(1, 4):
        pair = [("df_off", "0"), ("df_on", "1")]
        if rep % 2 == 0:
            pair.reverse()
        for arm, df_val in pair:
            run_id = f"p2_df_{P2_WORKLOAD['name']}_{arm}_rep{rep}"
            res = run_one(
                "p2_df",
                run_id,
                P2_WORKLOAD,
                arm,
                rep,
                devs,
                BIN_DIR / "write-perf-diag-cur",
                True,
                True,
                {"TOYKV_BENCH_V8_POINT_DIRECT_FRAME": df_val},
                DIAG_DIR,
            )
            row = extract_row("p2_df", run_id, P2_WORKLOAD, arm, rep, res)
            diag_rows.append(row)
            print(f"[p2_df] {run_id}: tps={row['tps']:.1f} cpu/op={row['cpu_us_per_op']:.2f}us df_cnt={row['direct_frame_count']}", flush=True)

    write_csv(FINAL_RESULTS / "runs.csv", formal_rows)
    write_csv(FINAL_RESULTS / "diag.csv", diag_rows)

    total_runs = len(formal_rows) + len(diag_rows)
    summary = {
        "complete": True,
        "planned_runs": total_runs,
        "completed_runs": total_runs,
        "failed_runs": 0,
        "formal_runs": len(formal_rows),
        "diag_runs": len(diag_rows),
        "base_commit": BASE_COMMIT,
        "cur_commit": CUR_COMMIT,
        "ab_worker": summarize_pairs(formal_rows, "ab_worker", "base", "cur"),
        "guardrail": summarize_pairs(formal_rows, "guardrail", "blocking", "direct_tokio"),
        "p2_df": summarize_pairs(diag_rows, "p2_df", "df_off", "df_on"),
    }
    (FINAL_RESULTS / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    exit_marker = {
        "failed": False,
        "runs_started": total_runs,
        "formal_runs": len(formal_rows),
        "diag_runs": len(diag_rows),
        "errors": [],
        "status": "ok",
    }
    (FINAL_RESULTS / "remote-exit.json").write_text(json.dumps(exit_marker, indent=2), encoding="utf-8")

    try:
        run_cmd(["tar", "-czf", str(ARCHIVE_PATH), "-C", str(FINAL_RESULTS), "."])
        digest = hashlib.sha256(ARCHIVE_PATH.read_bytes()).hexdigest()
        ARCHIVE_PATH.with_suffix(".gz.sha256").write_text(f"{digest}  {ARCHIVE_PATH.name}\n", encoding="utf-8")
    except Exception as exc:
        exit_marker["failed"] = True
        exit_marker["status"] = "failed"
        exit_marker["errors"] = [f"archive packaging failed: {exc}"]
        (FINAL_RESULTS / "remote-exit.json").write_text(json.dumps(exit_marker, indent=2), encoding="utf-8")
        raise
    print(f"[done] Archive ready: {ARCHIVE_PATH} sha256={digest}", flush=True)


if __name__ == "__main__":
    main()
