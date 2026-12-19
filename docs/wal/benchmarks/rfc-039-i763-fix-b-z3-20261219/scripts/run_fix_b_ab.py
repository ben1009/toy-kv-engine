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
ARCHIVE_PATH = Path("/home/tester/rfc039-i763-fix-b-z3-results.tar.gz")
DB_DIR = WORK_ROOT / "db"

BASE_SHA = "44e48e00e139297dc9574ebe431afdf6182f8b46"
FIX_B_SHA = "3878e33e4dbf15cc7aea0b893b989e70a99b2622"
ARMS = [("base", BASE_SHA), ("fix_b", FIX_B_SHA)]

V8_BASE_ENV = {
    "TOYKV_WAL_V8_DURABILITY_MODE": "native_async",
    "TOYKV_WAL_V8_BATCH_ADMISSION_MAX": "1",
    "TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER": "0",
    "TOYKV_WAL_V8_EXTENT_LOOKAHEAD": "1",
    "TOYKV_WAL_V8_EXTENT_WINDOW_KIB": "1024",
}

CELLS = [
    {"name": "c256_w128_p16", "bench": "wal_async_point", "threads": 256, "window": 128, "permits": 16, "num": 100000, "sample_every": 10},
    {"name": "c256_w128_p32", "bench": "wal_async_point", "threads": 256, "window": 128, "permits": 32, "num": 100000, "sample_every": 10},
    {"name": "c256_w128_p64", "bench": "wal_async_point", "threads": 256, "window": 128, "permits": 64, "num": 100000, "sample_every": 10},
    {"name": "c512_w256_p16", "bench": "wal_async_point", "threads": 512, "window": 256, "permits": 16, "num": 100000, "sample_every": 10},
    {"name": "c512_w256_p32", "bench": "wal_async_point", "threads": 512, "window": 256, "permits": 32, "num": 100000, "sample_every": 10},
    {"name": "c512_w256_p64", "bench": "wal_async_point", "threads": 512, "window": 256, "permits": 64, "num": 100000, "sample_every": 10},
    {"name": "c512_w512_p16", "bench": "wal_async_point", "threads": 512, "window": 512, "permits": 16, "num": 100000, "sample_every": 10},
    {"name": "c1_w128_p16", "bench": "wal_async_point", "threads": 1, "window": 128, "permits": 16, "num": 20000, "sample_every": 1},
    {"name": "mixed_w128_p16", "bench": "wal_mixed_point_batch", "threads": 16, "mixed_batch_threads": 2, "batch_size": 16, "window": 128, "permits": 16, "num": 100000, "sample_every": 10},
]

CELLS = [c for c in CELLS if c['permits']==16]
for c in CELLS:
    c['num']=20000 if c['threads']==1 else 128000
CELLS.append(dict(name='batch64_w128_p16', bench='wal_batch_concurrent', threads=16, batch_size=64, window=128, permits=16, num=640000, sample_every=1))
CELLS.append(dict(CELLS[0],name="blocking_async_w128_p16"))
DIAG_CELL_NAMES={c['name'] for c in CELLS}
REPS=20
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


def invalidate_previous_status():
    for p in (FINAL_RESULTS / "summary.json", FINAL_RESULTS / "remote-exit.json"):
        if p.exists():
            p.unlink()


def setup_and_build() -> dict:
    meta_path = FINAL_RESULTS / "host-metadata.json"
    if meta_path.exists():
        existing = json.loads(meta_path.read_text(encoding="utf-8"))
        arms_meta = existing.get("arms", {})
        if all(
            (BIN_DIR / f"write-perf-prod-{arm}").exists()
            and (BIN_DIR / f"write-perf-diag-{arm}").exists()
            and arms_meta.get(arm, {}).get("sha") == sha
            and arms_meta.get(arm, {}).get("prod_bin_sha256") == sha256_file(BIN_DIR / f"write-perf-prod-{arm}")
            and arms_meta.get(arm, {}).get("diag_bin_sha256") == sha256_file(BIN_DIR / f"write-perf-diag-{arm}")
            for arm, sha in ARMS
        ):
            print("[build] Reusing verified base & fix_b binaries.", flush=True)
            invalidate_previous_status()
            SCRIPTS_DIR.mkdir(parents=True, exist_ok=True)
            shutil.copy2("/home/tester/run_fix_b_ab.py", SCRIPTS_DIR / "run_fix_b_ab.py")
            return existing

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

    arm_bins = {}
    for arm_name, sha in ARMS:
        prod_bin = BIN_DIR / f"write-perf-prod-{arm_name}"
        diag_bin = BIN_DIR / f"write-perf-diag-{arm_name}"
        run_cmd(["git", "fetch", "origin", sha], cwd=repo_dir)
        run_cmd(["git", "checkout", "--force", sha], cwd=repo_dir)

        run_cmd(["python3","/home/tester/mixed.py"], cwd=repo_dir)
        formal_patch = subprocess.check_output(["git","diff","--no-ext-diff","--no-textconv","--full-index","--binary"],cwd=repo_dir)
        (SCRIPTS_DIR / f"{arm_name}-formal.patch").write_bytes(formal_patch)
        print(f"[build] Building write-perf-prod-{arm_name} ({sha[:8]})...", flush=True)
        run_cmd(
            ["cargo", "+nightly-2026-12-01", "build", "--release", "--no-default-features", "--package", "kv-engine", "--bin", "write-perf"],
            cwd=repo_dir,
            env=cargo_env,
        )
        shutil.copy2(repo_dir / "target/release/write-perf", prod_bin)

        if arm_name=="base": run_cmd(["python3","/home/tester/instrument.py"], cwd=repo_dir)
        patch = subprocess.check_output(["git","diff","--no-ext-diff","--no-textconv","--full-index","--binary"],cwd=repo_dir)
        (SCRIPTS_DIR / f"{arm_name}.patch").write_bytes(patch)
        print(f"[build] Building write-perf-diag-{arm_name} ({sha[:8]})...", flush=True)
        run_cmd(
            ["cargo", "+nightly-2026-12-01", "build", "--release", "--features", "bench", "--package", "kv-engine", "--bin", "write-perf"],
            cwd=repo_dir,
            env=cargo_env,
        )
        shutil.copy2(repo_dir / "target/release/write-perf", diag_bin)
        arm_bins[arm_name] = {
            "sha": sha, "formal_patch_sha256":hashlib.sha256(formal_patch).hexdigest(), "diagnostic_patch_sha256": hashlib.sha256(patch).hexdigest(),
            "prod_bin_sha256": sha256_file(prod_bin),
            "diag_bin_sha256": sha256_file(diag_bin),
        }

    mount_src, devs = detect_ssd_devices()
    shutil.copy2("/home/tester/run_fix_b_ab.py", SCRIPTS_DIR / "run_fix_b_ab.py")

    meta = {
        "arms": arm_bins,
        "initial_mount_source": mount_src,
        "nvme_member_devices": devs,
        "v8_base_env": V8_BASE_ENV,
        "uname": run_cmd(["uname", "-a"], capture=True).stdout.strip(),
        "lscpu": run_cmd(["lscpu"], capture=True).stdout,
        "rustc": run_cmd(["rustup", "run", "nightly-2026-12-01", "rustc", "--version"], env=cargo_env, capture=True).stdout.strip(),
    }
    (FINAL_RESULTS / "host-metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    shutil.rmtree(BUILD_ROOT)
    return meta


def switch_to_1ssd(mount_src: str, devs: list[str]) -> set[str]:
    assert len(devs)==2 and mount_src.startswith("/dev/md")
    assert {Path(f"/dev/disk/by-id/google-local-nvme-ssd-{i}").resolve().name for i in range(2)} == set(devs)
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
    env["TOYKV_WAL_V8_NATIVE_PREP_PERMITS"] = str(cell["permits"])

    cmd = [
        "taskset", "-c", "0-15", str(bin_path),
        "--path", str(DB_DIR), "--bench", cell["bench"],
        "--threads", str(cell["threads"]),
        "--tokio-threads", "8", "--pitr-format", "v8", "--wal", "--pitr",
        "--wal-io-mode", "parallel", "--compaction", "none",
        "--target-sst-size", "536870912", "--memtable-limit", "4",
        "--value-size", "1024", "--num", str(cell["num"]),
        "--latency-sample-every", str(cell["sample_every"]), "--output", "json", "--no-cleanup",
    ]
    if cell["bench"] == "wal_batch_concurrent":
        cmd.extend(["--wal-batch-size","64"])
    if cell["bench"] == "wal_mixed_point_batch":
        cmd.extend(["--mixed-batch-threads", str(cell["mixed_batch_threads"]), "--wal-batch-size", str(cell["batch_size"])])
    if cell["name"].startswith("blocking"): env["FIX_B_MIXED"]="1"
    return cmd, env


def run_one(run_id: str, arm_name: str, cell: dict, rep: int, devs: set[str], bin_path: Path, expect_bench: bool, save_dir: Path) -> tuple[dict, dict, dict]:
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
    assert int(res["result"]["ops"]) == cell["num"], f"{run_id}: ops mismatch ({res['result']['ops']} != {cell['num']})"
    assert res["params"]["wal_runtime_counters_available"] is expect_bench, f"{run_id}: bench flag mismatch"
    assert res["params"]["v8_native_direct_tokio_point"] is True, f"{run_id}: direct_tokio default mismatch"
    assert res["params"]["v8_native_prep_permits"] == 16
    assert int(res["params"]["v8_max_inflight_tickets"]) == cell["window"], (
        f"{run_id}: v8_max_inflight_tickets mismatch ({res['params']['v8_max_inflight_tickets']} != {cell['window']})"
    )

    diskstats = diff_diskstats(before_ds, after_ds)
    diskstats["queue_depth"]=diskstats["nvme_time_in_queue_ms"]/1000/elapsed_s
    run_dir = save_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    assert diskstats["nvme_write_mib"]>0
    (run_dir / "result.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
    meta = {
        "run_id": run_id,
        "arm": arm_name,
        "ssd_tier": "1ssd",
        "mode": "diagnostic" if expect_bench else "formal",
        "cell": cell["name"],
        "threads": cell["threads"],
        "window": cell["window"],
        "permits": cell["permits"],
        "rep": rep,
        "sample_every": cell["sample_every"],
        "num": cell["num"],
        "elapsed_s": elapsed_s,
        "wait4_cpu_user_ms": ru.ru_utime * 1000.0,
        "wait4_cpu_system_ms": ru.ru_stime * 1000.0,
        "nvme_devices": sorted(devs),
        "diskstats": diskstats,
    }
    if cell["name"].startswith("blocking"):
        meta["blocking"]=[list(map(int,line.split()[1:])) for line in stderr_txt.splitlines() if line.startswith("BLOCKING ")]
        assert len(meta["blocking"])==2
    (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    clean_db_paths()
    return res, diskstats, meta


def extract_formal_row(run_id: str, arm_name: str, cell: dict, rep: int, res: dict, diskstats: dict, process_elapsed_s: float) -> dict:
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
        "arm": arm_name,
        "cell": cell["name"],
        "threads": cell["threads"],
        "window": cell["window"],
        "permits": cell["permits"],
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
    }


def extract_diag_row(run_id: str, arm_name: str, cell: dict, res: dict, diskstats: dict, process_elapsed_s: float) -> dict:
    r = res["result"]
    wp = r.get("wal_pipeline", {})
    sync_count = float(wp.get("sync_count", 0) or 0)
    ops = int(r["ops"])
    occ_sum = float(wp.get("v8_inflight_tickets_event_sampled_occupancy_sum", 0) or 0)
    occ_samples = float(wp.get("v8_inflight_tickets_event_sampled_occupancy_samples", 0) or 0)
    prep_wait_ns = float(wp.get("native_preparation_wait_ns", 0) or 0)
    prep_wait_cnt = int(wp.get("native_preparation_wait_count", 0) or 0)
    credit_wait_ns = wp.get("native_async_credit_wait_ns")
    credit_wait_cnt = wp.get("native_async_credit_wait_count")
    start, end = wp["wal_io_start"], wp["wal_io_end"]
    data_sqes = end["worker_data_sqes_submitted"] - start["worker_data_sqes_submitted"]
    writev_sqes = end["worker_data_writev_sqe_count"] - start["worker_data_writev_sqe_count"]
    return {
        "run_id": run_id,
        "arm": arm_name,
        "cell": cell["name"],
        "threads": cell["threads"],
        "window": cell["window"],
        "permits": cell["permits"],
        "tps": float(r["ops_per_sec"]),
        "bench_s": float(r["measure_elapsed_ms"]) / 1000.0,
        "elapsed_s": float(process_elapsed_s),
        "avg_kv_per_group": (ops / sync_count) if sync_count > 0 else 0.0,
        "inflight_tickets_mean": (occ_sum / occ_samples) if occ_samples > 0 else 0.0,
        "prep_wait_ns": int(prep_wait_ns),
        "prep_wait_count": prep_wait_cnt,
        "prep_wait_per_put_us": (prep_wait_ns / 1000.0 / ops) if ops > 0 else 0.0,
        "credit_wait_ns": int(credit_wait_ns) if credit_wait_ns is not None else "",
        "credit_wait_count": int(credit_wait_cnt) if credit_wait_cnt is not None else "",
        "credit_wait_per_put_us": (float(credit_wait_ns) / 1000.0 / ops) if (credit_wait_ns is not None and ops > 0) else "",
        "data_write_sqes": data_sqes,
        "writev_sqes": writev_sqes,
        "eventfd_writes": wp.get("worker_eventfd_writes", ""),
        "nvme_write_mib": float(diskstats["nvme_write_mib"]),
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
    while not Path("/home/tester/ci-ready").exists(): time.sleep(10)
    _ = setup_and_build()
    cur_mount_src, cur_devs = detect_ssd_devices()
    assert cur_mount_src == "/dev/nvme1n1" and cur_devs == ["nvme1n1"]
    verify_no_ext4lazyinit()
    devs = set(cur_devs)

    formal_rows = []
    diag_rows = []
    errors = []
    diag_cells = [c for c in CELLS if c["name"] in DIAG_CELL_NAMES]
    planned_runs = len(CELLS) * len(ARMS) * REPS + len(diag_cells) * len(ARMS)
    plan = [f"formal_{c['name']}_{a}_rep{r}" for r in range(1,REPS+1) for c in CELLS for a,_ in (ARMS if r%2 else ARMS[::-1])]
    plan += [f"diag_{c['name']}_{a}_rep1" for c in diag_cells for a,_ in ARMS]
    (FINAL_RESULTS/'plan.json').write_text(json.dumps(plan))
    runs_started = 0

    try:
        for rep in range(1, REPS + 1):
            arm_order = ARMS if rep % 2 == 1 else list(reversed(ARMS))
            for cell in CELLS:
                for arm_name, _ in arm_order:
                    run_id = f"formal_{cell['name']}_{arm_name}_rep{rep}"
                    runs_started += 1
                    res, ds, meta = run_one(run_id, arm_name, cell, rep, devs, BIN_DIR / f"write-perf-prod-{arm_name}", False, RUNS_DIR)
                    row = extract_formal_row(run_id, arm_name, cell, rep, res, ds, meta["elapsed_s"])
                    formal_rows.append(row)
                    print(
                        f"[formal] {run_id}: tps={row['tps']:.1f} p99={row['p99_us']:.0f}us "
                        f"p999={row['p999_us']:.0f}us cpu/put={row['cpu_per_put_us']:.2f}us bw={row['ssd_bw_bench_mibs']:.1f}MiB/s",
                        flush=True,
                    )

        for cell in diag_cells:
            for arm_name, _ in ARMS:
                run_id = f"diag_{cell['name']}_{arm_name}_rep1"
                runs_started += 1
                res, ds, meta = run_one(run_id, arm_name, cell, 1, devs, BIN_DIR / f"write-perf-diag-{arm_name}", True, DIAG_DIR)
                row = extract_diag_row(run_id, arm_name, cell, res, ds, meta["elapsed_s"])
                diag_rows.append(row)
                print(
                    f"[diag] {run_id}: tps={row['tps']:.1f} kv/grp={row['avg_kv_per_group']:.2f} "
                    f"tickets_mean={row['inflight_tickets_mean']:.2f} prep_wait/put={row['prep_wait_per_put_us']:.2f}us "
                    f"credit_wait/put={row['credit_wait_per_put_us']}us sqes={row['data_write_sqes']} efd={row['eventfd_writes']}",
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
            arms_summary = {}
            for arm_name, _ in ARMS:
                crows = [r for r in formal_rows if r["cell"] == cname and r["arm"] == arm_name]
                drows = [r for r in diag_rows if r["cell"] == cname and r["arm"] == arm_name]
                if crows:
                    arms_summary[arm_name] = {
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
                        "bytes_per_put_mean": statistics.mean([r["bytes_per_put"] for r in crows]),
                        "diag": drows[0] if drows else None,
                    }
            if arms_summary:
                cell_summaries[cname] = arms_summary
        summary = {
            "complete": (not errors) and (completed_runs == planned_runs),
            "planned_runs": planned_runs,
            "completed_runs": completed_runs,
            "failed_runs": failed_runs,
            "formal_runs": len(formal_rows),
            "diag_runs": len(diag_rows),
            "base_sha": BASE_SHA,
            "fix_b_sha": FIX_B_SHA,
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
