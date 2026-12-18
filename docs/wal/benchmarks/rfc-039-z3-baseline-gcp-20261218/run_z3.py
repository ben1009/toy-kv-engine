#!/usr/bin/env python3
import hashlib
import json
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

WORK_ROOT = Path("/mnt/test-ssd/work")
BUILD_ROOT = Path("/mnt/test-ssd/build")
STAGE_ROOT = Path("/home/tester/stage")
FINAL_RESULTS = STAGE_ROOT / "results"
RUNS_DIR = FINAL_RESULTS / "runs"
SCRIPTS_DIR = FINAL_RESULTS / "scripts"
BIN_DIR = STAGE_ROOT / "bin"
ARCHIVE_PATH = Path("/home/tester/rfc039-z3-baseline-results.tar.gz")
DB_DIR = WORK_ROOT / "db"

CUR_COMMIT = "37258d3c5e98037c887804a862dcd511081f8c8e"
ROCKSDB_TAG = "v11.14.0"
ROCKSDB_COMMIT = "3f56cbf410d680da46af16e6f19ab10da52be2f5"

V8_ENV = {
    "TOYKV_WAL_V8_DURABILITY_MODE": "native_async",
    "TOYKV_WAL_V8_BATCH_ADMISSION_MAX": "1",
    "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "128",
    "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "16",
    "TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT": "1",
    "TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER": "0",
    "TOYKV_WAL_V8_EXTENT_LOOKAHEAD": "1",
    "TOYKV_WAL_V8_EXTENT_WINDOW_KIB": "1024",
}

WORKLOADS = [
    {"name": "point_c32", "kind": "point", "threads": 32, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c128", "kind": "point", "threads": 128, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "batch64_t16", "kind": "batch", "threads": 16, "num": 320000, "batch_size": 64, "sample_every": 1},
]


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
    assert len(devs) == 2, f"Expected 2 NVMe SSD member devices, found {sorted(devs)} (mount={mount_src})"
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
    files = []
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
            files.append({"path": rel, "bytes": sz, "category": cat})
    return {"bytes_by_category": cats, "counts_by_category": counts, "total_bytes": sum(cats.values()), "files": files}


def setup_and_build() -> dict:
    if (
        (BIN_DIR / "write-perf-prod").exists()
        and (BIN_DIR / "rocksdb-bench").exists()
        and (FINAL_RESULTS / "host-metadata.json").exists()
    ):
        print("[build] Reusing staged binaries and host-metadata.json.", flush=True)
        shutil.copy2("/home/tester/run_z3.py", SCRIPTS_DIR / "run_z3.py")
        return json.loads((FINAL_RESULTS / "host-metadata.json").read_text(encoding="utf-8"))

    BUILD_ROOT.mkdir(parents=True, exist_ok=True)
    STAGE_ROOT.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    FINAL_RESULTS.mkdir(parents=True, exist_ok=True)
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    SCRIPTS_DIR.mkdir(parents=True, exist_ok=True)

    run_cmd(["sudo", "apt-get", "update", "-qq"])
    run_cmd(["sudo", "apt-get", "install", "-y", "-qq", "cmake", "ninja-build", "g++", "pkg-config", "mdadm"])

    cargo_env = os.environ.copy()
    cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"
    run_cmd(["rustup", "toolchain", "install", "nightly-2026-12-01", "--profile", "minimal"], env=cargo_env)

    repo_cur = BUILD_ROOT / "repo-cur"
    rocks_dir = BUILD_ROOT / "rocksdb"

    if not repo_cur.exists():
        run_cmd(["git", "clone", "https://github.com/ben1009/toy-kv-engine.git", str(repo_cur)])
    run_cmd(["git", "fetch", "origin", CUR_COMMIT], cwd=repo_cur)
    run_cmd(["git", "checkout", "--force", CUR_COMMIT], cwd=repo_cur)

    if not rocks_dir.exists():
        run_cmd(["git", "clone", "--depth", "1", "--branch", ROCKSDB_TAG, "https://github.com/facebook/rocksdb.git", str(rocks_dir)])
    rocks_sha = run_cmd(["git", "rev-parse", "HEAD"], cwd=rocks_dir, capture=True).stdout.strip()
    assert rocks_sha == ROCKSDB_COMMIT, f"RocksDB SHA mismatch: {rocks_sha}"

    print("[build] Building ToyKV write-perf (non-bench release)...", flush=True)
    run_cmd(
        ["cargo", "+nightly-2026-12-01", "build", "--release", "--no-default-features", "--package", "kv-engine", "--bin", "write-perf"],
        cwd=repo_cur,
        env=cargo_env,
    )
    shutil.copy2(repo_cur / "target/release/write-perf", BIN_DIR / "write-perf-prod")

    print("[build] Building RocksDB v11.14.0...", flush=True)
    rocks_build = rocks_dir / "build"
    run_cmd([
        "cmake", "-S", str(rocks_dir), "-B", str(rocks_build), "-GNinja",
        "-DCMAKE_BUILD_TYPE=Release", "-DPORTABLE=1", "-DROCKSDB_BUILD_SHARED=OFF",
        "-DWITH_TESTS=OFF", "-DWITH_BENCHMARK_TOOLS=OFF", "-DWITH_TOOLS=OFF",
        "-DWITH_GFLAGS=OFF", "-DWITH_SNAPPY=OFF", "-DWITH_LZ4=OFF", "-DWITH_ZSTD=OFF",
        "-DWITH_ZLIB=OFF", "-DWITH_BZ2=OFF", "-DUSE_RTTI=1",
    ])
    run_cmd(["cmake", "--build", str(rocks_build), "--target", "rocksdb", "-j", "16"])
    run_cmd([
        "g++", "-O3", "-std=c++20",
        f"-I{rocks_dir / 'include'}",
        "/home/tester/rocksdb_bench_v2.cpp",
        str(rocks_build / "librocksdb.a"),
        "-lpthread", "-ldl",
        "-o", str(BIN_DIR / "rocksdb-bench"),
    ])

    mount_src, devs = detect_ssd_devices()
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    clean_db_paths()
    DB_DIR.mkdir(parents=True, exist_ok=True)
    opts_dump = FINAL_RESULTS / "rocksdb_effective_options_512m.txt"
    run_cmd([
        str(BIN_DIR / "rocksdb-bench"),
        "--path", str(DB_DIR), "--mode", "point", "--threads", "1", "--num", "10",
        "--value-size", "1024", "--write-buffer-size-mib", "512",
        "--latency-sample-every", "10", "--dump-options", str(opts_dump),
    ], capture=True)
    clean_db_paths()

    shutil.copy2("/home/tester/run_z3.py", SCRIPTS_DIR / "run_z3.py")
    shutil.copy2("/home/tester/rocksdb_bench_v2.cpp", SCRIPTS_DIR / "rocksdb_bench_v2.cpp")

    meta = {
        "cur_commit": CUR_COMMIT,
        "rocksdb_tag": ROCKSDB_TAG,
        "rocksdb_commit": rocks_sha,
        "initial_mount_source": mount_src,
        "nvme_member_devices": devs,
        "v8_env": V8_ENV,
        "uname": run_cmd(["uname", "-a"], capture=True).stdout.strip(),
        "lscpu": run_cmd(["lscpu"], capture=True).stdout,
        "rustc_cur": run_cmd(["rustup", "run", "nightly-2026-12-01", "rustc", "--version"], env=cargo_env, capture=True).stdout.strip(),
        "gpp_version": run_cmd(["g++", "--version"], capture=True).stdout.splitlines()[0],
    }
    (FINAL_RESULTS / "host-metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

    # Remove build dir before reformatting /mnt/test-ssd
    shutil.rmtree(BUILD_ROOT)
    return meta


def format_2ssd_clean(mount_src: str, devs: list[str]) -> set[str]:
    print(f"[storage] Clean-formatting 2ssd ({mount_src}) with lazy_itable_init=0,lazy_journal_init=0...", flush=True)
    run_cmd(["sudo", "umount", "/mnt/test-ssd"])
    run_cmd(
        ["sudo", "mkfs.ext4", "-F", "-q", "-E", "lazy_itable_init=0,lazy_journal_init=0", mount_src],
        timeout=600,
    )
    run_cmd(["sudo", "mount", mount_src, "/mnt/test-ssd"])
    run_cmd(["sudo", "chown", "tester:tester", "/mnt/test-ssd"])
    verify_no_ext4lazyinit()
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    print(f"[storage] 2ssd ready ({devs}), ext4lazyinit absent.", flush=True)
    return set(devs)


def switch_to_1ssd(mount_src: str, devs: list[str]) -> set[str]:
    dev0 = devs[0]
    dev0_path = f"/dev/{dev0}"
    print(f"[storage] Switching from {mount_src} to 1ssd ({dev0_path}) with lazy_itable_init=0,lazy_journal_init=0...", flush=True)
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


def build_cmd_and_env(arm: str, w: dict) -> tuple[list[str], dict[str, str]]:
    env = os.environ.copy()
    env.pop("TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS", None)
    env.pop("TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS", None)

    num_str = str(w["num"])
    threads_str = str(w["threads"])
    samp_str = str(w["sample_every"])

    if arm == "v8_512m":
        env.update(V8_ENV)
        wl = "wal_async_point" if w["kind"] == "point" else "wal_batch_concurrent"
        cmd = [
            "taskset", "-c", "0-15", str(BIN_DIR / "write-perf-prod"),
            "--path", str(DB_DIR), "--bench", wl, "--threads", threads_str,
            "--tokio-threads", "8", "--pitr-format", "v8", "--wal", "--pitr",
            "--wal-io-mode", "parallel", "--compaction", "none",
            "--target-sst-size", "536870912", "--memtable-limit", "4",
            "--value-size", "1024", "--num", num_str,
            "--latency-sample-every", samp_str, "--output", "json", "--no-cleanup",
        ]
        if w["batch_size"] is not None:
            cmd.extend(["--wal-batch-size", str(w["batch_size"])])
        return cmd, env

    if arm == "rocksdb_512m":
        cmd = [
            "taskset", "-c", "0-15", str(BIN_DIR / "rocksdb-bench"),
            "--path", str(DB_DIR), "--mode", w["kind"], "--threads", threads_str,
            "--num", num_str, "--value-size", "1024",
            "--write-buffer-size-mib", "512",
            "--latency-sample-every", samp_str,
        ]
        if w["batch_size"] is not None:
            cmd.extend(["--batch-size", str(w["batch_size"])])
        return cmd, env

    raise ValueError(f"Unknown arm: {arm}")


def run_one(run_id: str, ssd_tier: str, w: dict, arm: str, rep: int, devs: set[str], save_artifacts: bool = True) -> dict:
    clean_db_paths()
    DB_DIR.mkdir(parents=True, exist_ok=True)

    cmd, env = build_cmd_and_env(arm, w)
    before_ds = read_nvme_diskstats(devs)
    t0 = time.monotonic()
    proc = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    _, status, ru = os.wait4(proc.pid, 0)
    elapsed_s = time.monotonic() - t0
    after_ds = read_nvme_diskstats(devs)

    stdout_txt = proc.stdout.read().decode("utf-8", errors="replace")
    stderr_txt = proc.stderr.read().decode("utf-8", errors="replace")
    proc.stdout.close()
    proc.stderr.close()

    exit_code = os.waitstatus_to_exitcode(status)
    if exit_code != 0:
        raise RuntimeError(f"{run_id} failed exit={exit_code}\nstderr:\n{stderr_txt}\nstdout:\n{stdout_txt}")

    parsed = json.loads(stdout_txt)
    res = parsed[0] if isinstance(parsed, list) else parsed
    assert int(res["result"]["ops"]) == int(w["num"]), f"{run_id}: ops mismatch"

    on_disk = inspect_on_disk_files()
    if arm == "v8_512m":
        assert res["params"]["wal_runtime_counters_available"] is False, f"{run_id}: expected non-bench build"
        assert on_disk["counts_by_category"]["sst"] == 0, f"{run_id}: unexpected sst_cnt={on_disk['counts_by_category']['sst']}"
    else:
        flush_cnt = int(res.get("result", {}).get("flush_count", -1))
        assert flush_cnt == 0, f"{run_id}: unexpected RocksDB flush_count={flush_cnt}"
        assert on_disk["counts_by_category"]["sst"] == 0, f"{run_id}: unexpected RocksDB sst_cnt={on_disk['counts_by_category']['sst']}"

    if save_artifacts:
        run_dir = RUNS_DIR / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        (run_dir / "result.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
        meta = {
            "run_id": run_id,
            "ssd_tier": ssd_tier,
            "mode": "formal",
            "workload": w["name"],
            "kind": w["kind"],
            "arm": arm,
            "rep": rep,
            "threads": w["threads"],
            "batch_size": w["batch_size"],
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


def run_warmup(ssd_tier: str, devs: set[str]):
    warm_w = {"name": "warmup_c8", "kind": "point", "threads": 8, "num": 10000, "batch_size": None, "sample_every": 10}
    print(f"[warmup {ssd_tier}] Running V8 & RocksDB warmup...", flush=True)
    run_one(f"warm_{ssd_tier}_v8", ssd_tier, warm_w, "v8_512m", 0, devs, save_artifacts=False)
    run_one(f"warm_{ssd_tier}_rdb", ssd_tier, warm_w, "rocksdb_512m", 0, devs, save_artifacts=False)


def main():
    meta = setup_and_build()
    mount_src = meta["initial_mount_source"]
    devs_list = meta["nvme_member_devices"]

    plan = []
    runs_started = 0
    errors = []

    try:
        # Tier 1: 2ssd (18 formal runs)
        devs_2 = format_2ssd_clean(mount_src, devs_list)
        run_warmup("2ssd", devs_2)

        arms = ["v8_512m", "rocksdb_512m"]
        tier2_items = []
        for w in WORKLOADS:
            for rep in range(3):
                rot = arms[rep % 2:] + arms[:rep % 2]
                for arm in rot:
                    rid = f"z3_2ssd_{w['name']}_{arm}_rep{rep}"
                    tier2_items.append((rid, w, arm, rep))
                    plan.append({"run_id": rid, "ssd_tier": "2ssd", "workload": w["name"], "arm": arm, "rep": rep})

        for idx, (rid, w, arm, rep) in enumerate(tier2_items):
            runs_started += 1
            print(f"[2ssd {idx + 1}/18] {rid}", flush=True)
            run_one(rid, "2ssd", w, arm, rep, devs_2, save_artifacts=True)

        run_cmd(["tar", "-czf", "/home/tester/ckpt-2ssd.tar.gz", "-C", str(STAGE_ROOT), "results"])
        print("[ckpt] Saved /home/tester/ckpt-2ssd.tar.gz", flush=True)

        # Tier 2: 1ssd (18 formal runs)
        devs_1 = switch_to_1ssd(mount_src, devs_list)
        run_warmup("1ssd", devs_1)

        tier1_items = []
        for w in WORKLOADS:
            for rep in range(3):
                rot = arms[rep % 2:] + arms[:rep % 2]
                for arm in rot:
                    rid = f"z3_1ssd_{w['name']}_{arm}_rep{rep}"
                    tier1_items.append((rid, w, arm, rep))
                    plan.append({"run_id": rid, "ssd_tier": "1ssd", "workload": w["name"], "arm": arm, "rep": rep})

        for idx, (rid, w, arm, rep) in enumerate(tier1_items):
            runs_started += 1
            print(f"[1ssd {idx + 1}/18] {rid}", flush=True)
            run_one(rid, "1ssd", w, arm, rep, devs_1, save_artifacts=True)

    except Exception as exc:
        errors.append(str(exc))
        raise
    finally:
        FINAL_RESULTS.mkdir(parents=True, exist_ok=True)
        (FINAL_RESULTS / "plan.json").write_text(json.dumps(plan, indent=2), encoding="utf-8")
        completed = len(list(RUNS_DIR.glob("*_rep*"))) if RUNS_DIR.exists() else 0
        summary = {
            "complete": len(errors) == 0 and completed == 36,
            "planned_runs": 36,
            "completed_runs": completed,
            "failed_runs": 36 - completed,
            "cur_commit": CUR_COMMIT,
            "rocksdb_tag": ROCKSDB_TAG,
            "rocksdb_commit": ROCKSDB_COMMIT,
        }
        (FINAL_RESULTS / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        (FINAL_RESULTS / "remote-exit.json").write_text(
            json.dumps({"failed": len(errors) > 0, "runs_started": runs_started, "errors": errors}, indent=2),
            encoding="utf-8",
        )

    run_cmd(["tar", "-czf", str(ARCHIVE_PATH), "-C", str(STAGE_ROOT), "results"])
    sha = hashlib.sha256(ARCHIVE_PATH.read_bytes()).hexdigest()
    Path(f"{ARCHIVE_PATH}.sha256").write_text(f"{sha}  {ARCHIVE_PATH.name}\n", encoding="utf-8")
    print(f"DONE 36/36 sha256={sha}", flush=True)


if __name__ == "__main__":
    main()
