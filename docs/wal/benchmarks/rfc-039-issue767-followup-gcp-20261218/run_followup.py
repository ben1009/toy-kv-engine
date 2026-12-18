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
STAGE_ROOT = Path("/home/tester/stage")
RESULTS_ROOT = Path("/mnt/test-ssd/results/issue767-followup")
FINAL_RESULTS = STAGE_ROOT / "results"
ARCHIVE_PATH = Path("/home/tester/rfc039-issue767-followup-results.tar.gz")
DB_DIR = WORK_ROOT / "db"
BIN_DIR = STAGE_ROOT / "bin"

CUR_COMMIT = "109529f5716f749ab38142bf01d8a3e5d690d7d1"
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

PART_A_WORKLOADS = [
    {"name": "point_c1", "kind": "point", "threads": 1, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c8", "kind": "point", "threads": 8, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c16", "kind": "point", "threads": 16, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c32", "kind": "point", "threads": 32, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c128", "kind": "point", "threads": 128, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "batch16_t16", "kind": "batch", "threads": 16, "num": 320000, "batch_size": 16, "sample_every": 10},
    {"name": "batch64_t16", "kind": "batch", "threads": 16, "num": 320000, "batch_size": 64, "sample_every": 1},
]

PART_C_WORKLOADS = [
    {"name": "point_c16", "kind": "point", "threads": 16, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c32", "kind": "point", "threads": 32, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c128", "kind": "point", "threads": 128, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "batch64_t16", "kind": "batch", "threads": 16, "num": 320000, "batch_size": 64, "sample_every": 1},
]


def run_cmd(cmd, cwd=None, env=None, capture=False):
    return subprocess.run(cmd, cwd=cwd, env=env, check=True, text=True, capture_output=capture)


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
    assert len(devs) == 4, f"Expected 4 NVMe SSD member devices, found {sorted(devs)} (mount={mount_src})"
    return mount_src, sorted(devs)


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
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    STAGE_ROOT.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    RESULTS_ROOT.mkdir(parents=True, exist_ok=True)

    run_cmd(["sudo", "apt-get", "update", "-qq"])
    run_cmd(["sudo", "apt-get", "install", "-y", "-qq", "cmake", "ninja-build", "g++", "pkg-config", "mdadm"])

    cargo_env = os.environ.copy()
    cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"
    run_cmd(["rustup", "toolchain", "install", "nightly-2026-12-01", "--profile", "minimal"], env=cargo_env)

    repo_cur = WORK_ROOT / "repo-cur"
    rocks_dir = WORK_ROOT / "rocksdb"

    if not repo_cur.exists():
        run_cmd(["git", "clone", "https://github.com/ben1009/toy-kv-engine.git", str(repo_cur)])
    run_cmd(["git", "fetch", "origin", CUR_COMMIT], cwd=repo_cur)
    run_cmd(["git", "checkout", "--force", CUR_COMMIT], cwd=repo_cur)

    if not rocks_dir.exists():
        run_cmd(["git", "clone", "--depth", "1", "--branch", ROCKSDB_TAG, "https://github.com/facebook/rocksdb.git", str(rocks_dir)])
    rocks_sha = run_cmd(["git", "rev-parse", "HEAD"], cwd=rocks_dir, capture=True).stdout.strip()
    assert rocks_sha == ROCKSDB_COMMIT, f"RocksDB SHA mismatch: {rocks_sha}"

    run_cmd(["cargo", "build", "--release", "--no-default-features", "--bin", "write-perf"], cwd=repo_cur, env=cargo_env)
    shutil.copy2(repo_cur / "target/release/write-perf", BIN_DIR / "write-perf-prod")

    run_cmd(["cargo", "build", "--release", "--features", "bench", "--bin", "write-perf"], cwd=repo_cur, env=cargo_env)
    shutil.copy2(repo_cur / "target/release/write-perf", BIN_DIR / "write-perf-diag")

    rocks_build = rocks_dir / "build"
    run_cmd([
        "cmake", "-S", str(rocks_dir), "-B", str(rocks_build), "-GNinja",
        "-DCMAKE_BUILD_TYPE=Release", "-DPORTABLE=1", "-DROCKSDB_BUILD_SHARED=OFF",
        "-DWITH_TESTS=OFF", "-DWITH_BENCHMARK_TOOLS=OFF", "-DWITH_TOOLS=OFF",
        "-DWITH_GFLAGS=OFF", "-DWITH_SNAPPY=OFF", "-DWITH_LZ4=OFF", "-DWITH_ZSTD=OFF",
        "-DWITH_ZLIB=OFF", "-DWITH_BZ2=OFF", "-DUSE_RTTI=1",
    ])
    run_cmd(["cmake", "--build", str(rocks_build), "--target", "rocksdb", "-j", "24"])
    run_cmd([
        "g++", "-O3", "-std=c++20",
        f"-I{rocks_dir / 'include'}",
        str(WORK_ROOT / "rocksdb_bench_v2.cpp"),
        str(rocks_build / "librocksdb.a"),
        "-lpthread", "-ldl",
        "-o", str(BIN_DIR / "rocksdb-bench"),
    ])

    mount_src, devs = detect_ssd_devices()
    clean_db_paths()
    DB_DIR.mkdir(parents=True, exist_ok=True)
    opts_dump = RESULTS_ROOT / "rocksdb_effective_options_512m.txt"
    run_cmd([
        str(BIN_DIR / "rocksdb-bench"),
        "--path", str(DB_DIR), "--mode", "point", "--threads", "1", "--num", "10",
        "--value-size", "1024", "--write-buffer-size-mib", "512",
        "--latency-sample-every", "10", "--dump-options", str(opts_dump),
    ], capture=True)
    clean_db_paths()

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
    (RESULTS_ROOT / "host-metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


def build_cmd_and_env(arm: str, w: dict, bin_path: Path, target_sst_bytes: int, memtable_limit: int, no_cleanup: bool) -> tuple[list[str], dict[str, str]]:
    env = os.environ.copy()
    env.pop("TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS", None)
    env.pop("TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS", None)

    num_str = str(w["num"])
    thr_str = str(w["threads"])
    samp_str = str(w["sample_every"])

    if arm.startswith("v8"):
        env.update(V8_ENV)
        wl = "wal_async_point" if w["kind"] == "point" else "wal_batch_concurrent"
        cmd = [
            "taskset", "-c", "0-15", str(bin_path),
            "--path", str(DB_DIR), "--bench", wl, "--threads", thr_str,
            "--tokio-threads", "8", "--pitr-format", "v8", "--wal", "--pitr",
            "--wal-io-mode", "parallel", "--compaction", "none",
            "--target-sst-size", str(target_sst_bytes), "--memtable-limit", str(memtable_limit),
            "--value-size", "1024", "--num", num_str,
            "--latency-sample-every", samp_str, "--output", "json",
        ]
        if no_cleanup:
            cmd.append("--no-cleanup")
        if w["batch_size"] is not None:
            cmd.extend(["--wal-batch-size", str(w["batch_size"])])
        return cmd, env

    if arm.startswith("v4"):
        wl = "wal_concurrent" if w["kind"] == "point" else "wal_batch_concurrent"
        cmd = [
            "taskset", "-c", "0-15", str(bin_path),
            "--path", str(DB_DIR), "--bench", wl, "--threads", thr_str,
            "--wal", "--wal-io-mode", "parallel", "--compaction", "none",
            "--target-sst-size", str(target_sst_bytes), "--memtable-limit", str(memtable_limit),
            "--value-size", "1024", "--num", num_str,
            "--latency-sample-every", samp_str, "--output", "json",
        ]
        if no_cleanup:
            cmd.append("--no-cleanup")
        if w["batch_size"] is not None:
            cmd.extend(["--wal-batch-size", str(w["batch_size"])])
        return cmd, env

    if arm.startswith("rocksdb"):
        cmd = [
            "taskset", "-c", "0-15", str(BIN_DIR / "rocksdb-bench"),
            "--path", str(DB_DIR), "--mode", w["kind"], "--threads", thr_str,
            "--num", num_str, "--value-size", "1024",
            "--write-buffer-size-mib", "512",
            "--latency-sample-every", samp_str,
        ]
        if w["batch_size"] is not None:
            cmd.extend(["--batch-size", str(w["batch_size"])])
        return cmd, env

    raise ValueError(f"Unknown arm: {arm}")


def run_one(
    run_id: str,
    part: str,
    ssd_tier: str,
    w: dict,
    arm: str,
    rep: int,
    devs: set[str],
    bin_path: Path,
    target_sst_bytes: int,
    memtable_limit: int,
    no_cleanup: bool,
    save_artifacts: bool = True,
    expect_bench_counters: bool = False,
) -> dict:
    clean_db_paths()
    DB_DIR.mkdir(parents=True, exist_ok=True)

    cmd, env = build_cmd_and_env(arm, w, bin_path, target_sst_bytes, memtable_limit, no_cleanup)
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
    if not arm.startswith("rocksdb"):
        assert res["params"]["wal_runtime_counters_available"] is expect_bench_counters, (
            f"{run_id}: wal_runtime_counters_available != {expect_bench_counters}"
        )

    on_disk = inspect_on_disk_files() if (no_cleanup or arm.startswith("rocksdb")) else None

    if save_artifacts:
        run_dir = RESULTS_ROOT / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        (run_dir / "result.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
        meta = {
            "run_id": run_id,
            "part": part,
            "ssd_tier": ssd_tier,
            "mode": "diagnostic" if expect_bench_counters else "formal",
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


def reconfigure_ssd_tier(target_tier: str, current_mount_src: str) -> tuple[str, set[str]]:
    run_cmd(["sudo", "umount", "/mnt/test-ssd"])
    if current_mount_src.startswith("/dev/md"):
        run_cmd(["sudo", "mdadm", "--stop", current_mount_src])

    if target_tier == "2ssd":
        run_cmd([
            "sudo", "mdadm", "--create", "/dev/md2", "--level=0",
            "--raid-devices=2", "--force", "/dev/nvme0n1", "/dev/nvme1n1",
        ])
        run_cmd(["sudo", "mkfs.ext4", "-F", "-q", "/dev/md2"])
        run_cmd(["sudo", "mount", "/dev/md2", "/mnt/test-ssd"])
        run_cmd(["sudo", "chown", "tester:tester", "/mnt/test-ssd"])
        return "/dev/md2", {"nvme0n1", "nvme1n1"}

    if target_tier == "1ssd":
        run_cmd(["sudo", "wipefs", "-af", "/dev/nvme0n1"])
        run_cmd(["sudo", "mkfs.ext4", "-F", "-q", "/dev/nvme0n1"])
        run_cmd(["sudo", "mount", "/dev/nvme0n1", "/mnt/test-ssd"])
        run_cmd(["sudo", "chown", "tester:tester", "/mnt/test-ssd"])
        return "/dev/nvme0n1", {"nvme0n1"}

    raise ValueError(f"Unsupported tier: {target_tier}")


def main():
    meta = setup_and_build()
    devs_4 = set(meta["nvme_member_devices"])
    mount_src = meta["initial_mount_source"]
    prod_bin = BIN_DIR / "write-perf-prod"
    diag_bin = BIN_DIR / "write-perf-diag"

    warm_w = {"name": "warmup_c8", "kind": "point", "threads": 8, "num": 10000, "batch_size": None, "sample_every": 10}
    run_one("warm_v8", "warmup", "4ssd", warm_w, "v8_512m", 0, devs_4, prod_bin, 536870912, 4, False, save_artifacts=False)
    run_one("warm_rdb", "warmup", "4ssd", warm_w, "rocksdb_512m", 0, devs_4, prod_bin, 536870912, 4, False, save_artifacts=False)

    plan = []
    runs_started = 0
    errors = []

    try:
        # Part A: 70 runs
        part_a_arms = ["v8_512m", "rocksdb_512m"]
        part_a_items = []
        for w in PART_A_WORKLOADS:
            for rep in range(5):
                rot = part_a_arms[rep % 2:] + part_a_arms[:rep % 2]
                for arm in rot:
                    rid = f"partA_{w['name']}_{arm}_rep{rep}"
                    part_a_items.append((rid, w, arm, rep))
                    plan.append({"run_id": rid, "part": "A", "ssd_tier": "4ssd", "workload": w["name"], "arm": arm, "rep": rep})

        for idx, (rid, w, arm, rep) in enumerate(part_a_items):
            runs_started += 1
            print(f"[Part A {idx + 1}/70] {rid}", flush=True)
            run_one(rid, "A", "4ssd", w, arm, rep, devs_4, prod_bin, 536870912, 4, True, True, False)

        run_cmd(["tar", "-czf", "/home/tester/ckpt-partA.tar.gz", "-C", str(RESULTS_ROOT.parent), RESULTS_ROOT.name])

        # Part B: 16 diagnostic runs
        part_b_items = []
        for cfg_name, arm, sst_sz, mlim in (
            ("1m", "v8_1m", 1048576, 2),
            ("512m", "v8_512m", 536870912, 4),
        ):
            for wl_name, kind, thr, num, bs in (
                ("point_c1", "point", 1, 100000, None),
                ("point_c8", "point", 8, 100000, None),
                ("point_c32", "point", 32, 100000, None),
                ("point_c128", "point", 128, 100000, None),
                ("point_c128", "point", 128, 100000, None),
                ("batch16_t16", "batch", 16, 320000, 16),
                ("batch64_t16", "batch", 16, 320000, 64),
            ):
                rep = 1 if (wl_name == "point_c128" and any(x[0].startswith(f"partB_{wl_name}_{arm}_rep0") for x in part_b_items)) else 0
                rid = f"partB_{wl_name}_{arm}_rep{rep}"
                w = {"name": wl_name, "kind": kind, "threads": thr, "num": num, "batch_size": bs, "sample_every": 10}
                part_b_items.append((rid, w, arm, rep, sst_sz, mlim))
                plan.append({"run_id": rid, "part": "B", "ssd_tier": "4ssd", "workload": wl_name, "arm": arm, "rep": rep})

        for wl_name, kind, thr, num, bs in (
            ("point_c128", "point", 128, 100000, None),
            ("batch64_t16", "batch", 16, 320000, 64),
        ):
            rid = f"partB_{wl_name}_v4_1m_rep0"
            w = {"name": wl_name, "kind": kind, "threads": thr, "num": num, "batch_size": bs, "sample_every": 10}
            part_b_items.append((rid, w, "v4_1m", 0, 1048576, 2))
            plan.append({"run_id": rid, "part": "B", "ssd_tier": "4ssd", "workload": wl_name, "arm": "v4_1m", "rep": 0})

        for idx, (rid, w, arm, rep, sst_sz, mlim) in enumerate(part_b_items):
            runs_started += 1
            print(f"[Part B {idx + 1}/16] {rid}", flush=True)
            run_one(rid, "B", "4ssd", w, arm, rep, devs_4, diag_bin, sst_sz, mlim, True, True, True)

        run_cmd(["tar", "-czf", "/home/tester/ckpt-partAB.tar.gz", "-C", str(RESULTS_ROOT.parent), RESULTS_ROOT.name])

        # Part C: 1 / 2 / 4 SSD scaling (4ssd -> 2ssd -> 1ssd), 20 runs each = 60 runs
        if FINAL_RESULTS.exists():
            shutil.rmtree(FINAL_RESULTS)
        shutil.copytree(RESULTS_ROOT, FINAL_RESULTS)

        tiers = [("4ssd", devs_4), ("2ssd", None), ("1ssd", None)]
        for tier_name, tier_devs in tiers:
            if tier_name != "4ssd":
                mount_src, tier_devs = reconfigure_ssd_tier(tier_name, mount_src)
                RESULTS_ROOT.mkdir(parents=True, exist_ok=True)
            tier_items = []
            for w in PART_C_WORKLOADS:
                for rep in range(5):
                    rid = f"partC_{tier_name}_{w['name']}_v8_512m_rep{rep}"
                    tier_items.append((rid, w, rep))
                    plan.append({"run_id": rid, "part": "C", "ssd_tier": tier_name, "workload": w["name"], "arm": "v8_512m", "rep": rep})
            for idx, (rid, w, rep) in enumerate(tier_items):
                runs_started += 1
                print(f"[Part C {tier_name} {idx + 1}/20] {rid}", flush=True)
                run_one(rid, "C", tier_name, w, "v8_512m", rep, tier_devs, prod_bin, 536870912, 4, False, True, False)
                shutil.copytree(RESULTS_ROOT / rid, FINAL_RESULTS / rid)

    except Exception as exc:
        errors.append(str(exc))
        raise
    finally:
        if not FINAL_RESULTS.exists() and RESULTS_ROOT.exists():
            shutil.copytree(RESULTS_ROOT, FINAL_RESULTS)
        FINAL_RESULTS.mkdir(parents=True, exist_ok=True)
        (FINAL_RESULTS / "plan.json").write_text(json.dumps(plan, indent=2), encoding="utf-8")
        completed = len(list(FINAL_RESULTS.glob("*_rep*")))
        summary = {
            "complete": len(errors) == 0 and completed == len(plan),
            "planned_runs": len(plan),
            "completed_runs": completed,
            "failed_runs": len(plan) - completed,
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
    print(f"DONE {len(plan)}/{len(plan)} sha256={sha}", flush=True)


if __name__ == "__main__":
    main()
