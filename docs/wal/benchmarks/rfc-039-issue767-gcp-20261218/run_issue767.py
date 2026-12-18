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
RESULTS_ROOT = Path("/mnt/test-ssd/results/issue767")
ARCHIVE_PATH = Path("/mnt/test-ssd/results/rfc039-issue767-results.tar.gz")
POINT_CKPT_PATH = Path("/mnt/test-ssd/results/rfc039-issue767-point100.tar.gz")
DB_DIR = WORK_ROOT / "db"
BIN_DIR = WORK_ROOT / "bin"

CUR_COMMIT = "ba5b4da2520b857657ed3cf1ef1729ec63d233ef"
PRE_COMMIT = "2f556ccb353cf0754162420b9200f8411bd8aefd"
ROCKSDB_TAG = "v11.14.0"
ROCKSDB_COMMIT = "3f56cbf410d680da46af16e6f19ab10da52be2f5"

ARMS = ["armA_pre_pitr", "armB_v4", "armC_v8", "armD_rocksdb"]

POINT_WORKLOADS = [
    {"name": f"point_c{t}", "kind": "point", "threads": t, "num": 100000, "batch_size": None}
    for t in (1, 8, 16, 32, 128)
]
BATCH_WORKLOADS = [
    {"name": f"batch{b}_t16", "kind": "batch", "threads": 16, "num": 320000, "batch_size": b}
    for b in (16, 64)
]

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


def run_cmd(cmd, cwd=None, env=None, capture=False):
    return subprocess.run(cmd, cwd=cwd, env=env, check=True, text=True, capture_output=capture)


def detect_ssd_devices() -> list[str]:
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
    if not devs:
        lsblk_out = run_cmd(["lsblk", "-ndo", "NAME,TYPE"], capture=True).stdout
        for line in lsblk_out.splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[0].startswith("nvme") and parts[1] == "disk":
                devs.add(parts[0])
    assert len(devs) == 4, f"Expected 4 NVMe SSD member devices, found {sorted(devs)} (mount={mount_src})"
    return sorted(devs)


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


def setup_and_build() -> dict:
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    RESULTS_ROOT.mkdir(parents=True, exist_ok=True)

    run_cmd(["sudo", "apt-get", "update", "-qq"])
    run_cmd(["sudo", "apt-get", "install", "-y", "-qq", "cmake", "ninja-build", "g++", "pkg-config"])

    cargo_env = os.environ.copy()
    cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"

    run_cmd(["rustup", "toolchain", "install", "nightly-2026-08-20", "--profile", "minimal"], env=cargo_env)
    run_cmd(["rustup", "toolchain", "install", "nightly-2026-12-01", "--profile", "minimal"], env=cargo_env)

    repo_cur = WORK_ROOT / "repo-cur"
    repo_pre = WORK_ROOT / "repo-pre"
    rocks_dir = WORK_ROOT / "rocksdb"

    if not repo_cur.exists():
        run_cmd(["git", "clone", "https://github.com/ben1009/toy-kv-engine.git", str(repo_cur)])
    run_cmd(["git", "fetch", "origin", CUR_COMMIT], cwd=repo_cur)
    run_cmd(["git", "checkout", "--force", CUR_COMMIT], cwd=repo_cur)

    if not repo_pre.exists():
        run_cmd(["git", "clone", str(repo_cur), str(repo_pre)])
        run_cmd(["git", "remote", "set-url", "origin", "https://github.com/ben1009/toy-kv-engine.git"], cwd=repo_pre)
    run_cmd(["git", "fetch", "origin", PRE_COMMIT], cwd=repo_pre)
    run_cmd(["git", "checkout", "--force", PRE_COMMIT], cwd=repo_pre)
    run_cmd(["git", "reset", "--hard", PRE_COMMIT], cwd=repo_pre)

    run_cmd(["python3", str(WORK_ROOT / "patch_pre_pitr.py"), str(repo_pre / "kv-engine/src/bin/write-perf.rs")])
    patch_diff = run_cmd(
        ["git", "diff", "--no-ext-diff", "--no-textconv", "--full-index", "--binary"],
        cwd=repo_pre,
        capture=True,
    ).stdout
    patch_path = RESULTS_ROOT / "pre_pitr_harness.patch"
    patch_path.write_text(patch_diff, encoding="utf-8")
    patch_sha = hashlib.sha256(patch_diff.encode("utf-8")).hexdigest()

    if not rocks_dir.exists():
        run_cmd(["git", "clone", "--depth", "1", "--branch", ROCKSDB_TAG, "https://github.com/facebook/rocksdb.git", str(rocks_dir)])
    rocks_sha = run_cmd(["git", "rev-parse", "HEAD"], cwd=rocks_dir, capture=True).stdout.strip()
    assert rocks_sha == ROCKSDB_COMMIT, f"RocksDB SHA mismatch: {rocks_sha} != {ROCKSDB_COMMIT}"

    run_cmd(
        ["cargo", "build", "--release", "--no-default-features", "--bin", "write-perf"],
        cwd=repo_cur,
        env=cargo_env,
    )
    shutil.copy2(repo_cur / "target/release/write-perf", BIN_DIR / "write-perf-prod")

    run_cmd(
        ["cargo", "build", "--release", "--no-default-features", "--bin", "write-perf"],
        cwd=repo_pre,
        env=cargo_env,
    )
    shutil.copy2(repo_pre / "target/release/write-perf", BIN_DIR / "write-perf-pre-pitr")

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
        str(WORK_ROOT / "rocksdb_bench.cpp"),
        str(rocks_build / "librocksdb.a"),
        "-lpthread", "-ldl",
        "-o", str(BIN_DIR / "rocksdb-bench"),
    ])

    devs = detect_ssd_devices()
    opts_dump = RESULTS_ROOT / "rocksdb_effective_options.txt"
    if DB_DIR.exists():
        shutil.rmtree(DB_DIR)
    DB_DIR.mkdir(parents=True, exist_ok=True)
    run_cmd([
        str(BIN_DIR / "rocksdb-bench"),
        "--path", str(DB_DIR), "--mode", "point", "--threads", "1", "--num", "10",
        "--value-size", "1024", "--latency-sample-every", "10", "--dump-options", str(opts_dump),
    ], capture=True)
    shutil.rmtree(DB_DIR)

    meta = {
        "cur_commit": CUR_COMMIT,
        "pre_commit": PRE_COMMIT,
        "pre_pitr_patch_sha256": patch_sha,
        "rocksdb_tag": ROCKSDB_TAG,
        "rocksdb_commit": rocks_sha,
        "nvme_member_devices": devs,
        "v8_env": V8_ENV,
        "uname": run_cmd(["uname", "-a"], capture=True).stdout.strip(),
        "lscpu": run_cmd(["lscpu"], capture=True).stdout,
        "lsblk": run_cmd(["lsblk", "-o", "NAME,SIZE,TYPE,FSTYPE,MOUNTPOINT"], capture=True).stdout,
        "rustc_cur": run_cmd(["rustup", "run", "nightly-2026-12-01", "rustc", "--version"], env=cargo_env, capture=True).stdout.strip(),
        "rustc_pre": run_cmd(["rustup", "run", "nightly-2026-08-20", "rustc", "--version"], env=cargo_env, capture=True).stdout.strip(),
        "gpp_version": run_cmd(["g++", "--version"], capture=True).stdout.splitlines()[0],
    }
    (RESULTS_ROOT / "host-metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


def build_cmd_and_env(arm: str, w: dict) -> tuple[list[str], dict[str, str]]:
    env = os.environ.copy()
    env.pop("TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS", None)
    env.pop("TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS", None)

    num_str = str(w["num"])
    thr_str = str(w["threads"])

    if arm == "armA_pre_pitr":
        wl = "wal_concurrent" if w["kind"] == "point" else "wal_batch_concurrent"
        cmd = [
            "taskset", "-c", "0-15", str(BIN_DIR / "write-perf-pre-pitr"),
            "--path", str(DB_DIR), "--bench", wl, "--threads", thr_str,
            "--wal", "--compaction", "none", "--value-size", "1024",
            "--num", num_str, "--latency-sample-every", "10", "--output", "json",
        ]
        if w["batch_size"] is not None:
            cmd.extend(["--wal-batch-size", str(w["batch_size"])])
        return cmd, env

    if arm == "armB_v4":
        wl = "wal_concurrent" if w["kind"] == "point" else "wal_batch_concurrent"
        cmd = [
            "taskset", "-c", "0-15", str(BIN_DIR / "write-perf-prod"),
            "--path", str(DB_DIR), "--bench", wl, "--threads", thr_str,
            "--wal", "--wal-io-mode", "parallel", "--compaction", "none",
            "--value-size", "1024", "--num", num_str,
            "--latency-sample-every", "10", "--output", "json",
        ]
        if w["batch_size"] is not None:
            cmd.extend(["--wal-batch-size", str(w["batch_size"])])
        return cmd, env

    if arm == "armC_v8":
        env.update(V8_ENV)
        wl = "wal_async_point" if w["kind"] == "point" else "wal_batch_concurrent"
        cmd = [
            "taskset", "-c", "0-15", str(BIN_DIR / "write-perf-prod"),
            "--path", str(DB_DIR), "--bench", wl, "--threads", thr_str,
            "--tokio-threads", "8", "--pitr-format", "v8", "--wal", "--pitr",
            "--wal-io-mode", "parallel", "--compaction", "none",
            "--value-size", "1024", "--num", num_str,
            "--latency-sample-every", "10", "--output", "json",
        ]
        if w["batch_size"] is not None:
            cmd.extend(["--wal-batch-size", str(w["batch_size"])])
        return cmd, env

    if arm == "armD_rocksdb":
        cmd = [
            "taskset", "-c", "0-15", str(BIN_DIR / "rocksdb-bench"),
            "--path", str(DB_DIR), "--mode", w["kind"], "--threads", thr_str,
            "--num", num_str, "--value-size", "1024", "--latency-sample-every", "10",
        ]
        if w["batch_size"] is not None:
            cmd.extend(["--batch-size", str(w["batch_size"])])
        return cmd, env

    raise ValueError(f"Unknown arm: {arm}")


def run_one(run_id: str, w: dict, arm: str, rep: int, devs: set[str], save_artifacts: bool = True) -> dict:
    if DB_DIR.exists():
        shutil.rmtree(DB_DIR)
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
    if isinstance(parsed, list):
        assert len(parsed) == 1
        res = parsed[0]
    else:
        res = parsed

    assert int(res["result"]["ops"]) == int(w["num"]), f"{run_id}: ops {res['result']['ops']} != {w['num']}"
    if arm in ("armB_v4", "armC_v8"):
        assert res["params"]["wal_runtime_counters_available"] is False, f"{run_id}: bench counters enabled"

    if save_artifacts:
        run_dir = RESULTS_ROOT / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        (run_dir / "result.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
        meta = {
            "run_id": run_id,
            "mode": "formal",
            "workload": w["name"],
            "kind": w["kind"],
            "arm": arm,
            "rep": rep,
            "threads": w["threads"],
            "batch_size": w["batch_size"],
            "num": w["num"],
            "elapsed_s": elapsed_s,
            "wait4_cpu_user_ms": ru.ru_utime * 1000.0,
            "wait4_cpu_system_ms": ru.ru_stime * 1000.0,
            "cmd": cmd,
            "diskstats": diff_diskstats(before_ds, after_ds),
        }
        (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

    if DB_DIR.exists():
        shutil.rmtree(DB_DIR)
    return res


def main():
    meta = setup_and_build()
    devs = set(meta["nvme_member_devices"])

    warmup_w = {"name": "warmup_c8", "kind": "point", "threads": 8, "num": 10000, "batch_size": None}
    for arm in ARMS:
        print(f"Warmup {arm}...", flush=True)
        run_one(f"warmup_{arm}", warmup_w, arm, 0, devs, save_artifacts=False)

    plan = []
    for w in POINT_WORKLOADS:
        for rep in range(5):
            rot = ARMS[rep % 4:] + ARMS[:rep % 4]
            for arm in rot:
                plan.append((f"{w['name']}_{arm}_rep{rep}", w, arm, rep))

    batch_start_idx = len(plan)
    for w in BATCH_WORKLOADS:
        for rep in range(5):
            rot = ARMS[rep % 4:] + ARMS[:rep % 4]
            for arm in rot:
                plan.append((f"{w['name']}_{arm}_rep{rep}", w, arm, rep))

    (RESULTS_ROOT / "plan.json").write_text(
        json.dumps([{"run_id": rid, "workload": w["name"], "arm": arm, "rep": rep} for rid, w, arm, rep in plan], indent=2),
        encoding="utf-8",
    )

    runs_started = 0
    errors = []
    try:
        for idx, (rid, w, arm, rep) in enumerate(plan):
            runs_started += 1
            print(f"[{idx + 1}/{len(plan)}] {rid}", flush=True)
            run_one(rid, w, arm, rep, devs, save_artifacts=True)
            if idx + 1 == batch_start_idx:
                run_cmd(["tar", "-czf", str(POINT_CKPT_PATH), "-C", str(RESULTS_ROOT.parent), RESULTS_ROOT.name])
                print(f"Checkpoint saved: {POINT_CKPT_PATH}", flush=True)
    except Exception as exc:
        errors.append(str(exc))
        raise
    finally:
        completed = len(list(RESULTS_ROOT.glob("*_rep*")))
        summary = {
            "complete": len(errors) == 0 and completed == len(plan),
            "planned_runs": len(plan),
            "completed_runs": completed,
            "failed_runs": len(plan) - completed,
            "cur_commit": CUR_COMMIT,
            "pre_commit": PRE_COMMIT,
            "rocksdb_tag": ROCKSDB_TAG,
            "rocksdb_commit": ROCKSDB_COMMIT,
        }
        (RESULTS_ROOT / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        (RESULTS_ROOT / "remote-exit.json").write_text(
            json.dumps({"failed": len(errors) > 0, "runs_started": runs_started, "errors": errors}, indent=2),
            encoding="utf-8",
        )

    run_cmd(["tar", "-czf", str(ARCHIVE_PATH), "-C", str(RESULTS_ROOT.parent), RESULTS_ROOT.name])
    sha = hashlib.sha256(ARCHIVE_PATH.read_bytes()).hexdigest()
    Path(f"{ARCHIVE_PATH}.sha256").write_text(f"{sha}  {ARCHIVE_PATH.name}\n", encoding="utf-8")
    print(f"DONE {len(plan)}/{len(plan)} sha256={sha}", flush=True)


if __name__ == "__main__":
    main()
