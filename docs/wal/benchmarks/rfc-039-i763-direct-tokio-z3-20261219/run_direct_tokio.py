#!/usr/bin/env python3
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

WORK_ROOT = Path("/mnt/test-ssd/work")
BUILD_ROOT = Path("/mnt/test-ssd/build")
STAGE_ROOT = Path("/home/tester/stage")
FINAL_RESULTS = STAGE_ROOT / "results"
RUNS_DIR = FINAL_RESULTS / "runs"
SANITY_DIR = FINAL_RESULTS / "sanity"
DIAG_DIR = FINAL_RESULTS / "diag"
SCRIPTS_DIR = FINAL_RESULTS / "scripts"
BIN_DIR = STAGE_ROOT / "bin"
ARCHIVE_PATH = Path("/home/tester/rfc039-i763-direct-tokio-z3-results.tar.gz")
DB_DIR = WORK_ROOT / "db"

CUR_COMMIT = "ddf1b8daed6193118e8f7e267fbbda6ef5c817a2"

V8_BASE_ENV = {
    "TOYKV_WAL_V8_DURABILITY_MODE": "native_async",
    "TOYKV_WAL_V8_BATCH_ADMISSION_MAX": "1",
    "TOYKV_WAL_V8_MAX_INFLIGHT_TICKETS": "128",
    "TOYKV_WAL_V8_NATIVE_PREP_PERMITS": "16",
    "TOYKV_WAL_V8_NATIVE_BATCH_SEQUENCER": "0",
    "TOYKV_WAL_V8_EXTENT_LOOKAHEAD": "1",
    "TOYKV_WAL_V8_EXTENT_WINDOW_KIB": "1024",
}

WORKLOADS = [
    {"name": "point_c1", "kind": "point", "threads": 1, "num": 20000, "batch_size": None, "sample_every": 1},
    {"name": "point_c16", "kind": "point", "threads": 16, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c32", "kind": "point", "threads": 32, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c128", "kind": "point", "threads": 128, "num": 100000, "batch_size": None, "sample_every": 10},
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
    if (
        (BIN_DIR / "write-perf-prod").exists()
        and (BIN_DIR / "write-perf-diag").exists()
        and (FINAL_RESULTS / "host-metadata.json").exists()
    ):
        existing_meta = json.loads((FINAL_RESULTS / "host-metadata.json").read_text(encoding="utf-8"))
        if existing_meta.get("cur_commit") == CUR_COMMIT:
            print(f"[build] Reusing staged binaries and host-metadata.json for {CUR_COMMIT}.", flush=True)
            invalidate_previous_status()
            SCRIPTS_DIR.mkdir(parents=True, exist_ok=True)
            shutil.copy2("/home/tester/run_direct_tokio.py", SCRIPTS_DIR / "run_direct_tokio.py")
            return existing_meta
        print(
            f"[build] Staged commit {existing_meta.get('cur_commit')} != {CUR_COMMIT}; rebuilding.",
            flush=True,
        )

    BUILD_ROOT.mkdir(parents=True, exist_ok=True)
    STAGE_ROOT.mkdir(parents=True, exist_ok=True)
    BIN_DIR.mkdir(parents=True, exist_ok=True)
    FINAL_RESULTS.mkdir(parents=True, exist_ok=True)
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    SANITY_DIR.mkdir(parents=True, exist_ok=True)
    DIAG_DIR.mkdir(parents=True, exist_ok=True)
    SCRIPTS_DIR.mkdir(parents=True, exist_ok=True)
    invalidate_previous_status()

    run_cmd(["sudo", "apt-get", "update", "-qq"])
    run_cmd(["sudo", "apt-get", "install", "-y", "-qq", "pkg-config", "mdadm"])

    cargo_env = os.environ.copy()
    cargo_env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{cargo_env.get('PATH', '')}"
    run_cmd(["rustup", "toolchain", "install", "nightly-2026-12-01", "--profile", "minimal"], env=cargo_env)

    repo_cur = BUILD_ROOT / "repo-cur"
    if not repo_cur.exists():
        run_cmd(["git", "clone", "https://github.com/ben1009/toy-kv-engine.git", str(repo_cur)])
    run_cmd(["git", "fetch", "origin", CUR_COMMIT], cwd=repo_cur)
    run_cmd(["git", "checkout", "--force", CUR_COMMIT], cwd=repo_cur)

    print("[build] Building write-perf-prod (--no-default-features)...", flush=True)
    run_cmd(
        ["cargo", "+nightly-2026-12-01", "build", "--release", "--no-default-features", "--package", "kv-engine", "--bin", "write-perf"],
        cwd=repo_cur,
        env=cargo_env,
    )
    shutil.copy2(repo_cur / "target/release/write-perf", BIN_DIR / "write-perf-prod")

    print("[build] Building write-perf-diag (--features bench) for diagnostic pass...", flush=True)
    run_cmd(
        ["cargo", "+nightly-2026-12-01", "build", "--release", "--features", "bench", "--package", "kv-engine", "--bin", "write-perf"],
        cwd=repo_cur,
        env=cargo_env,
    )
    shutil.copy2(repo_cur / "target/release/write-perf", BIN_DIR / "write-perf-diag")

    mount_src, devs = detect_ssd_devices()
    shutil.copy2("/home/tester/run_direct_tokio.py", SCRIPTS_DIR / "run_direct_tokio.py")

    meta = {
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


def build_cmd_and_env(arm: str, w: dict, bin_path: Path) -> tuple[list[str], dict[str, str]]:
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
    ):
        env.pop(k, None)
    env.update(V8_BASE_ENV)

    arm_map = {"blocking": "0", "direct_tokio": "1"}
    if arm not in arm_map:
        raise ValueError(f"Unknown arm: {arm}")
    env["TOYKV_WAL_V8_NATIVE_DIRECT_TOKIO_POINT"] = arm_map[arm]

    wl = "wal_async_point" if w["kind"] == "point" else "wal_batch_concurrent"
    cmd = [
        "taskset", "-c", "0-15", str(bin_path),
        "--path", str(DB_DIR), "--bench", wl, "--threads", str(w["threads"]),
        "--tokio-threads", "8", "--pitr-format", "v8", "--wal", "--pitr",
        "--wal-io-mode", "parallel", "--compaction", "none",
        "--target-sst-size", "536870912", "--memtable-limit", "4",
        "--value-size", "1024", "--num", str(w["num"]),
        "--latency-sample-every", str(w["sample_every"]), "--output", "json", "--no-cleanup",
    ]
    if w["batch_size"] is not None:
        cmd.extend(["--wal-batch-size", str(w["batch_size"])])
    return cmd, env


def run_one(run_id: str, w: dict, arm: str, rep: int, devs: set[str], bin_path: Path, expect_bench: bool, save_dir: Path | None) -> dict:
    clean_db_paths()
    DB_DIR.mkdir(parents=True, exist_ok=True)

    cmd, env = build_cmd_and_env(arm, w, bin_path)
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
    assert int(res["result"]["ops"]) == int(w["num"]), f"{run_id}: ops mismatch"
    assert res["params"]["wal_runtime_counters_available"] is expect_bench, f"{run_id}: bench flag mismatch"
    assert res["params"]["v8_native_direct_tokio_point"] is (arm == "direct_tokio"), f"{run_id}: direct_tokio flag mismatch"

    on_disk = inspect_on_disk_files()
    assert on_disk["counts_by_category"]["sst"] == 0, f"{run_id}: unexpected sst_cnt={on_disk['counts_by_category']['sst']}"

    if save_dir is not None:
        run_dir = save_dir / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        (run_dir / "result.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
        meta = {
            "run_id": run_id,
            "ssd_tier": "1ssd",
            "mode": "diagnostic" if expect_bench else "formal",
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


def main():
    meta = setup_and_build()
    mount_src = run_cmd(["findmnt", "-n", "-o", "SOURCE", "/mnt/test-ssd"], capture=True).stdout.strip()
    devs_1 = switch_to_1ssd(mount_src, meta["nvme_member_devices"])

    prod_bin = BIN_DIR / "write-perf-prod"
    diag_bin = BIN_DIR / "write-perf-diag"

    arms = ["blocking", "direct_tokio"]
    plan = []
    runs_started = 0
    completed_ids = []
    diag_ids = []
    errors = []

    try:
        # Diagnostic runs (--features bench): 1 rep per workload x arm (8 runs)
        print("[diag] Running 8 diagnostic runs (blocking/direct_tokio x C1/C16/C32/C128)...", flush=True)
        for w in WORKLOADS:
            for arm in arms:
                did = f"diag_{w['name']}_{arm}"
                dres = run_one(did, w, arm, 0, devs_1, diag_bin, True, DIAG_DIR)
                diag_ids.append(did)
                wp = dres["result"]["wal_pipeline"]
                io_end = wp["wal_io_end"]
                sl = io_end["sliding_extent_preparation"]
                assert sl["mode"] == "sliding-lookahead", f"Unexpected mode in {did}: {sl}"
                assert int(sl["initialized_bytes"]) > 0, f"Expected initialized_bytes > 0 in {did}: {sl}"
                print(
                    f"[diag] {did}: tps={dres['result']['ops_per_sec']:.1f} "
                    f"groups={wp['commit_groups']} syncs={wp['sync_count']} "
                    f"max_inflight={wp.get('v8_inflight_tickets_max')} "
                    f"writev_sqes={io_end['worker_data_writev_sqe_count']}",
                    flush=True,
                )

        # Formal warmup
        warm_w = {"name": "warmup_c8", "kind": "point", "threads": 8, "num": 10000, "batch_size": None, "sample_every": 10}
        print("[warmup] Running prod warmup...", flush=True)
        for arm in arms:
            run_one(f"warm_{arm}", warm_w, arm, 0, devs_1, prod_bin, False, None)

        items = []
        for w in WORKLOADS:
            for rep in range(3):
                rot = ["blocking", "direct_tokio"] if rep % 2 == 0 else ["direct_tokio", "blocking"]
                for arm in rot:
                    rid = f"dtokio_{w['name']}_{arm}_rep{rep}"
                    items.append((rid, w, arm, rep))
                    plan.append({"run_id": rid, "ssd_tier": "1ssd", "workload": w["name"], "arm": arm, "rep": rep})

        for idx, (rid, w, arm, rep) in enumerate(items):
            runs_started += 1
            print(f"[1ssd {idx + 1}/24] {rid}", flush=True)
            run_one(rid, w, arm, rep, devs_1, prod_bin, False, RUNS_DIR)
            completed_ids.append(rid)

    except BaseException as exc:
        errors.append(f"{type(exc).__name__}: {exc}")
        raise
    finally:
        FINAL_RESULTS.mkdir(parents=True, exist_ok=True)
        (FINAL_RESULTS / "plan.json").write_text(json.dumps(plan, indent=2), encoding="utf-8")
        completed = len(completed_ids)
        diag_completed = len(diag_ids)
        summary = {
            "complete": len(errors) == 0 and completed == 24 and diag_completed == 8,
            "planned_runs": 24,
            "completed_runs": completed,
            "failed_runs": 24 - completed,
            "diag_runs": diag_completed,
            "cur_commit": CUR_COMMIT,
        }
        (FINAL_RESULTS / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        (FINAL_RESULTS / "remote-exit.json").write_text(
            json.dumps({"failed": len(errors) > 0, "runs_started": runs_started, "errors": errors}, indent=2),
            encoding="utf-8",
        )

    run_cmd(["tar", "-czf", str(ARCHIVE_PATH), "-C", str(STAGE_ROOT), "results"])
    sha = hashlib.sha256(ARCHIVE_PATH.read_bytes()).hexdigest()
    Path(f"{ARCHIVE_PATH}.sha256").write_text(f"{sha}  {ARCHIVE_PATH.name}\n", encoding="utf-8")
    print(f"DONE 24/24+8diag sha256={sha}", flush=True)


if __name__ == "__main__":
    main()
