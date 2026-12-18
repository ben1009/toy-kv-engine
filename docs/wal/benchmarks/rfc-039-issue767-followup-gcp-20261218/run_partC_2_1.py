#!/usr/bin/env python3
import hashlib
import json
import os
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

PART_C_WORKLOADS = [
    {"name": "point_c16", "kind": "point", "threads": 16, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c32", "kind": "point", "threads": 32, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "point_c128", "kind": "point", "threads": 128, "num": 100000, "batch_size": None, "sample_every": 10},
    {"name": "batch64_t16", "kind": "batch", "threads": 16, "num": 320000, "batch_size": 64, "sample_every": 1},
]


def run_cmd(cmd, cwd=None, env=None, capture=False):
    return subprocess.run(cmd, cwd=cwd, env=env, check=True, text=True, capture_output=capture)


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


def setup_2ssd() -> set[str]:
    run_cmd(["sudo", "mdadm", "--zero-superblock", "/dev/nvme0n1", "/dev/nvme1n1"])
    run_cmd([
        "sudo", "mdadm", "--create", "/dev/md2", "--run", "--level=0",
        "--raid-devices=2", "--force", "/dev/nvme0n1", "/dev/nvme1n1",
    ])
    run_cmd(["sudo", "mkfs.ext4", "-F", "-q", "/dev/md2"])
    run_cmd(["sudo", "mount", "/dev/md2", "/mnt/test-ssd"])
    run_cmd(["sudo", "chown", "tester:tester", "/mnt/test-ssd"])
    return {"nvme0n1", "nvme1n1"}


def setup_1ssd() -> set[str]:
    run_cmd(["sudo", "umount", "/mnt/test-ssd"])
    run_cmd(["sudo", "mdadm", "--stop", "/dev/md2"])
    run_cmd(["sudo", "mdadm", "--zero-superblock", "/dev/nvme0n1"])
    run_cmd(["sudo", "wipefs", "-af", "/dev/nvme0n1"])
    run_cmd(["sudo", "mkfs.ext4", "-F", "-q", "/dev/nvme0n1"])
    run_cmd(["sudo", "mount", "/dev/nvme0n1", "/mnt/test-ssd"])
    run_cmd(["sudo", "chown", "tester:tester", "/mnt/test-ssd"])
    return {"nvme0n1"}


def run_one(run_id: str, tier_name: str, w: dict, rep: int, devs: set[str], prod_bin: Path):
    clean_db_paths()
    DB_DIR.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env.pop("TOYKV_WAL_V8_DATA_WRITEV_MAX_IOVECS", None)
    env.pop("TOYKV_BENCH_V8_DATA_WRITEV_MAX_IOVECS", None)
    env.update(V8_ENV)

    wl = "wal_async_point" if w["kind"] == "point" else "wal_batch_concurrent"
    cmd = [
        "taskset", "-c", "0-15", str(prod_bin),
        "--path", str(DB_DIR), "--bench", wl, "--threads", str(w["threads"]),
        "--tokio-threads", "8", "--pitr-format", "v8", "--wal", "--pitr",
        "--wal-io-mode", "parallel", "--compaction", "none",
        "--target-sst-size", "536870912", "--memtable-limit", "4",
        "--value-size", "1024", "--num", str(w["num"]),
        "--latency-sample-every", str(w["sample_every"]), "--output", "json",
    ]
    if w["batch_size"] is not None:
        cmd.extend(["--wal-batch-size", str(w["batch_size"])])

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
        raise RuntimeError(f"{run_id} failed exit={exit_code}\n{stderr_txt}")

    parsed = json.loads(stdout_txt)
    res = parsed[0] if isinstance(parsed, list) else parsed
    assert int(res["result"]["ops"]) == int(w["num"])
    assert res["params"]["wal_runtime_counters_available"] is False

    run_dir = FINAL_RESULTS / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "result.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
    meta = {
        "run_id": run_id,
        "part": "C",
        "ssd_tier": tier_name,
        "mode": "formal",
        "workload": w["name"],
        "kind": w["kind"],
        "arm": "v8_512m",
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
        "on_disk": None,
    }
    (run_dir / "run-metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    clean_db_paths()


def main():
    prod_bin = BIN_DIR / "write-perf-prod"
    plan = json.loads((FINAL_RESULTS / "plan.json").read_text(encoding="utf-8"))
    # Keep only existing 106 items (70 Part A + 16 Part B + 20 Part C 4ssd)
    assert len(plan) == 106, f"Expected 106 existing items in plan.json, got {len(plan)}"

    errors = []
    runs_started = 106
    try:
        for tier_name, setup_fn in (("2ssd", setup_2ssd), ("1ssd", setup_1ssd)):
            devs = setup_fn()
            WORK_ROOT.mkdir(parents=True, exist_ok=True)
            tier_items = []
            for w in PART_C_WORKLOADS:
                for rep in range(5):
                    rid = f"partC_{tier_name}_{w['name']}_v8_512m_rep{rep}"
                    tier_items.append((rid, w, rep))
                    plan.append({"run_id": rid, "part": "C", "ssd_tier": tier_name, "workload": w["name"], "arm": "v8_512m", "rep": rep})
            for idx, (rid, w, rep) in enumerate(tier_items):
                runs_started += 1
                print(f"[Part C {tier_name} {idx + 1}/20] {rid}", flush=True)
                run_one(rid, tier_name, w, rep, devs, prod_bin)
    except Exception as exc:
        errors.append(str(exc))
        raise
    finally:
        (FINAL_RESULTS / "plan.json").write_text(json.dumps(plan, indent=2), encoding="utf-8")
        completed = len(list(FINAL_RESULTS.glob("*_rep*")))
        summary = {
            "complete": len(errors) == 0 and completed == 146,
            "planned_runs": 146,
            "completed_runs": completed,
            "failed_runs": 146 - completed,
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
    print(f"DONE 146/146 sha256={sha}", flush=True)


if __name__ == "__main__":
    main()
