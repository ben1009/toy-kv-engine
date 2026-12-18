#!/usr/bin/env python3
import csv
import json
import shutil
import statistics
from pathlib import Path

RESULTS_DIR = Path("/home/liu/proj/toy-kv-engine/bench-results/rfc039-issue767-20261218/issue767")
OUT_DIR = Path("/home/liu/proj/toy-kv-engine/docs/wal/benchmarks/rfc-039-issue767-gcp-20261218")

WORKLOAD_ORDER = [
    "point_c1", "point_c8", "point_c16", "point_c32", "point_c128",
    "batch16_t16", "batch64_t16",
]
ARM_ORDER = ["armA_pre_pitr", "armB_v4", "armC_v8", "armD_rocksdb"]
PAIRS = [
    ("B/A", "armB_v4", "armA_pre_pitr"),
    ("C/A", "armC_v8", "armA_pre_pitr"),
    ("C/B", "armC_v8", "armB_v4"),
    ("C/D", "armC_v8", "armD_rocksdb"),
    ("B/D", "armB_v4", "armD_rocksdb"),
]


def r(val, digits=3):
    return round(val, digits)


def load_runs():
    rows = []
    for wl in WORKLOAD_ORDER:
        for arm in ARM_ORDER:
            for rep in range(5):
                run_id = f"{wl}_{arm}_rep{rep}"
                d = RESULTS_DIR / run_id
                meta = json.loads((d / "run-metadata.json").read_text())
                res = json.loads((d / "result.json").read_text())
                assert meta["mode"] == "formal"
                if arm in ("armB_v4", "armC_v8"):
                    assert res["params"]["wal_runtime_counters_available"] is False

                ops = int(res["result"]["ops"])
                assert ops == int(meta["num"])
                bench_s = res["result"]["measure_elapsed_ms"] / 1000.0
                elapsed_s = meta["elapsed_s"]
                bs = meta["batch_size"]
                batches_s = (ops / bs / bench_s) if bs else None

                w4_cpu_ms = meta["wait4_cpu_user_ms"] + meta["wait4_cpu_system_ms"]
                u_in = res["result"].get("process_cpu_user_ms")
                s_in = res["result"].get("process_cpu_system_ms")
                inproc_cpu_ms = (u_in + s_in) if (u_in is not None and s_in is not None) else None

                disk = meta["diskstats"]
                writes = int(disk["nvme_writes_completed"])
                write_mib = disk["nvme_write_mib"]
                lat = res["latency"]

                rows.append({
                    "run_id": run_id,
                    "workload": wl,
                    "kind": meta["kind"],
                    "arm": arm,
                    "rep": rep,
                    "threads": meta["threads"],
                    "batch_size": bs if bs is not None else "",
                    "ops": ops,
                    "tps_bench_s": r(res["result"]["ops_per_sec"], 3),
                    "tps_elapsed_s": r(ops / elapsed_s, 3),
                    "batches_per_sec": r(batches_s, 3) if batches_s is not None else "",
                    "cpu_us_per_op_wait4": r((w4_cpu_ms * 1000.0) / ops, 3),
                    "cpu_us_per_op_inproc": r((inproc_cpu_ms * 1000.0) / ops, 3) if inproc_cpu_ms is not None else "",
                    "cpu_cores_bench_wait4": r((w4_cpu_ms / 1000.0) / bench_s, 3),
                    "cpu_cores_elapsed_wait4": r((w4_cpu_ms / 1000.0) / elapsed_s, 3),
                    "p50_ms": r(lat["p50_ms"], 4),
                    "p95_ms": r(lat["p95_ms"], 4),
                    "p99_ms": r(lat["p99_ms"], 4),
                    "p999_ms": r(lat["p999_ms"], 4),
                    "max_ms": r(lat["max_ms"], 4),
                    "nvme_write_mib": r(write_mib, 3),
                    "bytes_per_put": int(round((write_mib * 1024.0 * 1024.0) / ops)),
                    "nvme_bw_bench_mib_s": r(write_mib / bench_s, 3),
                    "nvme_bw_elapsed_mib_s": r(write_mib / elapsed_s, 3),
                    "nvme_qd_bench": r((disk["nvme_time_in_queue_ms"] / 1000.0) / bench_s, 3),
                    "nvme_avg_write_lat_ms": r(disk["nvme_write_ticks_ms"] / writes, 4) if writes else 0.0,
                    "nvme_writes_per_op": r(writes / ops, 3),
                    "nvme_writes_completed": writes,
                    "kib_per_write": r((write_mib * 1024.0) / writes, 3) if writes else 0.0,
                })
    return rows


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    rows = load_runs()
    assert len(rows) == 140, f"expected 140 rows, got {len(rows)}"

    runs_fields = [
        "run_id", "workload", "kind", "arm", "rep", "threads", "batch_size", "ops",
        "tps_bench_s", "tps_elapsed_s", "batches_per_sec",
        "cpu_us_per_op_wait4", "cpu_us_per_op_inproc", "cpu_cores_bench_wait4", "cpu_cores_elapsed_wait4",
        "p50_ms", "p95_ms", "p99_ms", "p999_ms", "max_ms",
        "nvme_write_mib", "bytes_per_put", "nvme_bw_bench_mib_s", "nvme_bw_elapsed_mib_s",
        "nvme_qd_bench", "nvme_avg_write_lat_ms", "nvme_writes_per_op", "nvme_writes_completed", "kib_per_write",
    ]
    with (OUT_DIR / "runs.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=runs_fields)
        w.writeheader()
        w.writerows(rows)

    by_cell = {}
    for row in rows:
        by_cell.setdefault((row["workload"], row["arm"]), []).append(row)

    summary_fields = [
        "kind", "workload", "arm", "pair",
        "tps_bench_s", "tps_elapsed_s", "batches_per_sec",
        "cpu_us_per_op_wait4", "p50_ms", "p95_ms", "p99_ms", "p999_ms",
        "nvme_writes_completed", "nvme_write_mib", "bytes_per_put", "kib_per_write",
        "nvme_qd_bench", "nvme_bw_bench_mib_s",
        "ratio", "delta_pct", "wins_of_5",
    ]

    summary_rows = []
    for wl in WORKLOAD_ORDER:
        for arm in ARM_ORDER:
            cell = by_cell[(wl, arm)]
            bs_vals = [x["batches_per_sec"] for x in cell if x["batches_per_sec"] != ""]
            summary_rows.append({
                "kind": "cell_median",
                "workload": wl,
                "arm": arm,
                "pair": "",
                "tps_bench_s": r(statistics.median(x["tps_bench_s"] for x in cell), 1),
                "tps_elapsed_s": r(statistics.median(x["tps_elapsed_s"] for x in cell), 1),
                "batches_per_sec": r(statistics.median(bs_vals), 1) if bs_vals else "",
                "cpu_us_per_op_wait4": r(statistics.median(x["cpu_us_per_op_wait4"] for x in cell), 2),
                "p50_ms": r(statistics.median(x["p50_ms"] for x in cell), 3),
                "p95_ms": r(statistics.median(x["p95_ms"] for x in cell), 3),
                "p99_ms": r(statistics.median(x["p99_ms"] for x in cell), 3),
                "p999_ms": r(statistics.median(x["p999_ms"] for x in cell), 3),
                "nvme_writes_completed": int(statistics.median(x["nvme_writes_completed"] for x in cell)),
                "nvme_write_mib": r(statistics.median(x["nvme_write_mib"] for x in cell), 1),
                "bytes_per_put": int(statistics.median(x["bytes_per_put"] for x in cell)),
                "kib_per_write": r(statistics.median(x["kib_per_write"] for x in cell), 2),
                "nvme_qd_bench": r(statistics.median(x["nvme_qd_bench"] for x in cell), 2),
                "nvme_bw_bench_mib_s": r(statistics.median(x["nvme_bw_bench_mib_s"] for x in cell), 1),
                "ratio": "", "delta_pct": "", "wins_of_5": "",
            })

    for wl in WORKLOAD_ORDER:
        for label, num_arm, den_arm in PAIRS:
            a = {x["rep"]: x for x in by_cell[(wl, den_arm)]}
            b = {x["rep"]: x for x in by_cell[(wl, num_arm)]}
            ratios = [b[i]["tps_bench_s"] / a[i]["tps_bench_s"] for i in range(5)]
            med_r = statistics.median(ratios)
            summary_rows.append({
                "kind": "paired_ratio",
                "workload": wl,
                "arm": f"{num_arm}_vs_{den_arm}",
                "pair": label,
                "tps_bench_s": "", "tps_elapsed_s": "", "batches_per_sec": "",
                "cpu_us_per_op_wait4": "", "p50_ms": "", "p95_ms": "", "p99_ms": "", "p999_ms": "",
                "nvme_writes_completed": "", "nvme_write_mib": "", "bytes_per_put": "", "kib_per_write": "",
                "nvme_qd_bench": "", "nvme_bw_bench_mib_s": "",
                "ratio": r(med_r, 3),
                "delta_pct": r((med_r - 1.0) * 100.0, 2),
                "wins_of_5": sum(1 for x in ratios if x > 1.0),
            })

    with (OUT_DIR / "summary_medians.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=summary_fields)
        w.writeheader()
        w.writerows(summary_rows)

    shutil.copy2(RESULTS_DIR / "rocksdb_effective_options.txt", OUT_DIR / "rocksdb_effective_options.txt")
    shutil.copy2(RESULTS_DIR / "pre_pitr_harness.patch", OUT_DIR / "pre_pitr_harness.patch")
    print(f"Wrote {len(rows)} runs and {len(summary_rows)} summary rows to {OUT_DIR}")


if __name__ == "__main__":
    main()
