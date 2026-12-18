#!/usr/bin/env python3
import csv
import json
import shutil
import statistics
from pathlib import Path

RESULTS_DIR = Path("/home/liu/proj/toy-kv-engine/bench-results/rfc039-issue767-followup-20261218/results")
OUT_DIR = Path("/home/liu/proj/toy-kv-engine/docs/wal/benchmarks/rfc-039-issue767-followup-gcp-20261218")

PART_A_WLS = ["point_c1", "point_c8", "point_c16", "point_c32", "point_c128", "batch16_t16", "batch64_t16"]
PART_C_WLS = ["point_c16", "point_c32", "point_c128", "batch64_t16"]


def r(val, digits=3):
    return round(val, digits)


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    plan = json.loads((RESULTS_DIR / "plan.json").read_text())
    assert len(plan) == 146

    runs_rows = []
    part_b_rows = []
    by_a = {}
    by_c = {}

    for item in plan:
        rid = item["run_id"]
        d = RESULTS_DIR / rid
        meta = json.loads((d / "run-metadata.json").read_text())
        res = json.loads((d / "result.json").read_text())
        ops = int(res["result"]["ops"])
        bench_s = res["result"]["measure_elapsed_ms"] / 1000.0
        elapsed_s = meta["elapsed_s"]
        w4_cpu_ms = meta["wait4_cpu_user_ms"] + meta["wait4_cpu_system_ms"]
        ds = meta["diskstats"]
        writes = int(ds["nvme_writes_completed"])
        mib = ds["nvme_write_mib"]
        lat = res["latency"]
        od = meta.get("on_disk") or {}
        cats = od.get("bytes_by_category") or {}
        cnts = od.get("counts_by_category") or {}

        row = {
            "run_id": rid,
            "part": meta["part"],
            "ssd_tier": meta["ssd_tier"],
            "mode": meta["mode"],
            "workload": meta["workload"],
            "arm": meta["arm"],
            "rep": meta["rep"],
            "threads": meta["threads"],
            "batch_size": meta["batch_size"] if meta["batch_size"] is not None else "",
            "sample_every": meta["sample_every"],
            "ops": ops,
            "tps_bench_s": r(res["result"]["ops_per_sec"], 3),
            "tps_elapsed_s": r(ops / elapsed_s, 3),
            "cpu_us_per_op_wait4": r((w4_cpu_ms * 1000.0) / ops, 3),
            "p50_ms": r(lat["p50_ms"], 4),
            "p95_ms": r(lat["p95_ms"], 4),
            "p99_ms": r(lat["p99_ms"], 4),
            "p999_ms": r(lat["p999_ms"], 4),
            "latency_samples": int(lat["samples"]),
            "nvme_write_mib": r(mib, 3),
            "bytes_per_put": int(round((mib * 1024.0 * 1024.0) / ops)),
            "nvme_bw_bench_mib_s": r(mib / bench_s, 3),
            "nvme_bw_elapsed_mib_s": r(mib / elapsed_s, 3),
            "nvme_qd_bench": r((ds["nvme_time_in_queue_ms"] / 1000.0) / bench_s, 3),
            "nvme_writes_completed": writes,
            "kib_per_write": r((mib * 1024.0) / writes, 3) if writes else 0.0,
            "rocksdb_flush_count": res["result"].get("flush_count", ""),
            "rocksdb_flush_bytes": res["result"].get("flush_bytes", ""),
            "on_disk_sst_count": cnts.get("sst", ""),
            "on_disk_sst_bytes": cats.get("sst", ""),
            "on_disk_total_bytes": od.get("total_bytes", ""),
        }
        runs_rows.append(row)

        if meta["part"] == "A":
            by_a.setdefault((meta["workload"], meta["arm"]), []).append(row)
        elif meta["part"] == "C":
            by_c.setdefault((meta["workload"], meta["ssd_tier"]), []).append(row)
        elif meta["part"] == "B":
            wp = res["result"].get("wal_pipeline") or {}
            nvme_bytes = int(round(mib * 1024.0 * 1024.0))
            od_total = int(od["total_bytes"])
            part_b_rows.append({
                "run_id": rid,
                "workload": meta["workload"],
                "arm": meta["arm"],
                "rep": meta["rep"],
                "ops": ops,
                "tps_bench_s_diag": r(res["result"]["ops_per_sec"], 1),
                "logical_kv_bytes": ops * (11 + 1024),
                "commit_bytes": wp.get("commit_bytes", 0),
                "frontier_bytes": wp.get("frontier_bytes", 0),
                "frontier_writes": wp.get("frontier_writes", 0),
                "wal_file_length_bytes": wp.get("wal_file_length_bytes", 0),
                "wal_allocated_bytes": wp.get("wal_allocated_bytes", 0),
                "sync_count": wp.get("sync_count", 0),
                "cqe_count": wp.get("cqe_count", 0),
                "on_disk_wal_bytes": cats.get("wal", 0),
                "on_disk_sst_bytes": cats.get("sst", 0),
                "on_disk_manifest_bytes": cats.get("manifest", 0),
                "on_disk_pitr_bytes": cats.get("pitr", 0),
                "on_disk_total_bytes": od_total,
                "nvme_write_bytes": nvme_bytes,
                "bytes_per_put_nvme": int(round(nvme_bytes / ops)),
                "residual_bytes": nvme_bytes - od_total,
                "residual_ratio": r(nvme_bytes / od_total, 3) if od_total else "",
            })

    with (OUT_DIR / "runs.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(runs_rows[0].keys()))
        w.writeheader()
        w.writerows(runs_rows)

    with (OUT_DIR / "part_b_write_amp.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(part_b_rows[0].keys()))
        w.writeheader()
        w.writerows(part_b_rows)

    # Part A summary
    pa_fields = [
        "kind", "workload", "arm", "tps_bench_s", "tps_elapsed_s", "cpu_us_per_op",
        "p99_ms", "p999_ms", "latency_samples", "nvme_writes_completed", "nvme_write_mib",
        "bytes_per_put", "nvme_qd_bench", "nvme_bw_bench_mib_s", "nvme_bw_elapsed_mib_s",
        "ratio", "delta_pct", "wins_of_5",
    ]
    pa_rows = []
    for wl in PART_A_WLS:
        for arm in ("v8_512m", "rocksdb_512m"):
            cell = by_a[(wl, arm)]
            pa_rows.append({
                "kind": "cell_median", "workload": wl, "arm": arm,
                "tps_bench_s": r(statistics.median(x["tps_bench_s"] for x in cell), 1),
                "tps_elapsed_s": r(statistics.median(x["tps_elapsed_s"] for x in cell), 1),
                "cpu_us_per_op": r(statistics.median(x["cpu_us_per_op_wait4"] for x in cell), 2),
                "p99_ms": r(statistics.median(x["p99_ms"] for x in cell), 3),
                "p999_ms": r(statistics.median(x["p999_ms"] for x in cell), 3),
                "latency_samples": int(statistics.median(x["latency_samples"] for x in cell)),
                "nvme_writes_completed": int(statistics.median(x["nvme_writes_completed"] for x in cell)),
                "nvme_write_mib": r(statistics.median(x["nvme_write_mib"] for x in cell), 1),
                "bytes_per_put": int(statistics.median(x["bytes_per_put"] for x in cell)),
                "nvme_qd_bench": r(statistics.median(x["nvme_qd_bench"] for x in cell), 2),
                "nvme_bw_bench_mib_s": r(statistics.median(x["nvme_bw_bench_mib_s"] for x in cell), 1),
                "nvme_bw_elapsed_mib_s": r(statistics.median(x["nvme_bw_elapsed_mib_s"] for x in cell), 1),
                "ratio": "", "delta_pct": "", "wins_of_5": "",
            })
        v8 = {x["rep"]: x for x in by_a[(wl, "v8_512m")]}
        rdb = {x["rep"]: x for x in by_a[(wl, "rocksdb_512m")]}
        ratios = [v8[i]["tps_bench_s"] / rdb[i]["tps_bench_s"] for i in range(5)]
        med_r = statistics.median(ratios)
        pa_rows.append({
            "kind": "paired_ratio", "workload": wl, "arm": "v8_512m_vs_rocksdb_512m",
            "tps_bench_s": "", "tps_elapsed_s": "", "cpu_us_per_op": "", "p99_ms": "", "p999_ms": "",
            "latency_samples": "", "nvme_writes_completed": "", "nvme_write_mib": "", "bytes_per_put": "",
            "nvme_qd_bench": "", "nvme_bw_bench_mib_s": "", "nvme_bw_elapsed_mib_s": "",
            "ratio": r(med_r, 3), "delta_pct": r((med_r - 1.0) * 100.0, 2),
            "wins_of_5": sum(1 for x in ratios if x > 1.0),
        })
    with (OUT_DIR / "part_a_summary.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=pa_fields)
        w.writeheader()
        w.writerows(pa_rows)

    # Part C scaling
    pc_fields = [
        "kind", "workload", "ssd_tier", "tps_bench_s", "tps_elapsed_s", "cpu_us_per_op",
        "p99_ms", "p999_ms", "nvme_writes_completed", "nvme_write_mib", "nvme_qd_bench",
        "nvme_bw_bench_mib_s", "nvme_bw_elapsed_mib_s",
        "ratio_2_vs_1", "ratio_4_vs_1", "ratio_4_vs_2",
    ]
    pc_rows = []
    for wl in PART_C_WLS:
        meds = {}
        for tier in ("1ssd", "2ssd", "4ssd"):
            cell = by_c[(wl, tier)]
            tps_m = statistics.median(x["tps_bench_s"] for x in cell)
            meds[tier] = tps_m
            pc_rows.append({
                "kind": "cell_median", "workload": wl, "ssd_tier": tier,
                "tps_bench_s": r(tps_m, 1),
                "tps_elapsed_s": r(statistics.median(x["tps_elapsed_s"] for x in cell), 1),
                "cpu_us_per_op": r(statistics.median(x["cpu_us_per_op_wait4"] for x in cell), 2),
                "p99_ms": r(statistics.median(x["p99_ms"] for x in cell), 3),
                "p999_ms": r(statistics.median(x["p999_ms"] for x in cell), 3),
                "nvme_writes_completed": int(statistics.median(x["nvme_writes_completed"] for x in cell)),
                "nvme_write_mib": r(statistics.median(x["nvme_write_mib"] for x in cell), 1),
                "nvme_qd_bench": r(statistics.median(x["nvme_qd_bench"] for x in cell), 2),
                "nvme_bw_bench_mib_s": r(statistics.median(x["nvme_bw_bench_mib_s"] for x in cell), 1),
                "nvme_bw_elapsed_mib_s": r(statistics.median(x["nvme_bw_elapsed_mib_s"] for x in cell), 1),
                "ratio_2_vs_1": "", "ratio_4_vs_1": "", "ratio_4_vs_2": "",
            })
        pc_rows.append({
            "kind": "scaling_ratio", "workload": wl, "ssd_tier": "scaling",
            "tps_bench_s": "", "tps_elapsed_s": "", "cpu_us_per_op": "", "p99_ms": "", "p999_ms": "",
            "nvme_writes_completed": "", "nvme_write_mib": "", "nvme_qd_bench": "",
            "nvme_bw_bench_mib_s": "", "nvme_bw_elapsed_mib_s": "",
            "ratio_2_vs_1": r(meds["2ssd"] / meds["1ssd"], 3),
            "ratio_4_vs_1": r(meds["4ssd"] / meds["1ssd"], 3),
            "ratio_4_vs_2": r(meds["4ssd"] / meds["2ssd"], 3),
        })
    with (OUT_DIR / "part_c_scaling.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=pc_fields)
        w.writeheader()
        w.writerows(pc_rows)

    shutil.copy2(RESULTS_DIR / "rocksdb_effective_options_512m.txt", OUT_DIR / "rocksdb_effective_options_512m.txt")
    print(f"Wrote 146 runs, 21 partA rows, 16 partB rows, 16 partC rows to {OUT_DIR}")


if __name__ == "__main__":
    main()
