"""Rebuild report CSVs from the extracted worker-cpu-z3 directory."""
import csv
import json
import re
import sys
from pathlib import Path

OUTPUT = Path(__file__).resolve().parent
SYMBOLS = {
    "flush": "flush_durable_batch",
    "other_retirement": "finish_durable_batch|retire_durable_batch|retire_frontier",
    "tokio": "tokio::",
    "request": "RequestId",
    "crc": "crc32",
    "digest": "blake3",
    "allocator": r"^(malloc|realloc|cfree|free)$",
}


def write(name, rows):
    with (OUTPUT / name).open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def perf(folder):
    report = (folder / "report.txt").read_text()
    symbols = [(float(p), s) for p, s in re.findall(
        r" +([0-9.]+)% +\S+ +\[.\] (.*)", report)]
    total = sum(p for p, _ in symbols)
    samples = [e for e in (folder / "worker.stacks").read_text().split("\n\n")
               if e.startswith("wal-io-worker")]
    return dict(samples=len(samples),
                with_frames=sum(len(e.splitlines()) > 1 for e in samples),
                worker_weight=round(total, 3),
                **{name: round(100 * sum(p for p, s in symbols if re.search(pattern, s)) / total, 2)
                   for name, pattern in SYMBOLS.items()})


def main(root):
    runs, profiles, stages, ratios = [], [], [], []
    for base in (root, root / "perf-arm"):
        with (base / "runs.csv").open() as f:
            for row in csv.DictReader(f):
                folder = base / "runs" / row["run_id"]
                cell = row["cell"]
                runs.append({k: row[k] for k in (
                    "run_id", "cell", "arm", "writers", "tokio_threads", "inflight_window",
                    "value_size", "warmup_secs", "measurement_secs", "ops", "tps",
                    "p50_ms", "p99_ms", "p999_ms", "max_ms", "cpu_us_per_op", "peak_rss_mib",
                    "bytes_per_op", "cpu_sample_incomplete", "perturbation_pct", "v8_header_flags",
                    "v8_native_prep_permits", "wal_io_counter_scope")})
                if row["arm"] == "B":
                    profiles.append(dict(cell=cell, **perf(folder)))
                if row["arm"] != "D":
                    continue
                data = json.loads((folder / "stages.json").read_text())
                if data["scope"] != "window":
                    continue
                raw = json.loads((folder / "result.json").read_text())
                wal = raw.get("record", raw)["result"]["wal_pipeline"]
                start, end = [wal[k]["worker_cpu"] for k in ("wal_io_start", "wal_io_end")]
                assert start["worker_id"] == end["worker_id"] and wal["wal_io_stable"]
                assert end["clock_errors"] == start["clock_errors"]
                work = {k: v - start["work"][k] for k, v in end["work"].items()}
                cpu = end["cpu_ns"] - start["cpu_ns"]
                assert cpu == sum(s["cpu_ns"] for s in data["stages"].values())
                ratios.append(dict(cell=cell, cpu_ns=cpu, wall_ns=end["wall_ns"] - start["wall_ns"],
                                   **work, **{f"ns_per_{k}": round(v, 2)
                                              for k, v in data["ratios"].items()}))
                for name, stage in data["stages"].items():
                    stages.append(dict(cell=cell, stage=name, **{
                        k: round(v, 5) if v is not None else None for k, v in stage.items()}))
    assert len(runs) == 24 and len(profiles) == 6 and len(stages) == 95
    write("runs.csv", runs)
    write("perf.csv", profiles)
    write("stages.csv", stages)
    write("ratios.csv", ratios)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
