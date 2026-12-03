"""Run or verify the ten-run RFC 030 phase-change diagnostic."""

import argparse
import datetime
import json
import os
from pathlib import Path
import subprocess


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def schedule(ab=False):
    if ab:
        for rep in range(1, 6):
            burst = "batch64" if rep % 2 else "point8"
            alignments = ("data-first", "frontier-first")
            arms = ("control", "candidate")
            if rep % 2 == 0:
                alignments = alignments[::-1]
                arms = arms[::-1]
            for alignment in alignments:
                for arm in arms:
                    yield {
                        "run_id": f"{alignment}-{rep}-{arm}",
                        "burst": burst, "repetition": rep, "alignment": alignment, "arm": arm,
                    }
            # Each alignment is paired within a repetition.
        return
    for rep in range(1, 6):
        bursts = ("point8", "batch64") if rep % 2 else ("batch64", "point8")
        for burst in bursts:
            yield {"run_id": f"{burst}-{rep}", "burst": burst, "repetition": rep}


def read_json(path):
    return json.loads(path.read_text())


def verify(results):
    plan = read_json(results / "plan.json")
    if plan["runs"] != list(schedule(bool(plan.get("control_patch_sha256")))):
        raise ValueError("unexpected run schedule")
    expected = len(plan["runs"])
    summary = read_json(results / "summary.json")
    remote_exit = read_json(results / "remote-exit.json")
    if summary != {"complete": True, "planned_runs": expected, "completed_runs": expected}:
        raise ValueError("incomplete summary")
    if remote_exit != {"failed": False, "runs_started": expected}:
        raise ValueError("incomplete remote exit")
    for run in plan["runs"]:
        directory = results / "runs" / run["run_id"]
        metadata = read_json(directory / "run-metadata.json")
        result = read_json(directory / "result.json")
        if (
            any(metadata.get(key) != value for key, value in run.items())
            or metadata.get("exit_code") != 0
            or metadata.get("source_commit") != plan["source_commit"]
            or metadata.get("source_patch_sha256") != plan["source_patch_sha256"]
            or metadata.get("control_patch_sha256") != plan.get("control_patch_sha256")
            or result.get("complete") is not True
            or result.get("burst", "").lower() != run["burst"]
            or result.get("point_window") != plan["window"]
        ):
            raise ValueError(f"incomplete or mismatched run {run['run_id']}")
        if alignment := run.get("alignment"):
            if result.get("alignment") != alignment.title().replace("-", ""):
                raise ValueError(f"unexpected alignment in {run['run_id']}")
            if any(w["parallel_writes"] != 0 for i, w in enumerate(result["windows"])
                   if w["phase"] in (3, 5) and result["windows"][i-1]["phase"] == w["phase"]):
                raise ValueError(f"parallel writes persisted after the transition in {run['run_id']}")
        for phase, puts in enumerate(
            (5_000, 24_000 if run["burst"] == "point8" else 25_600, 10_200,
             24_000 if run["burst"] == "point8" else 25_600, 10_200), start=1
        ):
            if sum(w["puts"] for w in result["windows"] if w["phase"] == phase) != puts:
                raise ValueError(f"incomplete phase {phase} in {run['run_id']}")


def run(args):
    plan = {
        "source_commit": args.source_commit,
        "source_patch_sha256": args.source_patch_sha256,
        "window": args.window,
        "runs": list(schedule(args.control_binary is not None)),
    }
    if args.control_binary:
        if not args.control_patch_sha256 or args.window != 200:
            raise ValueError("A/B requires a control patch hash and 200-put windows")
        plan["control_patch_sha256"] = args.control_patch_sha256
    args.results.mkdir()
    args.work.mkdir()
    write_json(args.results / "plan.json", plan)
    env = os.environ | {
        "TOYKV_WAL_V8_ADAPTIVE_DIAG": "1",
        "TOYKV_WAL_V8_DATA_BACKEND": "adaptive",
        "TOYKV_WAL_V8_PROFILE": "candidate",
    }
    started = completed = 0
    try:
        for item in plan["runs"]:
            run_id = item["run_id"]
            directory = args.results / "runs" / run_id
            directory.mkdir(parents=True)
            binary = args.control_binary if item.get("arm") == "control" else args.binary
            command = [
                str(binary.resolve()), str(args.work / run_id), item["burst"],
                "--window", str(args.window),
            ]
            if alignment := item.get("alignment"):
                command.extend(("--alignment", alignment))
            metadata = {
                **item,
                "source_commit": args.source_commit,
                "source_patch_sha256": args.source_patch_sha256,
                **({"control_patch_sha256": args.control_patch_sha256}
                   if args.control_binary else {}),
                "command": command,
                "started_utc": utc_now(),
            }
            started += 1
            with (directory / "result.json").open("w") as output, (
                directory / "stderr.log"
            ).open("w") as stderr:
                child = subprocess.run(command, stdout=output, stderr=stderr, env=env, check=False)
            metadata.update(exit_code=child.returncode, finished_utc=utc_now())
            write_json(directory / "run-metadata.json", metadata)
            if child.returncode != 0 or not read_json(directory / "result.json")["complete"]:
                raise RuntimeError(f"{run_id} failed; see {directory}")
            completed += 1
    finally:
        complete = completed == len(plan["runs"])
        write_json(args.results / "summary.json", {
            "complete": complete, "planned_runs": len(plan["runs"]), "completed_runs": completed,
        })
        write_json(args.results / "remote-exit.json", {"failed": not complete, "runs_started": started})
    verify(args.results)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="action", required=True)
    run_parser = subparsers.add_parser("run")
    run_parser.add_argument("binary", type=Path)
    run_parser.add_argument("work", type=Path)
    run_parser.add_argument("results", type=Path)
    run_parser.add_argument("--source-commit", required=True)
    run_parser.add_argument("--source-patch-sha256", required=True)
    run_parser.add_argument("--control-binary", type=Path)
    run_parser.add_argument("--control-patch-sha256")
    run_parser.add_argument("--window", choices=(200, 500), default=200, type=int)
    verify_parser = subparsers.add_parser("verify")
    verify_parser.add_argument("results", type=Path)
    args = parser.parse_args()
    if args.action == "run":
        run(args)
    else:
        verify(args.results)


if __name__ == "__main__":
    main()
