#!/usr/bin/env python3
"""Summarize a system-wide perf script scheduler trace for known workload TIDs."""

import argparse
import json
import re
from pathlib import Path

EVENT = re.compile(r"\bsched:(sched_wakeup(?:_new)?|sched_switch):\s+(.*)$")
PID = re.compile(r"\b(pid|prev_pid|next_pid)=(\d+)\b")
LOST = re.compile(r"\b(?:PERF_RECORD_LOST(?:_SAMPLES)?|LOST\s+\d+)\b", re.IGNORECASE)


def summarize(lines, tids, puts):
    if puts <= 0 or not tids:
        raise ValueError("positive successful Put count and workload TIDs are required")
    wakeups = switches = 0
    for line in lines:
        if LOST.search(line):
            raise ValueError("scheduler trace contains lost records")
        event = EVENT.search(line)
        if not event:
            continue
        kind, payload = event.groups()
        fields = {name: int(value) for name, value in PID.findall(payload)}
        if kind == "sched_switch":
            if not {"prev_pid", "next_pid"} <= fields.keys():
                raise ValueError("malformed sched_switch record")
            switches += fields["prev_pid"] in tids
        else:
            if "pid" not in fields:
                raise ValueError("malformed scheduler wakeup record")
            wakeups += fields["pid"] in tids
    if not switches or not wakeups:
        raise ValueError("trace did not capture switches and wakeups for the workload TIDs")
    return {
        "puts": puts,
        "workload_tids": sorted(tids),
        "scheduler_wakeups": wakeups,
        "context_switches_out": switches,
        "scheduler_wakeups_per_put": wakeups / puts,
        "context_switches_out_per_put": switches / puts,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument("--tid", type=int, action="append", required=True)
    parser.add_argument("--puts", type=int, required=True)
    args = parser.parse_args()
    with args.trace.open() as trace:
        print(json.dumps(summarize(trace, set(args.tid), args.puts), indent=2))


if __name__ == "__main__":
    main()
