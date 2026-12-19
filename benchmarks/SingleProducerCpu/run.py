"""Run four paired rounds against one calibrated Release build."""
import csv
import json
import os
from collections import defaultdict
from pathlib import Path
from statistics import median
import subprocess
import sys

project = Path(__file__).resolve().parent
if len(sys.argv) != 2:
    sys.exit("Usage: python run.py NEW_OUTPUT.csv")

os.environ["DOTNET_CLI_TELEMETRY_OPTOUT"] = "1"
subprocess.run(["dotnet", "build", project, "--disable-build-servers",
                "-c", "Release", "-p:NuGetAudit=false"], check=True, timeout=120)
command = ["dotnet", project / "bin/Release/net8.0/Cpu.dll"]
steps = int(subprocess.check_output(command, timeout=30))
reference = {}
ratios = defaultdict(list)
with open(sys.argv[1], "x", newline="") as output:
    writer = None
    for n in range(1, 5):
        print(f"Round {n}/4, {steps} steps/us", flush=True)
        lines = subprocess.check_output([*command, str(steps), str(n)], timeout=120).splitlines()
        if len(lines) != 72:
            raise ValueError("Incomplete round")
        pairs = defaultdict(dict)
        for line in lines:
            row = json.loads(line)
            key = row["us"], row["layout"] != "uniform"
            work = row["steps"], row["count"], row["checksum"]
            if reference.setdefault(key, work) != work:
                raise ValueError("Unequal work")
            case = row["layout"], row["mode"], row["us"], row["latency"]
            if row["round"] != n or row["weighted"] in pairs[case]:
                raise ValueError("Unexpected round or duplicate measurement")
            pairs[case][row["weighted"]] = row
            if writer is None:
                writer = csv.DictWriter(output, row)
                writer.writeheader()
            writer.writerow(row)
        for case, pair in pairs.items():
            metric = "p99Us" if case[-1] else "completeMs"
            ratios[case].append(pair[False][metric] / pair[True][metric])
        output.flush()

print("layout mode us throughput_ratio p99_ratio")
for layout, mode, us, latency in sorted(ratios):
    if not latency:
        times = ratios[layout, mode, us, False]
        waits = ratios[layout, mode, us, True]
        if len(times) != 4 or len(waits) != 4:
            raise ValueError("Incomplete comparison")
        print(layout, mode, us, f"{median(times):.3f}", f"{median(waits):.3f}")
