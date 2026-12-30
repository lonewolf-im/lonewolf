import argparse
import json
import os
import re
import signal
import statistics
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def latency(label, name):
    return [(f"{label}, {quantile} (ms)", f"latencies.{name}.{quantile}_us", 1000, 2) for quantile in ("p50", "p99")]


# Each metric has a label, its place in result.json, a divisor and the number of decimals.
METRICS = {
    "idle": [
        ("Server memory per connection (KiB)", "telemetry.server.incremental_rss_per_connection_bytes.value", 1024, 1),
    ],
    "churn": [
        ("Clean logins per second", "rates.closed_cycles_per_second", 1, 1),
        *latency("Whole login", "login_connect_to_bound"),
        *latency("STARTTLS", "starttls"),
        *latency("Authentication", "authenticate"),
        *latency("Resource binding", "bind"),
    ],
    "messages": [
        ("Messages delivered per second", "rates.cohort_receipts_per_second", 1, 1),
        *latency("Delivery", "message_schedule_to_receive"),
    ],
    "rooms": [
        ("Copies delivered per second", "rates.deliveries_per_second", 1, 1),
        *latency("Delivery to each occupant", "message_schedule_to_occupant"),
        *latency("Delivery to the last occupant", "message_schedule_to_receive"),
    ],
    "pep": [
        ("Notifications per second", "rates.deliveries_per_second", 1, 1),
        *latency("Reply to the publisher", "publish_schedule_to_reply"),
        *latency("Each notification", "publish_schedule_to_notification"),
        *latency("Last notification", "message_schedule_to_receive"),
    ],
}
RESOURCES = [
    ("Server CPU (ms per second)", "telemetry.server.cpu_average_cores.value", 0.001, 1),
    ("Server peak memory (MiB)", "telemetry.server.rss_peak_bytes.value", 1024 * 1024, 1),
]


def value(result, path):
    for key in path.split("."):
        result = (result or {}).get(key)
    return result


def table(kind, runs):
    builds = [next((f"{build['version']} ({build['commit']})" for run in side
                    if (build := run["target"]["server_build"])), "unknown") for side in runs]
    header = ["", *builds, *["Change"][:len(runs) - 1]]
    rows = [header, ["---", *["---:"] * (len(header) - 1)]]
    for label, path, divisor, decimals in METRICS[kind] + RESOURCES:
        sides = [[v / divisor for run in side if (v := value(run, path)) is not None] for side in runs]
        if not all(sides):
            rows.append([label, *("no value" for _ in header[1:])])
            continue
        medians = [statistics.median(side) for side in sides]
        row = [label, *(f"{median:,.{decimals}f} ({min(side):,.{decimals}f} to {max(side):,.{decimals}f})"
                        for median, side in zip(medians, sides))]
        if len(runs) == 2:
            before, after = medians
            spread = max(max(side) - min(side) for side in sides)
            # A single run does not show its spread, so it cannot show a clear difference.
            clear = min(map(len, sides)) > 1 and spread < abs(after - before)
            row.append(f"{(after - before) / before:+.1%}" if before and clear else "-")
        rows.append(row)
    return "\n".join(f"| {' | '.join(row)} |" for row in rows)


def measure(args, config, binary, output):
    for attempt in (output, output.with_name(f"{output.name}-repeated")):
        print(attempt.name, end=": ", file=sys.stderr, flush=True)
        run = subprocess.run([args.bench, "run", "--config", config, "--server-binary", binary, "--output", attempt],
                             env={**os.environ, "TMPDIR": str(args.output)}, stdout=sys.stderr)
        if run.returncode == 130:
            raise KeyboardInterrupt
        if run.returncode == 0:
            break
    try:
        return json.loads((attempt / "result.json").read_text())
    except (OSError, ValueError):
        return {"status": "no readable result.json", "target": {"server_build": None}}


def main():
    parser = argparse.ArgumentParser(description="Run every workload of examples/bench on two servers in turns.")
    parser.add_argument("--bench", type=Path, required=True, help="lonewolfbench executable")
    parser.add_argument("--baseline", type=Path, required=True, help="server executable of the older version")
    parser.add_argument("--candidate", type=Path, required=True, help="server executable of the newer version")
    parser.add_argument("--baseline-lacks", action="append", default=[], metavar="EXTENSION",
                        help="extension that is on by default and that the older version does not have")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--examples", type=Path, default=ROOT / "examples/bench", help="directory of the workloads")
    parser.add_argument("--output", type=Path, required=True,
                        help="new directory for the results and the databases, on the disk to measure")
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir()

    reference = (ROOT / "examples/lonewolf.toml").read_text()
    defaults = tomllib.loads(re.search(r"^# (extensions = .*)", reference, re.MULTILINE)[1])["extensions"]
    workloads = []
    for example in sorted(args.examples.glob("*.toml"), key=lambda path: path.stem):
        text = example.read_text()
        settings = tomllib.loads(text)
        if settings["target"]["mode"] != "local":
            continue
        if (kind := settings["scenario"]["kind"]) not in METRICS:
            sys.exit(f"{example}: the script has no metrics for the kind {kind!r}")
        needed = settings["target"].get("extensions", [])
        text = re.sub(r"^extensions = .*\n", "", text, flags=re.MULTILINE)
        sides = []
        for name, binary, lacks in (("baseline", args.baseline, args.baseline_lacks), ("candidate", args.candidate, [])):
            if set(needed) & set(lacks):
                continue
            extensions = [e for e in dict.fromkeys(defaults + needed) if e not in lacks]
            config = args.output / f"{example.stem}-{name}.toml"
            config.write_text(text.replace("[target]\n", f"[target]\nextensions = {json.dumps(extensions)}\n"))
            sides.append((name, config, binary.resolve(), []))
        workloads.append((example.stem, settings["scenario"], sides))

    # The tool must get time to stop its server after Ctrl-C, so only its exit code ends the rounds.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        for number in range(1, args.rounds + 1):
            for workload, _, sides in workloads:
                for name, config, binary, runs in sides if number % 2 else reversed(sides):
                    runs.append(measure(args, config, binary, args.output / f"{workload}-{name}-{number}"))
    except KeyboardInterrupt:
        print("The tables have only the runs that finished.", file=sys.stderr)

    for workload, scenario, sides in workloads:
        kind = scenario.pop("kind")
        load = ", ".join(f"`{key} = {json.dumps(setting)}`" for key, setting in scenario.items())
        print(f"### {workload}\n\nLoad: {load}\n\n{table(kind, [runs for *_, runs in sides])}\n")
        for name, _, _, runs in sides:
            for number, run in enumerate(runs, 1):
                if run["status"] != "passed":
                    print(f"Round {number} of the {name} did not pass in two attempts: {run['status']}.\n")


if __name__ == "__main__":
    main()
